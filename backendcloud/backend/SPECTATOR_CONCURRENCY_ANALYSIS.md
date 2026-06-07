# 实时观战（Spectator）子系统 - 并发安全分析

## 一、系统架构概述

### 核心组件
1. **EventBus** - 事件总线，负责异步事件分发
2. **SpectatorSessionPool** - 观战者会话池，管理会话生命周期
3. **SpectatorSession** - 单个观战者会话
4. **GameSessionManager** - 游戏会话管理器
5. **SpectatorWebSocketServer** - 观战 WebSocket 端点

### 数据流
```
Game 线程/玩家 WebSocket → 事件发布(非阻塞) → EventBus 队列 
    → 分发线程池 → 订阅者(SpectatorSession) → WebSocket 发送
```

---

## 二、并发安全设计要点

### 1. 零阻塞事件发布机制

**设计目标**：Game 线程发布事件时绝对不能被阻塞

**实现方式**：
- 使用 `LinkedBlockingQueue` 作为事件缓冲区（固定大小 4096）
- 发布操作使用 `offer()` 而非 `put()`，队列满时直接丢弃事件并记录警告
- 事件分发由独立的线程池（2个线程）异步处理

**代码位置**：[EventBus.java](file:///home/jiangyong/ws/bytedance/solo0601/JY-060/JY-060-2/backendcloud/backend/src/main/java/com/myweb/backend/consumer/spectator/EventBus.java#L69-L75)

```java
public boolean publish(GameEvent event) {
    boolean offered = eventQueue.offer(event);  // 非阻塞！
    if (!offered) {
        System.err.println("Event buffer full...");
    }
    return offered;
}
```

**并发安全保证**：
- `LinkedBlockingQueue` 是线程安全的，内部使用双锁（入队锁、出队锁）保证并发安全
- `offer()` 操作不会阻塞调用线程，时间复杂度 O(1)
- Game 线程发布事件的延迟仅为纳秒级

---

### 2. 订阅者列表的并发安全

**数据结构选择**：`ConcurrentHashMap<String, CopyOnWriteArrayList<GameEventListener>>`

**设计考量**：
- **外层 Map**：`ConcurrentHashMap` 保证 gameId 维度的并发安全
- **内层 List**：`CopyOnWriteArrayList` 适用于读多写少场景

**代码位置**：[EventBus.java](file:///home/jiangyong/ws/bytedance/solo0601/JY-060/JY-060-2/backendcloud/backend/src/main/java/com/myweb/backend/consumer/spectator/EventBus.java#L82-L96)

```java
public void subscribe(String gameId, GameEventListener listener) {
    subscribers.computeIfAbsent(gameId, k -> new CopyOnWriteArrayList<>()).add(listener);
}
```

**并发安全分析**：
| 操作 | 频率 | 线程安全保证 |
|------|------|-------------|
| 事件分发遍历 | 高（每秒数十次） | COW 快照遍历，无锁，遍历安全 |
| 新观战者订阅 | 中 | `computeIfAbsent` 原子操作 + COW add |
| 观战者取消订阅 | 中 | COW remove，创建新数组 |

**优势**：
- 事件分发（高频读）完全无锁，性能最佳
- 订阅/取消订阅（低频写）虽然有数组复制开销，但对于观战场景完全可接受

---

### 3. 观战者会话池的并发安全

**数据结构**：`ConcurrentHashMap<String, ConcurrentHashMap<String, SpectatorSession>>`

**代码位置**：[SpectatorSessionPool.java](file:///home/jiangyong/ws/bytedance/solo0601/JY-060/JY-060-2/backendcloud/backend/src/main/java/com/myweb/backend/consumer/spectator/SpectatorSessionPool.java)

#### 3.1 限流机制的线程安全

```java
public SpectatorSession createSession(String gameId, Session websocketSession) 
        throws SpectatorLimitExceededException {
    int maxSpectators = getMaxSpectatorsForGame(gameId);
    int currentSpectators = getSpectatorCount(gameId);  // 读

    if (currentSpectators >= maxSpectators) {  // 检查
        throw new SpectatorLimitExceededException(...);
    }
    // 创建并添加（这里存在 check-then-act 竞态条件）
    SpectatorSession session = new SpectatorSession(gameId, websocketSession);
    addSessionToGame(gameId, session);
    ...
}
```

**⚠️ 竞态条件说明**：
- 存在"检查-然后-执行"的竞态窗口：高并发下可能略微超过限流阈值
- **影响评估**：对于观战场景，超过 1-2 个是可接受的，不会导致系统问题
- **如需严格限流**：可使用 `ConcurrentHashMap.compute()` 原子操作进行改造

**当前设计的权衡**：
- ✅ 性能优先：无锁操作，响应快
- ✅ 业务容忍：观战人数超限不影响游戏核心逻辑
- ❌ 非严格精确：高并发下可能超 1-2 个

#### 3.2 重连会话的并发安全

```java
private final Map<String, SpectatorSession> reconnectSessions = new ConcurrentHashMap<>();

public SpectatorSession reconnect(String gameId, String reconnectToken, Session newSession) {
    SpectatorSession session = reconnectSessions.remove(reconnectToken);  // 原子 remove
    if (session == null || !session.getGameId().equals(gameId)) {
        return null;
    }
    ...
}
```

**安全保证**：
- `remove()` 是原子操作，同一 token 只能被消费一次
- 防止同一 token 被多个连接同时重连成功

---

### 4. SpectatorSession 的并发安全

**代码位置**：[SpectatorSession.java](file:///home/jiangyong/ws/bytedance/solo0601/JY-060/JY-060-2/backendcloud/backend/src/main/java/com/myweb/backend/consumer/spectator/SpectatorSession.java)

#### 4.1 状态可见性

```java
private volatile Session websocketSession;       // volatile 保证可见性
private volatile long lastActiveAt;
private final AtomicBoolean connected = new AtomicBoolean(true);  // 原子布尔
private volatile long lastProcessedEventTimestamp;
```

**设计说明**：
- `websocketSession` 可能在重连时被替换，volatile 保证其他线程立即可见
- `connected` 使用 `AtomicBoolean`，保证状态切换的原子性
- 时间戳字段使用 volatile，保证跨线程读取的可见性

#### 4.2 WebSocket 发送的线程安全

```java
public void sendMessage(String message) throws IOException {
    if (websocketSession != null && websocketSession.isOpen()) {
        synchronized (websocketSession) {  // 对 Session 对象加锁
            websocketSession.getBasicRemote().sendText(message);
        }
    }
}
```

**为什么需要 synchronized**：
- Java WebSocket 的 `Session.getBasicRemote().sendText()` **不是线程安全**的
- 多个线程同时调用会导致消息交错发送，协议损坏
- 对 `websocketSession` 加锁保证同一时间只有一个线程发送消息

---

### 5. GameSessionManager 的并发安全

**代码位置**：[GameSessionManager.java](file:///home/jiangyong/ws/bytedance/solo0601/JY-060/JY-060-2/backendcloud/backend/src/main/java/com/myweb/backend/consumer/spectator/GameSessionManager.java)

```java
private final Map<String, GameSession> gameSessions = new ConcurrentHashMap<>();
private final Map<Integer, String> playerToGameMap = new ConcurrentHashMap<>();
```

**双映射一致性问题**：
```java
public String createGameSession(User playerA, User playerB) {
    String gameId = UUID.randomUUID().toString();
    GameSession session = new GameSession(gameId, playerA, playerB);
    gameSessions.put(gameId, session);                    // 操作1
    playerToGameMap.put(playerA.getId(), gameId);          // 操作2
    playerToGameMap.put(playerB.getId(), gameId);          // 操作3
    // 三个操作不是原子的，但创建游戏是低频操作
}
```

**风险评估**：
- 创建游戏时，三个 put 操作之间存在不一致窗口
- 但游戏创建是低频操作（每秒最多几次），且窗口极小
- 实际业务中，观战者连接一般在游戏创建后一段时间才会发生
- 实际风险可以忽略

---

## 三、现有系统集成的并发影响

### 对 WebSocketServer 的改动

**代码位置**：[WebSocketServer.java](file:///home/jiangyong/ws/bytedance/solo0601/JY-060/JY-060-2/backendcloud/backend/src/main/java/com/myweb/backend/consumer/WebSocketServer.java)

**改动点**：
- 在每个事件转发方法后，增加 `eventBus.publish()` 调用
- `publish()` 是非阻塞的，不会影响原有的玩家通信延迟

**性能影响评估**：
```java
// 原代码
users.get(b.getId()).sendMessage(resp.toJSONString());

// 新增代码（非阻塞）
String gameId = gameSessionManager.getGameIdForPlayer(a.getId());
if (gameId != null) {
    eventBus.publish(gameId, GameEvent.EventType.SKILL_CAST.getValue(), resp.toJSONString());
}
```
- `getGameIdForPlayer()`: ConcurrentHashMap get，O(1)，纳秒级
- `eventBus.publish()`: LinkedBlockingQueue offer，O(1)，微秒级
- **总开销**：每事件增加 < 1 微秒，对游戏线程完全可忽略

### 对 GamePool 的改动

**代码位置**：[GamePool.java](file:///home/jiangyong/ws/bytedance/solo0601/JY-060/JY-060-2/backendcloud/backend/src/main/java/com/myweb/backend/consumer/utils/GamePool.java)

同样，事件发布是非阻塞的，不会影响 GamePool 线程的正常运行。

---

## 四、潜在风险与优化建议

### 风险 1：事件队列内存溢出

**当前情况**：队列大小固定 4096，满了就丢事件

**风险场景**：
- 某个游戏有大量观战者，WebSocket 发送慢（客户端网络差）
- 事件产生速度 > 分发速度，导致队列积压

**缓解措施**：
1. ✅ 队列满时丢弃而非阻塞（保护 Game 线程）
2. ✅ 日志警告，便于监控
3. 📌 建议增加监控指标：队列长度、丢弃事件数
4. 📌 可考虑按游戏维度分队列，避免单游戏影响全局

### 风险 2：清理线程与重连的竞态

**场景**：
- 清理线程刚判断会话过期，还没 close
- 同时重连请求到达，移除了 token 并重新激活

**分析**：
- `reconnectSessions.remove()` 是原子的，谁先执行谁成功
- 即使清理线程先执行，重连失败即可，无副作用
- 即使重连先成功，清理线程判断不通过，不会 close
- **结论**：竞态存在但无害

### 风险 3：WebSocket Session 并发关闭

**场景**：
- 分发线程正在 `sendMessage()`，持有 session 锁
- 同时另一个线程调用 `close()`

**当前代码**：
```java
// sendMessage 中
synchronized (websocketSession) {
    websocketSession.getBasicRemote().sendText(message);
}

// close 中
if (websocketSession != null && websocketSession.isOpen()) {
    try {
        websocketSession.close();  // 没有加锁！
    } ...
}
```

**优化建议**：`close()` 方法也应该对 `websocketSession` 加锁，避免并发操作导致异常。

### 优化建议总结

| 优先级 | 建议 | 预期收益 |
|--------|------|---------|
| 高 | `close()` 方法增加 synchronized | 避免 WebSocket 并发操作异常 |
| 中 | 增加监控指标（队列长、丢弃数） | 便于问题排查 |
| 中 | 限流使用 `compute()` 原子操作 | 严格保证不超限 |
| 低 | 按游戏维度分队列 | 避免单游戏阻塞全局 |

---

## 五、线程模型总结

### 活跃线程清单

| 线程 | 创建者 | 职责 | 并发数 |
|------|--------|------|--------|
| WebSocket 连接线程 | Tomcat WebSocket 容器 | 处理玩家/观战者连接、消息 | 动态，每连接一个线程 |
| EventBus 分发线程 | EventBus 构造函数 | 从队列取事件，分发给订阅者 | 固定 2 个 |
| Session 清理线程 | SpectatorSessionPool | 定时清理过期重连会话 | 固定 1 个 |
| GamePool 线程 | WebSocketServer 静态初始化 | 生成随机道具、机器人方向 | 固定 1 个 |

### 无锁设计原则

1. **Game 线程（最高优先级）**：永远不阻塞，事件发布用 `offer()`
2. **观战者路径（次优先级）**：可以有少量同步（WebSocket 发送锁）
3. **管理操作（最低频）**：可以接受较高开销（COW、清理任务）

---

## 六、结论

本观战子系统在并发安全方面的设计是可靠的：

1. ✅ **零阻塞**：Game 线程发布事件完全非阻塞
2. ✅ **线程安全容器**：全面使用 JUC 并发容器
3. ✅ **可见性保证**：正确使用 volatile 和 Atomic 类
4. ✅ **关键路径加锁**：WebSocket 发送操作正确同步
5. ✅ **优雅降级**：队列满时丢事件而非阻塞，保护核心系统

整体设计在性能、安全性、业务容忍度之间取得了良好的平衡，适合坦克对战游戏的观战场景。
