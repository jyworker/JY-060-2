package com.myweb.backend.consumer.spectator;

import com.alibaba.fastjson.JSON;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

public class EventBus {
    private static final EventBus INSTANCE = new EventBus();
    private static final int BUFFER_SIZE = 4096;
    private static final int DISPATCH_THREADS = 2;

    private final Map<String, List<GameEventListener>> subscribers = new ConcurrentHashMap<>();
    private final LinkedBlockingQueue<GameEvent> eventQueue = new LinkedBlockingQueue<>(BUFFER_SIZE);
    private final ExecutorService dispatcherPool = Executors.newFixedThreadPool(DISPATCH_THREADS);
    private final AtomicBoolean running = new AtomicBoolean(true);

    private EventBus() {
        startDispatchers();
    }

    public static EventBus getInstance() {
        return INSTANCE;
    }

    private void startDispatchers() {
        for (int i = 0; i < DISPATCH_THREADS; i++) {
            dispatcherPool.submit(this::dispatchLoop);
        }
        System.out.println("EventBus started with " + DISPATCH_THREADS + " dispatcher threads, buffer size: " + BUFFER_SIZE);
    }

    private void dispatchLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                GameEvent event = eventQueue.take();
                dispatchEvent(event);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                System.err.println("Error dispatching event: " + e.getMessage());
            }
        }
    }

    private void dispatchEvent(GameEvent event) {
        List<GameEventListener> gameSubscribers = subscribers.get(event.getGameId());
        if (gameSubscribers == null || gameSubscribers.isEmpty()) {
            return;
        }

        String eventJson = JSON.toJSONString(event);
        for (GameEventListener listener : gameSubscribers) {
            try {
                listener.onEvent(event, eventJson);
            } catch (Exception e) {
                System.err.println("Listener error for game " + event.getGameId() + ": " + e.getMessage());
            }
        }
    }

    public boolean publish(GameEvent event) {
        boolean offered = eventQueue.offer(event);
        if (!offered) {
            System.err.println("Event buffer full for game " + event.getGameId() + ", dropping event: " + event.getEventType());
        }
        return offered;
    }

    public boolean publish(String gameId, String eventType, String payload) {
        GameEvent event = new GameEvent(gameId, eventType, System.currentTimeMillis(), payload);
        return publish(event);
    }

    public void subscribe(String gameId, GameEventListener listener) {
        subscribers.computeIfAbsent(gameId, k -> new CopyOnWriteArrayList<>()).add(listener);
        System.out.println("Subscriber added for game: " + gameId + ", total subscribers: " + subscribers.get(gameId).size());
    }

    public void unsubscribe(String gameId, GameEventListener listener) {
        List<GameEventListener> gameSubscribers = subscribers.get(gameId);
        if (gameSubscribers != null) {
            gameSubscribers.remove(listener);
            if (gameSubscribers.isEmpty()) {
                subscribers.remove(gameId);
            }
            System.out.println("Subscriber removed for game: " + gameId + ", remaining subscribers: " + gameSubscribers.size());
        }
    }

    public int getSubscriberCount(String gameId) {
        List<GameEventListener> gameSubscribers = subscribers.get(gameId);
        return gameSubscribers != null ? gameSubscribers.size() : 0;
    }

    public int getQueueSize() {
        return eventQueue.size();
    }

    public void shutdown() {
        running.set(false);
        dispatcherPool.shutdownNow();
    }

    @FunctionalInterface
    public interface GameEventListener {
        void onEvent(GameEvent event, String eventJson);
    }
}
