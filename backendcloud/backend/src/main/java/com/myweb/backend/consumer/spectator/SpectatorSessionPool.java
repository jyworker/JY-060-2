package com.myweb.backend.consumer.spectator;

import com.alibaba.fastjson.JSONObject;

import javax.websocket.Session;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class SpectatorSessionPool {
    private static final SpectatorSessionPool INSTANCE = new SpectatorSessionPool();
    private static final int DEFAULT_MAX_SPECTATORS_PER_GAME = 10;
    private static final long RECONNECT_WINDOW_MS = 30000;
    private static final long CLEANUP_INTERVAL_MS = 60000;

    private final Map<String, Map<String, SpectatorSession>> gameSpectators = new ConcurrentHashMap<>();
    private final Map<String, SpectatorSession> reconnectSessions = new ConcurrentHashMap<>();
    private final Map<String, Integer> maxSpectatorsPerGame = new ConcurrentHashMap<>();
    private final ScheduledExecutorService cleanupExecutor = Executors.newSingleThreadScheduledExecutor();
    private final EventBus eventBus = EventBus.getInstance();

    private SpectatorSessionPool() {
        startCleanupTask();
    }

    public static SpectatorSessionPool getInstance() {
        return INSTANCE;
    }

    private void startCleanupTask() {
        cleanupExecutor.scheduleAtFixedRate(this::cleanupDisconnectedSessions,
                CLEANUP_INTERVAL_MS, CLEANUP_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public SpectatorSession createSession(String gameId, Session websocketSession) throws SpectatorLimitExceededException {
        int maxSpectators = getMaxSpectatorsForGame(gameId);
        int currentSpectators = getSpectatorCount(gameId);

        if (currentSpectators >= maxSpectators) {
            System.err.println("Spectator limit exceeded for game " + gameId + ": " + currentSpectators + "/" + maxSpectators);
            throw new SpectatorLimitExceededException(
                String.format("Maximum %d spectators allowed for game %s", maxSpectators, gameId));
        }

        SpectatorSession session = new SpectatorSession(gameId, websocketSession);
        addSessionToGame(gameId, session);
        eventBus.subscribe(gameId, session);
        sendWelcomeMessage(session);

        System.out.println("Spectator joined game " + gameId + ": sessionId=" + session.getSessionId() + ", total=" + getSpectatorCount(gameId));
        return session;
    }

    public SpectatorSession reconnect(String gameId, String reconnectToken, Session newSession) {
        SpectatorSession session = reconnectSessions.remove(reconnectToken);
        if (session == null || !session.getGameId().equals(gameId)) {
            return null;
        }

        if (System.currentTimeMillis() - session.getLastActiveAt() > RECONNECT_WINDOW_MS) {
            System.out.println("Reconnect token expired for session " + session.getSessionId());
            return null;
        }

        session.reconnect(newSession);
        eventBus.subscribe(gameId, session);
        addSessionToGame(gameId, session);
        sendReconnectSuccess(session);

        System.out.println("Spectator reconnected to game " + gameId + ": sessionId=" + session.getSessionId());
        return session;
    }

    public void removeSession(SpectatorSession session) {
        session.markDisconnected();
        eventBus.unsubscribe(session.getGameId(), session);
        removeSessionFromGame(session.getGameId(), session);
        reconnectSessions.put(session.getReconnectToken(), session);

        System.out.println("Spectator left game " + session.getGameId() + ": sessionId=" + session.getSessionId() + ", total=" + getSpectatorCount(session.getGameId()));
    }

    public void prepareForReconnect(SpectatorSession session) {
        session.markDisconnected();
        eventBus.unsubscribe(session.getGameId(), session);
        removeSessionFromGame(session.getGameId(), session);
        session.regenerateReconnectToken();
        reconnectSessions.put(session.getReconnectToken(), session);
        System.out.println("Session " + session.getSessionId() + " prepared for reconnect, token=" + session.getReconnectToken());
    }

    public int getSpectatorCount(String gameId) {
        Map<String, SpectatorSession> spectators = gameSpectators.get(gameId);
        return spectators != null ? spectators.size() : 0;
    }

    public void setMaxSpectatorsForGame(String gameId, int max) {
        maxSpectatorsPerGame.put(gameId, max);
    }

    public int getMaxSpectatorsForGame(String gameId) {
        return maxSpectatorsPerGame.getOrDefault(gameId, DEFAULT_MAX_SPECTATORS_PER_GAME);
    }

    private void addSessionToGame(String gameId, SpectatorSession session) {
        gameSpectators.computeIfAbsent(gameId, k -> new ConcurrentHashMap<>())
                      .put(session.getSessionId(), session);
    }

    private void removeSessionFromGame(String gameId, SpectatorSession session) {
        Map<String, SpectatorSession> spectators = gameSpectators.get(gameId);
        if (spectators != null) {
            spectators.remove(session.getSessionId());
            if (spectators.isEmpty()) {
                gameSpectators.remove(gameId);
            }
        }
    }

    private void sendWelcomeMessage(SpectatorSession session) {
        try {
            JSONObject msg = new JSONObject();
            msg.put("event", "spectator_connected");
            msg.put("sessionId", session.getSessionId());
            msg.put("gameId", session.getGameId());
            msg.put("reconnectToken", session.getReconnectToken());
            msg.put("maxSpectators", getMaxSpectatorsForGame(session.getGameId()));
            msg.put("currentSpectators", getSpectatorCount(session.getGameId()));
            session.sendMessage(msg.toJSONString());
        } catch (Exception e) {
            System.err.println("Failed to send welcome message: " + e.getMessage());
        }
    }

    private void sendReconnectSuccess(SpectatorSession session) {
        try {
            JSONObject msg = new JSONObject();
            msg.put("event", "reconnect_success");
            msg.put("sessionId", session.getSessionId());
            msg.put("gameId", session.getGameId());
            msg.put("newReconnectToken", session.regenerateReconnectToken());
            msg.put("lastProcessedEventTimestamp", session.getLastProcessedEventTimestamp());
            session.sendMessage(msg.toJSONString());
        } catch (Exception e) {
            System.err.println("Failed to send reconnect success: " + e.getMessage());
        }
    }

    private void cleanupDisconnectedSessions() {
        long now = System.currentTimeMillis();
        reconnectSessions.entrySet().removeIf(entry -> {
            SpectatorSession session = entry.getValue();
            if (now - session.getLastActiveAt() > RECONNECT_WINDOW_MS) {
                session.close();
                System.out.println("Cleaned up expired reconnect session: " + session.getSessionId());
                return true;
            }
            return false;
        });
    }

    public void shutdown() {
        cleanupExecutor.shutdown();
        for (Map.Entry<String, Map<String, SpectatorSession>> gameEntry : gameSpectators.entrySet()) {
            for (SpectatorSession session : gameEntry.getValue().values()) {
                session.close();
            }
        }
        gameSpectators.clear();
        reconnectSessions.clear();
    }

    public static class SpectatorLimitExceededException extends Exception {
        public SpectatorLimitExceededException(String message) {
            super(message);
        }
    }
}
