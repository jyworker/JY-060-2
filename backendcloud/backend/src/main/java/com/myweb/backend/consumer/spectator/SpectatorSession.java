package com.myweb.backend.consumer.spectator;

import javax.websocket.Session;
import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

public class SpectatorSession implements EventBus.GameEventListener {
    private final String sessionId;
    private final String gameId;
    private volatile Session websocketSession;
    private final long createdAt;
    private volatile long lastActiveAt;
    private final AtomicBoolean connected = new AtomicBoolean(true);
    private String reconnectToken;
    private volatile long lastProcessedEventTimestamp;

    public SpectatorSession(String gameId, Session websocketSession) {
        this.sessionId = UUID.randomUUID().toString();
        this.gameId = gameId;
        this.websocketSession = websocketSession;
        this.createdAt = System.currentTimeMillis();
        this.lastActiveAt = this.createdAt;
        this.reconnectToken = UUID.randomUUID().toString();
        this.lastProcessedEventTimestamp = 0;
    }

    @Override
    public void onEvent(GameEvent event, String eventJson) {
        if (!connected.get() || websocketSession == null || !websocketSession.isOpen()) {
            return;
        }

        try {
            sendMessage(eventJson);
            lastProcessedEventTimestamp = event.getTimestamp();
            lastActiveAt = System.currentTimeMillis();
        } catch (Exception e) {
            System.err.println("Failed to send event to spectator " + sessionId + " in game " + gameId + ": " + e.getMessage());
        }
    }

    public void sendMessage(String message) throws IOException {
        if (websocketSession != null && websocketSession.isOpen()) {
            synchronized (websocketSession) {
                websocketSession.getBasicRemote().sendText(message);
            }
        }
    }

    public boolean isAlive() {
        return connected.get() && websocketSession != null && websocketSession.isOpen();
    }

    public void markDisconnected() {
        connected.set(false);
    }

    public String regenerateReconnectToken() {
        this.reconnectToken = UUID.randomUUID().toString();
        return this.reconnectToken;
    }

    public void reconnect(Session newSession) {
        this.websocketSession = newSession;
        this.connected.set(true);
        this.lastActiveAt = System.currentTimeMillis();
    }

    public void close() {
        connected.set(false);
        if (websocketSession != null && websocketSession.isOpen()) {
            try {
                websocketSession.close();
            } catch (IOException e) {
                System.err.println("Error closing spectator session: " + e.getMessage());
            }
        }
    }

    public String getSessionId() {
        return sessionId;
    }

    public String getGameId() {
        return gameId;
    }

    public Session getWebsocketSession() {
        return websocketSession;
    }

    public long getCreatedAt() {
        return createdAt;
    }

    public long getLastActiveAt() {
        return lastActiveAt;
    }

    public boolean isConnected() {
        return connected.get();
    }

    public String getReconnectToken() {
        return reconnectToken;
    }

    public long getLastProcessedEventTimestamp() {
        return lastProcessedEventTimestamp;
    }
}
