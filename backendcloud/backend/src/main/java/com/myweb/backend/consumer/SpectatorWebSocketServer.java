package com.myweb.backend.consumer;

import com.alibaba.fastjson.JSONObject;
import com.myweb.backend.consumer.spectator.GameSessionManager;
import com.myweb.backend.consumer.spectator.SpectatorSession;
import com.myweb.backend.consumer.spectator.SpectatorSessionPool;
import org.springframework.stereotype.Component;

import javax.websocket.OnClose;
import javax.websocket.OnError;
import javax.websocket.OnMessage;
import javax.websocket.OnOpen;
import javax.websocket.Session;
import javax.websocket.server.PathParam;
import javax.websocket.server.ServerEndpoint;
import java.io.IOException;

@Component
@ServerEndpoint("/spectate/{gameId}")
public class SpectatorWebSocketServer {

    private static final SpectatorSessionPool sessionPool = SpectatorSessionPool.getInstance();
    private static final GameSessionManager gameSessionManager = GameSessionManager.getInstance();

    private SpectatorSession spectatorSession;
    private String gameId;

    @OnOpen
    public void onOpen(Session session, @PathParam("gameId") String gameId) throws IOException {
        this.gameId = gameId;
        System.out.println("Spectator attempting to connect to game: " + gameId);

        if (!gameSessionManager.gameExists(gameId)) {
            sendErrorAndClose(session, "GAME_NOT_FOUND", "Game session not found or has ended");
            return;
        }

        try {
            this.spectatorSession = sessionPool.createSession(gameId, session);
        } catch (SpectatorSessionPool.SpectatorLimitExceededException e) {
            sendErrorAndClose(session, "SPECTATOR_LIMIT_EXCEEDED", e.getMessage());
        }
    }

    @OnMessage
    public void onMessage(String message, Session session) {
        try {
            JSONObject data = JSONObject.parseObject(message);
            String event = data.getString("event");

            if ("reconnect".equals(event)) {
                handleReconnect(session, data);
            } else if ("ping".equals(event)) {
                handlePing(session);
            }
        } catch (Exception e) {
            System.err.println("Error processing spectator message: " + e.getMessage());
        }
    }

    @OnClose
    public void onClose() {
        System.out.println("Spectator connection closed for game: " + gameId);
        if (spectatorSession != null) {
            sessionPool.prepareForReconnect(spectatorSession);
        }
    }

    @OnError
    public void onError(Session session, Throwable error) {
        System.err.println("Spectator WebSocket error for game " + gameId + ": " + error.getMessage());
        if (spectatorSession != null) {
            sessionPool.removeSession(spectatorSession);
        }
    }

    private void handleReconnect(Session session, JSONObject data) {
        String reconnectToken = data.getString("reconnectToken");
        System.out.println("Spectator attempting reconnection with token: " + reconnectToken);

        SpectatorSession reconnected = sessionPool.reconnect(gameId, reconnectToken, session);
        if (reconnected != null) {
            this.spectatorSession = reconnected;
        } else {
            sendError(session, "RECONNECT_FAILED", "Invalid or expired reconnect token");
        }
    }

    private void handlePing(Session session) {
        try {
            JSONObject pong = new JSONObject();
            pong.put("event", "pong");
            pong.put("serverTimestamp", System.currentTimeMillis());
            synchronized (session) {
                session.getBasicRemote().sendText(pong.toJSONString());
            }
        } catch (IOException e) {
            System.err.println("Failed to send pong: " + e.getMessage());
        }
    }

    private void sendError(Session session, String code, String message) {
        try {
            JSONObject error = new JSONObject();
            error.put("event", "error");
            error.put("code", code);
            error.put("message", message);
            synchronized (session) {
                session.getBasicRemote().sendText(error.toJSONString());
            }
        } catch (IOException e) {
            System.err.println("Failed to send error message: " + e.getMessage());
        }
    }

    private void sendErrorAndClose(Session session, String code, String message) throws IOException {
        sendError(session, code, message);
        session.close();
    }
}
