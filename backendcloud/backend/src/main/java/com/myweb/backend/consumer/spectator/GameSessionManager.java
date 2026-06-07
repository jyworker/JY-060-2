package com.myweb.backend.consumer.spectator;

import com.myweb.backend.pojo.User;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

public class GameSessionManager {
    private static final GameSessionManager INSTANCE = new GameSessionManager();

    private final Map<String, GameSession> gameSessions = new ConcurrentHashMap<>();
    private final Map<Integer, String> playerToGameMap = new ConcurrentHashMap<>();

    private GameSessionManager() {}

    public static GameSessionManager getInstance() {
        return INSTANCE;
    }

    public String createGameSession(User playerA, User playerB) {
        String gameId = UUID.randomUUID().toString();
        GameSession session = new GameSession(gameId, playerA, playerB);
        gameSessions.put(gameId, session);
        playerToGameMap.put(playerA.getId(), gameId);
        playerToGameMap.put(playerB.getId(), gameId);
        System.out.println("Game session created: gameId=" + gameId + ", players=" + playerA.getId() + ", " + playerB.getId());
        return gameId;
    }

    public String getGameIdForPlayer(int userId) {
        return playerToGameMap.get(userId);
    }

    public GameSession getGameSession(String gameId) {
        return gameSessions.get(gameId);
    }

    public void removeGameSession(String gameId) {
        GameSession session = gameSessions.remove(gameId);
        if (session != null) {
            playerToGameMap.remove(session.getPlayerA().getId());
            playerToGameMap.remove(session.getPlayerB().getId());
            System.out.println("Game session removed: gameId=" + gameId);
        }
    }

    public boolean gameExists(String gameId) {
        return gameSessions.containsKey(gameId);
    }

    public static class GameSession {
        private final String gameId;
        private final User playerA;
        private final User playerB;
        private final long createdAt;
        private volatile long lastEventTimestamp;

        public GameSession(String gameId, User playerA, User playerB) {
            this.gameId = gameId;
            this.playerA = playerA;
            this.playerB = playerB;
            this.createdAt = System.currentTimeMillis();
            this.lastEventTimestamp = this.createdAt;
        }

        public void updateLastEventTimestamp() {
            this.lastEventTimestamp = System.currentTimeMillis();
        }

        public String getGameId() {
            return gameId;
        }

        public User getPlayerA() {
            return playerA;
        }

        public User getPlayerB() {
            return playerB;
        }

        public long getCreatedAt() {
            return createdAt;
        }

        public long getLastEventTimestamp() {
            return lastEventTimestamp;
        }
    }
}
