package com.myweb.backend.consumer.spectator;

public class GameEvent {
    private String gameId;
    private String eventType;
    private long timestamp;
    private String payload;

    public GameEvent() {}

    public GameEvent(String gameId, String eventType, long timestamp, String payload) {
        this.gameId = gameId;
        this.eventType = eventType;
        this.timestamp = timestamp;
        this.payload = payload;
    }

    public String getGameId() {
        return gameId;
    }

    public void setGameId(String gameId) {
        this.gameId = gameId;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public String getPayload() {
        return payload;
    }

    public void setPayload(String payload) {
        this.payload = payload;
    }

    public enum EventType {
        TANK_POSITION("tank_position"),
        SKILL_CAST("skill_cast"),
        DAMAGE_EVENT("damage_event"),
        RANDOM_PROPS("random_props"),
        BOT_DIRECTION("bot_direction"),
        GAME_START("game_start"),
        GAME_OVER("game_over"),
        PLAYER_MESSAGE("player_message");

        private final String value;

        EventType(String value) {
            this.value = value;
        }

        public String getValue() {
            return value;
        }
    }
}
