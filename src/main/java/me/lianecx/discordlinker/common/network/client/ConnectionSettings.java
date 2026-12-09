package me.lianecx.discordlinker.common.network.client;

import me.lianecx.discordlinker.common.abstraction.core.LinkerConfig;

/**
 * Connection tuning read from the config. Values are clamped to sane ranges; 0 disables the heartbeat and chat
 * confirmation.
 */
public final class ConnectionSettings {

    public static final ConnectionSettings DEFAULTS = new ConnectionSettings(35, 10, 100, 300);

    /** Reconnect when nothing has been received from the bot for this long (the bot pings every 25 s). */
    final long heartbeatTimeoutMs;
    /** Re-send a chat event (and reconnect) when the bot hasn't acknowledged it within this long. */
    final long chatAckTimeoutMs;
    final int queueMaxEvents;
    final long queueMaxAgeMs;

    public ConnectionSettings(int heartbeatTimeoutSeconds, int chatAckTimeoutSeconds, int queueMaxEvents, int queueMaxAgeSeconds) {
        // Below 30 s a healthy connection would trip the heartbeat between two of the bot's pings.
        this.heartbeatTimeoutMs = heartbeatTimeoutSeconds <= 0 ? 0 : Math.max(heartbeatTimeoutSeconds, 30) * 1000L;
        this.chatAckTimeoutMs = chatAckTimeoutSeconds <= 0 ? 0 : Math.max(chatAckTimeoutSeconds, 3) * 1000L;
        this.queueMaxEvents = Math.min(Math.max(queueMaxEvents, 1), 1000);
        this.queueMaxAgeMs = Math.min(Math.max(queueMaxAgeSeconds, 10), 3600) * 1000L;
    }

    public static ConnectionSettings from(LinkerConfig config) {
        if(config == null) return DEFAULTS;
        return new ConnectionSettings(
                config.getHeartbeatTimeoutSeconds(),
                config.getChatAckTimeoutSeconds(),
                config.getQueueMaxMessages(),
                config.getQueueMaxAgeSeconds());
    }
}
