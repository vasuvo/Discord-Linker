package me.lianecx.discordlinker.common.abstraction.core;

public interface LinkerConfig {

    boolean isTestVersion();

    String getPluginVersion();

    int getBotPort();

    void setBotPort(int port);

    String getTemplateChatMessage();

    String getTemplatePrivateMessage();

    String getTemplateReplyMessage();

    int getSyncCheckIntervalSeconds();

    int getChatConsoleFlushSeconds();

    int getChatConsoleMaxChars();

    /** Seconds without any packet from the bot before reconnecting; 0 disables. */
    int getHeartbeatTimeoutSeconds();

    /** Seconds to wait for the bot to acknowledge a chat message before re-sending it; 0 disables. */
    int getChatAckTimeoutSeconds();

    /** Most messages kept while the bot is unreachable. */
    int getQueueMaxMessages();

    /** Seconds a queued message is kept before it is dropped. */
    int getQueueMaxAgeSeconds();

    void reload();
}
