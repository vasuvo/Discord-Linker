# Our changes to DiscordLinker

DiscordLinker is made by Lianecx, MC-Linker (CC-BY-NC-4.0). This file lists everything ATDisc changed in it.
Anything not listed here is the author's original code. The author's code alone is on the branch `original`;
`python tools/fork.py diff DiscordLinker` in the ATDisc workspace shows the exact difference.

Each entry needs What, Why, Files (in backticks, `*` allowed), Since and Status. How it works:
`plugins/MODIFYING.md` in the workspace.

## C1: Project files and version

- **What:** This document, the fork notice in the README, our `CHANGELOG.md` entry, and the version number. The bot and the update check are still told the author's version number.
- **Why:** Labels the build as ours.
- **Files:** `README.md`, `CHANGELOG.md`, `gradle.properties`, `src/main/java/me/lianecx/discordlinker/common/network/client/ClientManager.java`
- **Since:** 4.4.1-atdisc.1 (d51c531)
- **Status:** active
- **When updating:** Put our `CHANGELOG.md` entry above the author's newest one.

## C2: Chat is not lost when the connection dies silently

- **What:** Chat waits for the bot to confirm it. Without an answer in `chat_ack_timeout_seconds` (10) the connection is reopened and the messages are sent again. A connection that has been silent for `heartbeat_timeout_seconds` (35) is reopened too. Reconnecting is faster (10 s attempts, at most 30 s between them, no reuse of dead connections), and the log says why the connection dropped and for how long.
- **Why:** The link dropped a few times a day. The original took up to 45 s to notice, lost the chat sent meanwhile, and the bot posted "Server Disconnected".
- **Files:** `src/main/java/me/lianecx/discordlinker/common/network/client/WebSocketDiscordClient.java`, `src/main/java/me/lianecx/discordlinker/common/network/client/OfflineSendBuffer.java`, `src/main/java/me/lianecx/discordlinker/common/network/client/ConnectionSettings.java`, `src/main/java/me/lianecx/discordlinker/common/network/client/ClientManager.java`
- **Since:** 4.4.1-atdisc.1 (d51c531)
- **Status:** active

## C3: Settings for it

- **What:** `heartbeat_timeout_seconds`, `chat_ack_timeout_seconds`, `queue_max_messages` (100) and `queue_max_age_seconds` (300, was fixed at 120) in `config.yml`.
- **Why:** To tune C2 without a new build.
- **Files:** `src/main/java/me/lianecx/discordlinker/architectury/implementation/ModConfig.java`, `src/main/java/me/lianecx/discordlinker/spigot/implementation/SpigotConfig.java`, `src/main/java/me/lianecx/discordlinker/common/abstraction/core/LinkerConfig.java`, `src/main/resources/config.yml`
- **Since:** 4.4.1-atdisc.1 (d51c531)
- **Status:** active

## C4: No error when a quit message is empty

- **What:** Handles a quit message that another plugin (vane) set to nothing.
- **Why:** The original failed, so Discord got no quit message.
- **Files:** `src/main/java/me/lianecx/discordlinker/common/util/MinecraftChatColor.java`
- **Since:** 4.4.1-atdisc.1 (d51c531)
- **Status:** active

## C5: Connection test tool

- **What:** `tools/conntest` replays network failures against a stand-in bot. It is not in the jar.
- **Why:** To test C2 without the real bot.
- **Files:** `tools/conntest/*`
- **Since:** 4.4.1-atdisc.1 (d51c531)
- **Status:** active

## Updates from the author

| Date | Author's version | Our version | Notes |
| :--- | :--- | :--- | :--- |
| 2026-12-09 | 4.4.1 | 4.4.1-atdisc.1 | Starting point (574a55f) |
