package me.lianecx.discordlinker.common.network.client;

import com.google.gson.JsonObject;
import com.google.gson.JsonSyntaxException;
import io.socket.client.Ack;
import io.socket.client.AckWithTimeout;
import io.socket.client.IO;
import io.socket.client.Socket;
import io.socket.emitter.Emitter;
import me.lianecx.discordlinker.common.ConnJson;
import me.lianecx.discordlinker.common.util.JsonUtil;
import me.lianecx.discordlinker.common.util.MinecraftChatColor;
import me.lianecx.discordlinker.common.network.protocol.responses.DiscordEventResponse;
import okhttp3.Dispatcher;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.WebSocket;
import okhttp3.WebSocketListener;
import okio.ByteString;
import org.jetbrains.annotations.NotNull;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import static me.lianecx.discordlinker.common.DiscordLinkerCommon.*;
import static me.lianecx.discordlinker.common.network.client.ClientManager.BOT_URI;

public final class WebSocketDiscordClient implements DiscordClient {

    public static final int DEFAULT_RECONNECTION_ATTEMPTS = Integer.MAX_VALUE; // Default to unlimited reconnection attempts

    private static final long RECONNECT_BASE_DELAY_MS = 5000;
    private static final long RECONNECT_MAX_DELAY_MS = 30000; // upstream: 60 s; one server retrying every 15-45 s is still gentle

    private static final long ACK_TIMEOUT_MS = 10_000;
    private static final long TIMEOUT_LOG_INTERVAL_MS = 60_000;

    private final AtomicLong lastTimeoutLog = new AtomicLong(0);
    private final AtomicInteger suppressedTimeoutLogs = new AtomicInteger(0);

    private static final long WATCHDOG_INTERVAL_MS = 2_000;
    private static final long CONNECT_TIMEOUT_MS = 10_000;

    private final ConnectionSettings settings;
    private final OfflineSendBuffer sendBuffer;

    /** Last time anything (ping, event, ack) arrived from the bot, on any transport. */
    private final AtomicLong lastInboundMs = new AtomicLong(System.currentTimeMillis());
    /** When the current outage started, 0 while connected. */
    private final AtomicLong disconnectedSinceMs = new AtomicLong(0);
    /** Set while we deliberately drop and reopen a connection that looks dead. */
    private final AtomicBoolean forcingReconnect = new AtomicBoolean(false);
    private volatile String lastDisconnectReason;
    private final ScheduledExecutorService watchdog = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "DiscordLinker-ConnectionWatchdog");
        thread.setDaemon(true);
        return thread;
    });

    private final Dispatcher dispatcher = new Dispatcher();
    private final ExecutorService pool = dispatcher.executorService();
    private final Map<String, Long> rateLimitedUntil = new ConcurrentHashMap<>();
    private Socket socket;
    private OkHttpClient okHttpClient;

    public WebSocketDiscordClient(Map<String, String> auth, Map<String, String> query, ConnectionSettings settings) {
        this(auth, query, DEFAULT_RECONNECTION_ATTEMPTS, settings);
    }

    public WebSocketDiscordClient(Map<String, String> auth, Map<String, String> query, int reconnectionAttempts, ConnectionSettings settings) {
        this.settings = settings;
        this.sendBuffer = new OfflineSendBuffer(
                new OfflineSendBuffer.Settings(settings.queueMaxEvents, settings.queueMaxAgeMs, ACK_TIMEOUT_MS, settings.chatAckTimeoutMs),
                this::isConnected, this::rateLimitRemainingMs,
                new OfflineSendBuffer.Sink() {
                    @Override
                    public void emit(String event, Object[] payload, Consumer<DiscordEventResponse> callback) {
                        WebSocketDiscordClient.this.emit(event, payload, callback);
                    }

                    @Override
                    public void emitConfirmed(String event, Object[] payload, Runnable onAck) {
                        WebSocketDiscordClient.this.emitConfirmed(event, payload, onAck);
                    }
                },
                () -> forceReconnect("the Discord Bot did not confirm a chat message within " + settings.chatAckTimeoutMs / 1000 + "s"));

        OkHttpClient okHttpClient = this.okHttpClient = new OkHttpClient.Builder()
                .dispatcher(dispatcher)
                .readTimeout(1, TimeUnit.MINUTES) // important for HTTP long-polling
                // Long-polling: every response is traffic from the bot (pings arrive as poll responses)
                .addInterceptor(chain -> {
                    Response response = chain.proceed(chain.request());
                    markInbound();
                    return response;
                })
                .build();
        // WebSocket: wrap the listener so every frame from the bot counts as a sign of life
        WebSocket.Factory webSocketFactory = (request, listener) -> okHttpClient.newWebSocket(request, new InboundTrackingListener(listener));

        String queryString = query.entrySet().stream()
                .filter(e -> e.getValue() != null)
                .map(e -> e.getKey() + "=" + e.getValue())
                .collect(Collectors.joining("&"));

        IO.Options ioOptions = new IO.Options();
        ioOptions.callFactory = okHttpClient;
        ioOptions.webSocketFactory = webSocketFactory;
        ioOptions.auth = auth;
        ioOptions.query = queryString;
        ioOptions.reconnection = true;
        ioOptions.reconnectionDelay = RECONNECT_BASE_DELAY_MS;
        ioOptions.reconnectionDelayMax = RECONNECT_MAX_DELAY_MS;
        ioOptions.randomizationFactor = 0.5;
        ioOptions.reconnectionAttempts = reconnectionAttempts;
        // Give up on a connection attempt after 10 s instead of socket.io's 20 s, so an attempt that hangs during a
        // short network outage is retried sooner (and more likely to land before the bot's own 45 s timeout).
        ioOptions.timeout = CONNECT_TIMEOUT_MS;

        Socket socket = IO.socket(BOT_URI, ioOptions);

        socket.on(Socket.EVENT_CONNECT_ERROR, args -> {
            getLogger().debug("[Socket.io] Connect error: " + Arrays.toString(args));

            try {
                String message = JsonUtil.parseJsonObject(args).get("message").getAsString();
                // Namespace-level rejection from the bot (bad token / server error). socket.io does
                // not auto-reconnect on these (the transport is fine), which is what we want — no point
                // retrying a bad token. Handled elsewhere.
                if(message.equals("Unauthorized") || message.equals("Server Error")) return;
            }
            catch(Exception ignored) {}

            // Transport failure (bot unreachable). socket.io's built-in reconnection handles the retry
            // with the exponential backoff + jitter configured above
            getLogger().info(MinecraftChatColor.RED + "Could not reach the Discord Bot! Reconnecting...");
        });
        socket.on(Socket.EVENT_CONNECT, args -> {
            getLogger().debug("[Socket.io] Connected with args: " + Arrays.toString(args));
            markInbound();
            forcingReconnect.set(false);
            long since = disconnectedSinceMs.getAndSet(0);
            if(since == 0) getLogger().info(MinecraftChatColor.GREEN + "Connected to the Discord Bot!");
            else {
                int queued = sendBuffer.size();
                getLogger().info(MinecraftChatColor.GREEN + "Reconnected to the Discord Bot after " + (System.currentTimeMillis() - since) / 1000 + "s"
                        + (lastDisconnectReason != null ? " (disconnected: " + lastDisconnectReason + ")" : "")
                        + (queued > 0 ? "; sending " + queued + " queued message" + (queued == 1 ? "" : "s") : "") + ".");
                lastDisconnectReason = null;
            }
            // Reconcile synced roles and update member count on connect to ensure consistency after bot restarts or disconnects
            getClientManager().reconcileSyncedRoles();
            getClientManager().updateStatsChannel(ConnJson.StatsChannel.StatsChannelEvent.MEMBERS);
            sendBuffer.flush();
        });

        socket.on(Socket.EVENT_DISCONNECT, args -> {
            getLogger().debug("[Socket.io] Disconnected with args: " + Arrays.toString(args));
            String reason = args.length > 0 ? String.valueOf(args[0]) : "unknown";
            disconnectedSinceMs.compareAndSet(0, System.currentTimeMillis());
            // Unconfirmed chat goes back into the queue, to be sent again on the next connection
            sendBuffer.connectionLost();
            evictPooledConnections();

            if(forcingReconnect.get()) {
                // Our own reconnect, already logged in forceReconnect (socket.io reports it as "forced close")
            }
            // Server or client initiated disconnect, no reconnect
            else if(reason.equals("io server disconnect") || reason.equals("io client disconnect"))
                getLogger().info(MinecraftChatColor.RED + "Disconnected from the Discord Bot!");
            else {
                lastDisconnectReason = reason;
                getLogger().info(MinecraftChatColor.RED + "Disconnected from the Discord Bot (" + reason + ")! Reconnecting...");
            }

            // Server disconnected, meaning someone ran /disconnect
            if(args[0].equals("io server disconnect")) {
                sendBuffer.clear();
                if(getConnJson() == null) {
                    getLogger().info(MinecraftChatColor.YELLOW + "No connection data found to clean up.");
                    return;
                }
                getConnJson().delete();

                syncChatConsoleForwarding();
                getTeamsAndGroupsBridge().stopTeamCheck();
                getTeamsAndGroupsBridge().stopGroupCheck();
            }
        });

        this.socket = socket;

        watchdog.scheduleWithFixedDelay(this::checkHeartbeat, WATCHDOG_INTERVAL_MS, WATCHDOG_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    private void markInbound() {
        lastInboundMs.set(System.currentTimeMillis());
    }

    /**
     * A connection can die without either side being told (no FIN/RST reaches us). socket.io then only notices after
     * pingInterval + pingTimeout (45 s with the bot's defaults), and everything emitted meanwhile is lost. The bot
     * pings every 25 s, so a longer silence means the connection is gone: reopen it straight away.
     */
    private void checkHeartbeat() {
        try {
            if(settings.heartbeatTimeoutMs <= 0 || !isConnected() || forcingReconnect.get()) return;
            long silentMs = System.currentTimeMillis() - lastInboundMs.get();
            if(silentMs > settings.heartbeatTimeoutMs)
                forceReconnect("nothing received from the Discord Bot for " + silentMs / 1000 + "s");
        }
        catch(Throwable t) {
            getLogger().debug("[Socket.io] Heartbeat check failed: " + t);
        }
    }

    /**
     * Drops the current connection and opens a new one. On the bot's side the new connection replaces the old one,
     * which suppresses its "Server Disconnected" message if the bot had not given up on the old one yet.
     */
    private void forceReconnect(String reason) {
        if(!forcingReconnect.compareAndSet(false, true)) return;
        if(!isConnected()) {
            // Already down: socket.io's own reconnection is in charge
            forcingReconnect.set(false);
            return;
        }
        lastDisconnectReason = reason;
        getLogger().warn(MinecraftChatColor.YELLOW + "Connection to the Discord Bot looks dead (" + reason + "). Reconnecting...");
        socket.disconnect();
        // The long-polling handshake would otherwise reuse a pooled keep-alive connection that died with the rest
        evictPooledConnections();
        socket.connect();
    }

    /** Pooled HTTP connections may be as dead as the socket; make the next attempt open a fresh one. */
    private void evictPooledConnections() {
        try {
            okHttpClient.connectionPool().evictAll();
        }
        catch(Throwable t) {
            getLogger().debug("[Socket.io] Could not clear the connection pool: " + t);
        }
    }

    /** Wraps the socket.io WebSocket listener to record traffic from the bot. */
    private final class InboundTrackingListener extends WebSocketListener {
        private final WebSocketListener delegate;

        InboundTrackingListener(WebSocketListener delegate) {
            this.delegate = delegate;
        }

        @Override
        public void onOpen(@NotNull WebSocket webSocket, @NotNull Response response) {
            markInbound();
            delegate.onOpen(webSocket, response);
        }

        @Override
        public void onMessage(@NotNull WebSocket webSocket, @NotNull String text) {
            markInbound();
            delegate.onMessage(webSocket, text);
        }

        @Override
        public void onMessage(@NotNull WebSocket webSocket, @NotNull ByteString bytes) {
            markInbound();
            delegate.onMessage(webSocket, bytes);
        }

        @Override
        public void onClosing(@NotNull WebSocket webSocket, int code, @NotNull String reason) {
            delegate.onClosing(webSocket, code, reason);
        }

        @Override
        public void onClosed(@NotNull WebSocket webSocket, int code, @NotNull String reason) {
            delegate.onClosed(webSocket, code, reason);
        }

        @Override
        public void onFailure(@NotNull WebSocket webSocket, @NotNull Throwable t, Response response) {
            delegate.onFailure(webSocket, t, response);
        }
    }

    public void setReconnectionAttempts(int reconnectionAttempts) {
        socket.io().reconnectionAttempts(reconnectionAttempts);
    }

    @Override
    public CompletableFuture<Boolean> connect() {
        if(isConnected()) socket.disconnect(); // Reset connection if already connected

        CompletableFuture<Boolean> future = new CompletableFuture<>();
        AtomicBoolean done = new AtomicBoolean(false);

        final Emitter.Listener[] connectListener = new Emitter.Listener[1];
        final Emitter.Listener[] errorListener = new Emitter.Listener[1];

        Runnable listenerCleanup = () -> {
            socket.off(Socket.EVENT_CONNECT, connectListener[0]);
            socket.off(Socket.EVENT_CONNECT_ERROR, errorListener[0]);
        };

        connectListener[0] = args -> {
            if(done.compareAndSet(false, true)) {
                listenerCleanup.run();
                future.complete(true);
            }
        };

        errorListener[0] = args -> {
            if(done.compareAndSet(false, true)) {
                listenerCleanup.run();
                future.complete(false);
            }
        };

        socket.on(Socket.EVENT_CONNECT, connectListener[0]);
        socket.on(Socket.EVENT_CONNECT_ERROR, errorListener[0]);

        socket.connect();
        return future;
    }


    @Override
    public void on(String event, Function<Object[], CompletableFuture<DiscordEventResponse>> handler) {
        socket.on(event, args -> handleEvent(args, handler));
    }

    @Override
    public void once(String event, Function<Object[], CompletableFuture<DiscordEventResponse>> handler) {
        socket.once(event, args -> handleEvent(args, handler));
    }

    @Override
    public void onAny(BiFunction<String, Object[], CompletableFuture<DiscordEventResponse>> handler) {
        socket.onAnyIncoming(args -> {
            if(args == null || args.length < 1) return;
            if(!(args[0] instanceof String)) return;

            String event = (String) args[0];

            // Strip event name from args, keep rest (including potential Ack)
            Object[] eventArgs = new Object[args.length - 1];
            System.arraycopy(args, 1, eventArgs, 0, args.length - 1);

            handleEvent(eventArgs, data -> {
                getLogger().debug("[Socket.io] Parsed event: " + event + ", data: " + Arrays.toString(data));
                return handler.apply(event, data);
            });
        });
    }

    /**
     * Extracts the Ack from the raw args, strips it from the data, calls the handler, and responds to the Ack.
     */
    private void handleEvent(Object[] args, Function<Object[], CompletableFuture<DiscordEventResponse>> handler) {
        try {
            Ack ack = getAckFromArgs(args);

            // Remove the last argument if it's an Ack
            Object[] data = args;
            if(ack != null) {
                data = new Object[args.length - 1];
                System.arraycopy(args, 0, data, 0, args.length - 1);
            }

            CompletableFuture<DiscordEventResponse> response = handler.apply(data);
            respondToAckFuture(ack, response);
        }
        catch(JsonSyntaxException ignored) {}
    }

    private Ack getAckFromArgs(Object[] args) {
        if(args.length == 0) return null;
        Object lastArg = args[args.length - 1];
        if(lastArg instanceof Ack) return (Ack) lastArg;
        return null;
    }

    private void respondToAckFuture(Ack ack, CompletableFuture<DiscordEventResponse> future) {
        if(ack == null || future == null) return;

        future.whenComplete((response, err) -> {
            if(err != null) respondToAck(ack, DiscordEventResponse.UNKNOWN);
            else respondToAck(ack, response);
        });
    }

    private void respondToAck(Ack ack, DiscordEventResponse response) {
        getLogger().debug("[Socket.io] Responding to Ack with JSON: " + response.getData());
        ack.call(response.getData());
    }

    @Override
    public void send(String event, Object[] payload) {
        dispatch(event, payload, null);
    }

    @Override
    public void send(String event, Object[] payload, Consumer<DiscordEventResponse> callback) {
        dispatch(event, payload, callback);
    }

    /**
     * Shared path of both {@code send} overloads: rate limit, then the offline buffer, then the socket.
     * @param callback nullable
     */
    private void dispatch(String event, Object[] payload, Consumer<DiscordEventResponse> callback) {
        if(isRateLimited(event)) {
            getLogger().warn("[Socket.io] Dropping event '" + event + "' due to rate limit.");
            if(callback != null) callback.accept(DiscordEventResponse.RATE_LIMITED);
            return;
        }

        // Chat always goes through the buffer, which waits for the bot's confirmation and re-sends if none comes
        if(callback == null && sendBuffer.isConfirmed(event)) {
            if(!sendBuffer.offer(event, payload, null))
                getLogger().debug("[Socket.io] Dropping event '" + event + "' because the send buffer is shut down.");
            return;
        }

        if(!isConnected()) {
            if(sendBuffer.offer(event, payload, callback)) {
                getLogger().debug("[Socket.io] Buffered event '" + event + "' until the Discord Bot is reachable again.");
            }
            else {
                getLogger().debug("[Socket.io] Dropping event '" + event + "' because the Discord Bot is not connected.");
                if(callback != null) callback.accept(null);
            }
            return;
        }

        emit(event, payload, callback);
    }

    /**
     * Emits on the socket without buffering or rate-limit checks. Also the {@link OfflineSendBuffer.Sink}.
     * @param callback nullable; if set, the bot's ack is awaited and forwarded to it
     */
    private void emit(String event, Object[] payload, Consumer<DiscordEventResponse> callback) {
        if(callback == null) {
            getLogger().debug("[Socket.io] Emitting event: " + event + ", payload: " + Arrays.toString(payload));
            socket.emit(event, payload);
            return;
        }

        getLogger().debug("[Socket.io] Emitting event with callback: " + event + ", payload: " + Arrays.toString(payload));
        socket.emit(event, payload, new AckWithTimeout(ACK_TIMEOUT_MS) {
            @Override
            public void onSuccess(Object... args) {
                // Assume the response is JSON
                if(args.length == 0) {
                    callback.accept(null);
                    return;
                }

                // JSON response
                JsonObject json = JsonUtil.parseJsonObject(args);
                if(json == null) {
                    callback.accept(null);
                    return;
                }

                DiscordEventResponse response = new DiscordEventResponse(json, true);
                getLogger().debug("[Socket.io] Parsed Ack response: " + response.getData());

                // If rate-limited, store the per-event expiry and forward the response
                if(response.isRateLimited()) {
                    long retryMs = response.getRetryMs();
                    if(retryMs > 0) rateLimitedUntil.put(event, System.currentTimeMillis() + retryMs);
                    getLogger().warn("[Socket.io] Rate limited on '" + event + "' for " + retryMs + "ms.");
                }

                callback.accept(response);
            }

            @Override
            public void onTimeout() {
                // AckWithTimeout (socket.io-client) only stops its Timer thread on success; without this every
                // timed-out request leaks a non-daemon thread until the JVM can no longer create threads.
                cancelTimer();
                logTimeout();
                callback.accept(null);
            }
        });
    }

    /**
     * Emits with a plain ack (no per-emit timer thread); {@link OfflineSendBuffer} handles the timeout.
     * The bot acks chat as soon as it is received, before processing it.
     */
    private void emitConfirmed(String event, Object[] payload, Runnable onAck) {
        getLogger().debug("[Socket.io] Emitting confirmed event: " + event + ", payload: " + Arrays.toString(payload));
        socket.emit(event, payload, (Ack) args -> onAck.run());
    }

    /**
     * Logs ack timeouts at most once per {@link #TIMEOUT_LOG_INTERVAL_MS}. The log line itself can be forwarded to the
     * Discord console channel, which is another request that can time out, so an unthrottled log would feed itself.
     */
    private void logTimeout() {
        long now = System.currentTimeMillis();
        long last = lastTimeoutLog.get();
        if(now - last >= TIMEOUT_LOG_INTERVAL_MS && lastTimeoutLog.compareAndSet(last, now)) {
            int suppressed = suppressedTimeoutLogs.getAndSet(0);
            getLogger().warn(MinecraftChatColor.RED + "Request to Discord Bot timed out."
                    + (suppressed > 0 ? " (" + suppressed + " more timeouts since the last report)" : ""));
        }
        else suppressedTimeoutLogs.incrementAndGet();
    }

    /** @return ms until the event's rate limit ends, or 0 if it is not rate-limited. */
    private long rateLimitRemainingMs(String event) {
        Long until = rateLimitedUntil.get(event);
        if(until == null) return 0;

        long remaining = until - System.currentTimeMillis();
        if(remaining > 0) return remaining;
        // Expired: remove only this deadline, not one that a concurrent ack just stored.
        rateLimitedUntil.remove(event, until);
        return 0;
    }

    private boolean isRateLimited(String event) {
        return rateLimitRemainingMs(event) > 0;
    }

    @Override
    public void disconnect() {
        watchdog.shutdownNow();
        sendBuffer.shutdown();

        boolean wasConnected = isConnected();
        socket.disconnect(); // also stops socket.io's reconnect loop while offline

        // https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/concurrent/ExecutorService.html#:~:text=Further%20customization%20is%20also%20possible.%20For%20example%2C%20the%20following%20method%20shuts%20down%20an%20ExecutorService%20in%20two%20phases%2C%20first%20by%20calling%20shutdown%20to%20reject%20incoming%20tasks%2C%20and%20then%20calling%20shutdownNow%2C%20if%20necessary%2C%20to%20cancel%20any%20lingering%20tasks%3A
        pool.shutdown(); // Disable new tasks from being submitted
        if(!wasConnected) return; // nothing in flight worth waiting for

        try {
            // Wait a while for existing tasks to terminate
            if(!pool.awaitTermination(60, TimeUnit.SECONDS)) {
                pool.shutdownNow(); // Cancel currently executing tasks
                // Wait a while for tasks to respond to being cancelled
                if(!pool.awaitTermination(60, TimeUnit.SECONDS))
                    getLogger().error("Pool did not terminate");
            }
        }
        catch(InterruptedException ex) {
            // (Re-)Cancel if current thread also interrupted
            pool.shutdownNow();
            // Preserve interrupt status
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isConnected() {
        return socket != null && socket.connected();
    }
}
