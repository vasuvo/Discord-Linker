package me.lianecx.discordlinker.common.network.client;

import me.lianecx.discordlinker.common.network.protocol.responses.DiscordEventResponse;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.ToLongFunction;

/**
 * Holds selected events while the Discord Bot is offline and delivers them once it is back. Chat events are also
 * <em>confirmed</em>: they stay tracked until the bot acknowledges them, and go back into the queue if the connection
 * drops or the acknowledgement does not arrive in time. That covers a connection that died without either side
 * noticing yet: the socket still looks connected, so without confirmation the event would be written into a dead
 * connection and lost.
 * <ul>
 *   <li>Only {@link #BUFFERABLE_EVENTS} are accepted, at most {@link Settings#maxEvents} of them (when full, the
 *       oldest is dropped).</li>
 *   <li>Each entry gets a fixed deadline when it is offered: {@link Settings#callbackTtlMs} if it has a callback
 *       (someone is waiting for it), otherwise {@link Settings#ttlMs}. The deadline is never reset; when it passes,
 *       the entry is removed. An entry that goes back into the queue keeps its original deadline.</li>
 *   <li>Delivery is oldest first, one entry at a time, and stops if the connection drops again.</li>
 *   <li>A confirmed entry that is not acknowledged within {@link Settings#confirmTimeoutMs} sends every unconfirmed
 *       entry back to the front of the queue, pauses delivery until {@link #flush()}, and reports the connection as
 *       dead. An entry can therefore arrive twice if only its acknowledgement was lost.</li>
 *   <li>An entry without a callback whose event is still rate-limited waits for the rate limit to end. An entry with a
 *       callback gets {@link DiscordEventResponse#RATE_LIMITED} instead.</li>
 *   <li>Dropped, evicted and expired entries complete their callback with {@code null}.</li>
 * </ul>
 * Delivery and expiry run on one internal thread.
 */
final class OfflineSendBuffer {

    /** Fire-and-forget events worth delivering late after a short disconnect. Everything else fails fast while offline. */
    private static final Set<String> BUFFERABLE_EVENTS = new HashSet<>(Arrays.asList("chat", "remove-synced-role"));
    /** Events that always go through this buffer and are re-sent until the bot acknowledges them. */
    private static final Set<String> CONFIRMED_EVENTS = new HashSet<>(Arrays.asList("chat"));

    static final class Settings {
        final int maxEvents;
        final long ttlMs;
        final long callbackTtlMs;
        /** 0 disables confirmation: confirmed events are sent like any other. */
        final long confirmTimeoutMs;

        Settings(int maxEvents, long ttlMs, long callbackTtlMs, long confirmTimeoutMs) {
            this.maxEvents = Math.max(maxEvents, 1);
            this.ttlMs = Math.max(ttlMs, 1);
            this.callbackTtlMs = Math.max(callbackTtlMs, 1);
            this.confirmTimeoutMs = Math.max(confirmTimeoutMs, 0);
        }
    }

    /** Emits an event on the socket without any buffering or rate-limit checks. */
    interface Sink {
        /** @param callback nullable */
        void emit(String event, Object[] payload, Consumer<DiscordEventResponse> callback);

        /** Emits an event and runs {@code onAck} when the bot acknowledges it. */
        void emitConfirmed(String event, Object[] payload, Runnable onAck);
    }

    private static final class PendingSend {
        final String event;
        final Object[] payload;
        final Consumer<DiscordEventResponse> callback; // nullable
        final boolean confirmed;
        final long deadline;
        ScheduledFuture<?> expiry; // guarded by pendingSends; set while queued
        ScheduledFuture<?> ackTimeout; // guarded by pendingSends; set while in flight

        PendingSend(String event, Object[] payload, Consumer<DiscordEventResponse> callback, boolean confirmed, long deadline) {
            this.event = event;
            this.payload = payload;
            this.callback = callback;
            this.confirmed = confirmed;
            this.deadline = deadline;
        }

        void complete(DiscordEventResponse response) {
            if(callback != null) callback.accept(response);
        }
    }

    private final Settings settings;
    private final BooleanSupplier connected;
    private final ToLongFunction<String> rateLimitRemainingMs;
    private final Sink sink;
    private final Runnable onConfirmTimeout;

    private final ScheduledThreadPoolExecutor scheduler = createScheduler();

    // All guarded by pendingSends.
    private final Deque<PendingSend> pendingSends = new ArrayDeque<>();
    /** Sent, waiting for the bot's acknowledgement, oldest first. */
    private final Deque<PendingSend> inFlight = new ArrayDeque<>();
    private boolean shutdown;
    /** Set when an acknowledgement timed out; delivery waits for the next {@link #flush()} (a new connection). */
    private boolean paused;
    private ScheduledFuture<?> rateLimitRetry;

    /** @param onConfirmTimeout runs (off the lock) when a confirmed entry was not acknowledged in time */
    OfflineSendBuffer(Settings settings, BooleanSupplier connected, ToLongFunction<String> rateLimitRemainingMs, Sink sink, Runnable onConfirmTimeout) {
        this.settings = settings;
        this.connected = connected;
        this.rateLimitRemainingMs = rateLimitRemainingMs;
        this.sink = sink;
        this.onConfirmTimeout = onConfirmTimeout;
    }

    private static ScheduledThreadPoolExecutor createScheduler() {
        ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable, "DiscordLinker-SendBuffer");
            thread.setDaemon(true);
            return thread;
        });
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }

    /** @return true if sends of this event (without a callback) must go through {@link #offer} even while connected */
    boolean isConfirmed(String event) {
        return settings.confirmTimeoutMs > 0 && CONFIRMED_EVENTS.contains(event);
    }

    /**
     * Queues an event. Call while the bot is offline, or for a {@linkplain #isConfirmed confirmed} event at any time.
     * @return false if the event is not buffered (or the buffer is shut down); the caller should drop it.
     */
    boolean offer(String event, Object[] payload, Consumer<DiscordEventResponse> callback) {
        if(!BUFFERABLE_EVENTS.contains(event)) return false;

        boolean confirmed = callback == null && isConfirmed(event);
        long ttlMs = callback != null ? settings.callbackTtlMs : settings.ttlMs;
        PendingSend pending = new PendingSend(event, payload, callback, confirmed, System.currentTimeMillis() + ttlMs);
        List<PendingSend> evicted;
        synchronized(pendingSends) {
            if(shutdown) return false;

            pendingSends.addLast(pending);
            pending.expiry = scheduler.schedule(() -> expire(pending), ttlMs, TimeUnit.MILLISECONDS);
            evicted = trimLocked();

            // The connection may have come back (and flushed) after the caller's offline check.
            if(connected.getAsBoolean()) scheduler.execute(this::deliver);
        }

        for(PendingSend p : evicted) p.complete(null);
        return true;
    }

    /** Delivers everything that is queued. Call once the connection is (back) up. */
    void flush() {
        synchronized(pendingSends) {
            paused = false;
            if(!shutdown) scheduler.execute(this::deliver);
        }
    }

    /** The connection dropped: unacknowledged entries go back to the front of the queue. */
    void connectionLost() {
        List<PendingSend> evicted;
        synchronized(pendingSends) {
            requeueInFlightLocked();
            evicted = trimLocked();
        }
        for(PendingSend p : evicted) p.complete(null);
    }

    /** @return entries waiting to be sent or acknowledged */
    int size() {
        synchronized(pendingSends) {
            return pendingSends.size() + inFlight.size();
        }
    }

    /** Drops everything that is queued; callbacks get {@code null}. */
    void clear() {
        for(PendingSend p : drain()) p.complete(null);
    }

    /** Drops everything that is queued (callbacks get {@code null}), rejects further offers and stops the thread. */
    void shutdown() {
        List<PendingSend> dropped;
        synchronized(pendingSends) {
            shutdown = true;
            dropped = drain();
        }
        scheduler.shutdownNow();
        for(PendingSend p : dropped) p.complete(null);
    }

    /** Runs on the scheduler thread, so deliveries never overlap. */
    private void deliver() {
        PendingSend next;
        while((next = takeNext()) != null) {
            final PendingSend sent = next;
            if(sent.confirmed)
                sink.emitConfirmed(sent.event, sent.payload, () -> acknowledged(sent));
            else if(sent.callback != null && rateLimitRemainingMs.applyAsLong(sent.event) > 0)
                sent.complete(DiscordEventResponse.RATE_LIMITED);
            else
                sink.emit(sent.event, sent.payload, sent.callback);
        }
    }

    /**
     * Removes and returns the oldest deliverable entry, or {@code null} if the bot is offline or nothing can be sent.
     * An entry only leaves the queue here, right before it is emitted, so the rest keep their deadlines if the
     * connection drops mid-flush. A confirmed entry moves to {@link #inFlight} until it is acknowledged.
     * Rate-limited entries without a callback are skipped and retried when the earliest of those rate limits ends.
     */
    private PendingSend takeNext() {
        synchronized(pendingSends) {
            if(shutdown || paused || !connected.getAsBoolean()) return null;

            long retryInMs = Long.MAX_VALUE;
            for(Iterator<PendingSend> it = pendingSends.iterator(); it.hasNext(); ) {
                PendingSend p = it.next();
                long wait = p.callback == null ? rateLimitRemainingMs.applyAsLong(p.event) : 0;
                if(wait > 0) {
                    retryInMs = Math.min(retryInMs, wait);
                    continue;
                }
                it.remove();
                p.expiry.cancel(false);
                if(p.confirmed) {
                    inFlight.addLast(p);
                    p.ackTimeout = scheduler.schedule(() -> acknowledgementTimedOut(p), settings.confirmTimeoutMs, TimeUnit.MILLISECONDS);
                }
                return p;
            }

            if(rateLimitRetry != null) rateLimitRetry.cancel(false);
            rateLimitRetry = retryInMs == Long.MAX_VALUE ? null : scheduler.schedule(this::deliver, retryInMs, TimeUnit.MILLISECONDS);
            return null;
        }
    }

    private void acknowledged(PendingSend p) {
        synchronized(pendingSends) {
            if(inFlight.remove(p)) p.ackTimeout.cancel(false);
            // A late acknowledgement for an entry that was already queued again: the bot has it, don't send it twice.
            else if(pendingSends.remove(p)) p.expiry.cancel(false);
        }
    }

    private void acknowledgementTimedOut(PendingSend p) {
        List<PendingSend> evicted;
        synchronized(pendingSends) {
            if(!inFlight.contains(p)) return;
            paused = true;
            requeueInFlightLocked();
            evicted = trimLocked();
        }
        for(PendingSend e : evicted) e.complete(null);
        if(onConfirmTimeout != null) onConfirmTimeout.run();
    }

    /** Moves every in-flight entry back to the front of the queue, in order, with its original deadline. */
    private void requeueInFlightLocked() {
        long now = System.currentTimeMillis();
        for(Iterator<PendingSend> it = inFlight.descendingIterator(); it.hasNext(); ) {
            PendingSend p = it.next();
            p.ackTimeout.cancel(false);
            pendingSends.addFirst(p);
            p.expiry = scheduler.schedule(() -> expire(p), Math.max(p.deadline - now, 0), TimeUnit.MILLISECONDS);
        }
        inFlight.clear();
    }

    /** Drops the oldest entries until the queue fits; returns them so their callbacks run off the lock. */
    private List<PendingSend> trimLocked() {
        List<PendingSend> evicted = new ArrayList<>();
        while(pendingSends.size() > settings.maxEvents) {
            PendingSend e = pendingSends.pollFirst();
            e.expiry.cancel(false);
            evicted.add(e);
        }
        return evicted;
    }

    /** Deadline reached: if the entry is still queued, remove it so it can never be sent, and fail its callback. */
    private void expire(PendingSend pending) {
        boolean removed;
        synchronized(pendingSends) {
            removed = pendingSends.remove(pending);
        }
        if(removed) pending.complete(null);
    }

    /** Empties the queue and the in-flight list and cancels their timers. */
    private List<PendingSend> drain() {
        synchronized(pendingSends) {
            List<PendingSend> drained = new ArrayList<>(inFlight);
            for(PendingSend p : inFlight) p.ackTimeout.cancel(false);
            inFlight.clear();
            for(PendingSend p : pendingSends) p.expiry.cancel(false);
            drained.addAll(pendingSends);
            pendingSends.clear();
            return drained;
        }
    }
}
