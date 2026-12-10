package com.utunoti.sdk;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

final class Scheduling {
    private Scheduling() {}

    record Budget(long deadline) {
        static Budget start(Duration duration) {
            return new Budget(System.nanoTime() + duration.toNanos());
        }

        long remaining() throws UtuNotiException, InterruptedException {
            if (Thread.interrupted()) throw new InterruptedException();
            long nanos = deadline - System.nanoTime();
            if (nanos <= 0) throw new UtuNotiException("TIMEOUT");
            return nanos;
        }

        Duration duration() throws UtuNotiException, InterruptedException {
            return Duration.ofNanos(remaining());
        }
    }

    static long delay(Instant when) {
        if (when == null) return 0;
        try {
            return Math.max(0, Duration.between(Instant.now(), when).toNanos());
        } catch (ArithmeticException outOfRange) {
            return when.isAfter(Instant.now()) ? Long.MAX_VALUE / 4 : 0;
        }
    }

    record Hint(UtuNotiException problem, long until) {
        static Hint retry(UtuNotiException problem) {
            return new Hint(problem, System.nanoTime() + delay(problem.retryAt()));
        }
    }

    static final class Gate {
        private boolean sent;
        private long last;
        private long lastInterval;
        private Hint retry;
        private Hint minuteRetry;
        private long blocked;
        private boolean blocking;
        private int backgroundRequests;
        private Gate bound;

        void bindTo(Gate target) {
            synchronized (this) {
                synchronized (target) {
                    if (sent && (!target.sent || last - target.last > 0)) {
                        target.last = last;
                        target.sent = true;
                        target.lastInterval = lastInterval;
                    }
                    if (blocking && (!target.blocking || blocked - target.blocked > 0)) {
                        target.blocked = blocked;
                        target.blocking = true;
                    }
                    target.notifyAll();
                }
                bound = target;
                notifyAll();
            }
        }

        Runnable acquire(Budget budget, long interval, boolean minute, boolean list, boolean background)
                throws UtuNotiException, InterruptedException {
            Gate next;
            synchronized (this) {
                while ((next = bound) == null) {
                    long left = budget.remaining();
                    long now = System.nanoTime();
                    long wait = sent ? Math.max(lastInterval, interval) - (now - last) : 0;
                    if (blocking) wait = Math.max(wait, blocked - now);
                    Hint active = minute ? minuteRetry : null;
                    if (list && retry != null && (active == null || retry.until - active.until > 0)) active = retry;
                    if (active != null && active.until - now > 0) {
                        long following = active.until - now;
                        if (following >= left) throw active.problem;
                        wait = Math.max(wait, following);
                    }
                    boolean slot = !background || backgroundRequests < 2;
                    if (wait <= 0 && slot) {
                        sent = true;
                        last = System.nanoTime();
                        lastInterval = interval;
                        if (background) {
                            backgroundRequests++;
                            return this::release;
                        }
                        return () -> {};
                    }
                    TimeUnit.NANOSECONDS.timedWait(this, wait > 0 ? Math.min(wait, left) : left);
                }
            }
            return next.acquire(budget, interval, minute, list, background);
        }

        private synchronized void release() {
            backgroundRequests--;
            notifyAll();
        }

        synchronized void defer(Instant when) {
            if (bound != null) {
                bound.defer(when);
                return;
            }
            long until = System.nanoTime() + delay(when);
            if (!blocking || until - blocked > 0) {
                blocked = until;
                blocking = true;
                notifyAll();
            }
        }

        synchronized void deferMinute(UtuNotiException problem) {
            Hint candidate = Hint.retry(problem);
            if (minuteRetry == null || candidate.until - minuteRetry.until > 0) {
                minuteRetry = candidate;
                notifyAll();
            }
        }

        synchronized void deferList(UtuNotiException problem) {
            Hint candidate = Hint.retry(problem);
            if (retry == null || candidate.until - retry.until > 0) {
                retry = candidate;
                notifyAll();
            }
        }

        synchronized Hint listHint() {
            return retry != null && retry.until - System.nanoTime() > 0 ? retry : null;
        }
    }

    record AccountKey(String environment, String account) {}
    static final Map<String, Gate> BOOTSTRAP = new ConcurrentHashMap<>();
    static final Map<AccountKey, Gate> ACCOUNTS = new ConcurrentHashMap<>();

    @FunctionalInterface
    interface Work<T> {
        T run(Budget operation, Consumer<Hint> announce) throws UtuNotiException, InterruptedException;
    }

    static final class Flights<K, T> {
        private final Map<K, Flight<T>> flights = new HashMap<>();

        private static final class Flight<T> {
            Future<T> future;
            volatile Hint hint;
            int waiters;
        }

        T join(K key, ExecutorService executor, Budget caller, Duration timeout, Work<T> work)
                throws UtuNotiException, InterruptedException {
            Flight<T> flight;
            synchronized (this) {
                flight = flights.get(key);
                if (flight == null || flight.future.isDone()) {
                    var started = new Flight<T>();
                    flight = started;
                    Budget operation = Budget.start(timeout);
                    started.future = executor.submit(() -> work.run(operation, hint -> started.hint = hint));
                    flights.put(key, flight);
                }
                flight.waiters++;
            }
            try {
                while (true) {
                    Hint hint = flight.hint;
                    if (hint != null && hint.until - caller.deadline >= 0 && !flight.future.isDone()) {
                        if (Thread.interrupted()) throw new InterruptedException();
                        throw hint.problem;
                    }
                    long left = caller.deadline - System.nanoTime();
                    if (left <= 0) {
                        if (hint != null) throw hint.problem;
                        throw new UtuNotiException("TIMEOUT");
                    }
                    try {
                        return flight.future.get(Math.min(left, 20_000_000), TimeUnit.NANOSECONDS);
                    } catch (TimeoutException retryWait) {
                        // Recheck any typed retry hint received from the pending request.
                    } catch (ExecutionException failed) {
                        throw failure(failed.getCause());
                    } catch (CancellationException cancelled) {
                        throw new UtuNotiException("CLIENT_CLOSED");
                    }
                }
            } finally {
                synchronized (this) {
                    if (--flight.waiters == 0 && flights.remove(key, flight)) {
                        flight.future.cancel(true);
                    }
                }
            }
        }
    }

    static UtuNotiException failure(Throwable error) throws InterruptedException {
        if (error instanceof InterruptedException cancelled) throw cancelled;
        if (error instanceof UtuNotiException problem) return problem;
        if (error instanceof java.net.http.HttpTimeoutException) return new UtuNotiException("TIMEOUT");
        if (error instanceof javax.net.ssl.SSLException) return new UtuNotiException("TLS_ERROR");
        return new UtuNotiException("NETWORK_ERROR");
    }
}
