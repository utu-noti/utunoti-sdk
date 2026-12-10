package com.utunoti.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.utunoti.sdk.Models.Event;
import com.utunoti.sdk.Models.Identity;
import com.utunoti.sdk.UtuNotiClient.EventSelection;
import java.io.IOException;
import java.net.ProxySelector;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Locale;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.utunoti.sdk.Scheduling.*;

final class SocketWatch {
    private static final long IDLE = Duration.ofSeconds(45).toNanos();
    private static final int MAX_QUEUE = 1000;
    private static final int MAX_BYTES = 4 * 1024 * 1024;
    private final UtuNotiClient client;
    private final UtuNotiClient.Authorization auth;
    private final UtuNotiClient.Handler handler;
    private final ObjectNode settings;
    private final Identity checkpoint;
    private final HttpClient http;
    private String rebuildAnchor;
    private ArrayDeque<String> rebuildPending;

    SocketWatch(UtuNotiClient client, UtuNotiClient.Authorization auth, UtuNotiClient.Handler handler,
                ObjectNode settings) {
        this.client = client;
        this.auth = auth;
        this.handler = handler;
        this.settings = settings;
        this.checkpoint = settings == null ? auth.id : new Identity(auth.id.environmentId(), auth.id.accountId(),
                auth.id.notificationStreamId() + "\0" + settings.path("consumer_id").textValue());
        http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(client.connectTimeout).proxy(ProxySelector.of(null)).build();
    }

    void run() throws UtuNotiException, InterruptedException {
        try (var ignored = client.store.streamLock(auth.id)) {
            EventSelection selection = settings == null ? null : client.selectEvents(settings);
            for (int attempt = 0; ; attempt++) {
                client.check(auth);
                long start = System.nanoTime();
                Instant retry = null;
                var listener = new Listener();
                WebSocket socket = null;
                try {
                    socket = connect(listener);
                    client.sockets.add(socket);
                    client.check(auth);
                    if (consume(socket, listener, selection)) {
                        attempt = -1;
                        continue;
                    }
                } catch (UtuNotiException problem) {
                    if (problem.status() == 401) throw client.reject(auth, problem);
                    client.check(auth);
                    if (!UtuNotiClient.retryable(problem) && !problem.code().equals("WS_CONNECTION_LIMIT")
                            && !problem.code().equals("LIST_RATE_LIMIT") && problem.status() != 429) throw problem;
                    retry = problem.retryAt();
                } finally {
                    listener.stop();
                    if (socket != null) client.sockets.remove(socket);
                }
                if (System.nanoTime() - start >= IDLE) attempt = 0;
                pause(retry == null ? 500_000_000L + UtuNotiClient.backoff(attempt) : Scheduling.delay(retry));
            }
        } catch (UtuNotiException failure) {
            throw failure;
        } catch (IOException failure) {
            throw new UtuNotiException("STORAGE_ERROR");
        }
    }

    private WebSocket connect(Listener listener) throws UtuNotiException, InterruptedException {
        Budget budget = Budget.start(client.timeout);
        auth.gate.acquire(budget, client.interval, false, false, false);
        String scheme = client.base.getScheme().equals("https") ? "wss" : "ws";
        URI endpoint = URI.create(scheme + "://" + client.base.getRawAuthority() + "/v1/ws");
        Duration remaining = budget.duration();
        var builder = http.newWebSocketBuilder().connectTimeout(remaining.compareTo(client.connectTimeout) < 0
                ? remaining : client.connectTimeout);
        if (!client.key.isEmpty()) builder.header("Authorization", "Bearer " + client.key);
        CompletableFuture<WebSocket> open = builder.buildAsync(endpoint, listener);
        try {
            return open.get(budget.remaining(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeout) {
            throw new UtuNotiException("TIMEOUT");
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof WebSocketHandshakeException handshake) {
                var response = handshake.getResponse();
                int status = response.statusCode();
                if (Rest.isRedirect(status)) throw new UtuNotiException("REDIRECT_BLOCKED", status, null, null);
                var headers = new TreeMap<String, String>();
                response.headers().map().forEach((k, v) -> headers.put(k.toLowerCase(Locale.ROOT), String.join(", ", v)));
                Object raw = response.body();
                byte[] body = raw instanceof byte[] bytes ? bytes : raw instanceof String text
                        ? text.getBytes(StandardCharsets.UTF_8) : new byte[0];
                Instant now = Instant.now();
                UtuNotiException problem = client.rest.problem(new Rest.Response(status, headers, body, now, now));
                if (status == 403 && problem.code().equals("HTTP_ERROR") && problem.retryAt() != null) {
                    throw new UtuNotiException("WS_CONNECTION_LIMIT", status, problem.retryAt(), null);
                }
                throw problem;
            }
            throw failure(failed.getCause());
        } finally {
            if (!open.isDone()) open.cancel(true);
        }
    }

    private boolean consume(WebSocket socket, Listener listener, EventSelection selection)
            throws UtuNotiException, InterruptedException {
        Store.Stream saved = client.store.stream(Budget.start(client.timeout), checkpoint);
        String resume = saved.resume();
        if (resume == null && !saved.rebuilding() && selection != null) resume = selection.resumeCursor();
        send(socket, "resume", resume);
        JsonNode initial = next(listener, Duration.ofSeconds(10));
        String type = Wire.text(initial, "type", false, 0);
        if (type.equals("resume_unavailable")) {
            rebuildAnchor = null;
            rebuildPending = null;
            client.store.stream(Budget.start(client.timeout), checkpoint, null, true, null);
            return resume != null;
        }
        if (!type.equals("ready")) throw Wire.protocol(0);
        String anchor = Wire.text(initial, "cursor", false, 0);
        if (resume != null && !resume.equals(anchor)) throw Wire.protocol(0);
        if (saved.rebuilding()) {
            client.store.stream(Budget.start(client.timeout), checkpoint, null, true, anchor);
            rebuild(listener, anchor);
        }
        client.store.stream(Budget.start(client.timeout), checkpoint, anchor, false, null);
        rebuildAnchor = null;
        rebuildPending = null;
        while (true) {
            JsonNode frame = next(listener, null);
            if (!Wire.text(frame, "type", false, 0).equals("event")) throw Wire.protocol(0);
            String cursor = Wire.text(frame, "cursor", false, 0);
            Event event = Wire.event(frame.path("event"));
            boolean duplicate = client.store.seen(Budget.start(client.timeout), checkpoint, event.eventId());
            client.check(auth);
            if (!duplicate && selected(event, frame, selection)) {
                try {
                    handler.handle(event);
                } catch (InterruptedException cancelled) {
                    throw cancelled;
                } catch (Exception failed) {
                    throw new UtuNotiException("HANDLER_ERROR");
                }
            }
            client.check(auth);
            listener.checkCredential();
            client.store.complete(Budget.start(client.timeout), checkpoint, event, cursor, duplicate);
            client.check(auth);
            send(socket, "ack", cursor);
        }
    }

    private void rebuild(Listener listener, String anchor) throws UtuNotiException, InterruptedException {
        if (!anchor.equals(rebuildAnchor)) {
            rebuildAnchor = anchor;
            rebuildPending = null;
            pause(ThreadLocalRandom.current().nextLong(5_000_000_001L), listener);
        }
        while (rebuildPending == null) {
            listener.check();
            try {
                var list = client.subscriptions(Budget.start(client.timeout), auth);
                rebuildPending = new ArrayDeque<>();
                for (var subscription : list) rebuildPending.add(subscription.channelId());
            } catch (UtuNotiException problem) {
                waitForRebuild(listener, problem);
            }
        }
        while (!rebuildPending.isEmpty()) {
            listener.check();
            try {
                client.videos(Budget.start(client.timeout), rebuildPending.getFirst(), true);
            } catch (UtuNotiException problem) {
                if (!problem.code().equals("CHANNEL_NOT_FOUND")) {
                    waitForRebuild(listener, problem);
                    continue;
                }
            }
            rebuildPending.removeFirst();
        }
        listener.check();
    }

    private void waitForRebuild(Listener listener, UtuNotiException problem)
            throws UtuNotiException, InterruptedException {
        if (!problem.code().equals("LIST_RATE_LIMIT") && !problem.code().equals("LIST_REFRESH_PENDING")) throw problem;
        long delay = problem.retryAt() == null ? 1_000_000_000L : Math.max(50_000_000L, Scheduling.delay(problem.retryAt()));
        pause(delay, listener);
    }

    private static boolean selected(Event event, JsonNode frame, EventSelection selection) throws UtuNotiException {
        if (event.type().equals("channel.list_changed")) return false;
        if (selection == null) return true;
        long sequence = Wire.sequence(frame, "sequence", 0);
        Long boundary = selection.enabledAfter().get(event.type());
        return boundary != null && sequence > boundary;
    }

    private JsonNode next(Listener listener, Duration timeout) throws UtuNotiException, InterruptedException {
        Budget budget = timeout == null ? null : Budget.start(timeout);
        while (true) {
            client.check(auth);
            long wait = budget == null ? 100_000_000 : Math.min(100_000_000, budget.remaining());
            Frame frame = listener.queue.poll(wait, TimeUnit.NANOSECONDS);
            listener.checkCredential();
            if (frame != null) {
                listener.popped(frame.payload.length);
                return Wire.parse(frame.payload, 0, client.key);
            }
            listener.check();
        }
    }

    private void send(WebSocket socket, String type, String cursor) throws UtuNotiException, InterruptedException {
        var message = Wire.JSON.createObjectNode().put("type", type).put("cursor", cursor);
        var sent = socket.sendText(message.toString(), true);
        try {
            sent.get(5, TimeUnit.SECONDS);
        } catch (TimeoutException timeout) {
            throw new UtuNotiException("TIMEOUT");
        } catch (ExecutionException failure) {
            throw Scheduling.failure(failure.getCause());
        } finally {
            if (!sent.isDone()) sent.cancel(true);
        }
    }

    private void pause(long wait) throws UtuNotiException, InterruptedException {
        pause(wait, null);
    }

    private void pause(long wait, Listener listener) throws UtuNotiException, InterruptedException {
        long deadline = System.nanoTime() + wait;
        while (deadline - System.nanoTime() > 0) {
            client.check(auth);
            if (listener != null) listener.check();
            TimeUnit.NANOSECONDS.sleep(Math.max(0, Math.min(100_000_000, deadline - System.nanoTime())));
        }
    }

    private record Frame(byte[] payload) {}

    private static final class Listener implements WebSocket.Listener {
        private final ArrayBlockingQueue<Frame> queue = new ArrayBlockingQueue<>(MAX_QUEUE);
        private final StringBuilder text = new StringBuilder();
        private volatile long activity = System.nanoTime();
        private volatile UtuNotiException problem;
        private volatile WebSocket socket;
        private boolean stopped;
        private int bytes;

        @Override public synchronized void onOpen(WebSocket socket) {
            if (stopped) {
                socket.abort();
                return;
            }
            this.socket = socket;
            activity = System.nanoTime();
            socket.request(1);
        }

        @Override public synchronized CompletionStage<?> onText(WebSocket socket, CharSequence part, boolean last) {
            activity = System.nanoTime();
            text.append(part);
            if (text.length() > MAX_BYTES) {
                error(socket, new UtuNotiException("NETWORK_ERROR"));
            } else if (last) {
                byte[] raw = text.toString().getBytes(StandardCharsets.UTF_8);
                text.setLength(0);
                if (raw.length > MAX_BYTES - bytes || !queue.offer(new Frame(raw))) {
                    error(socket, new UtuNotiException("NETWORK_ERROR"));
                } else {
                    bytes += raw.length;
                }
            }
            if (problem == null) socket.request(1);
            return null;
        }

        @Override public CompletionStage<?> onBinary(WebSocket socket, ByteBuffer data, boolean last) {
            error(socket, Wire.protocol(0));
            return null;
        }

        @Override public CompletionStage<?> onPing(WebSocket socket, ByteBuffer data) {
            activity = System.nanoTime();
            socket.request(1);
            return null;
        }

        @Override public CompletionStage<?> onPong(WebSocket socket, ByteBuffer data) {
            activity = System.nanoTime();
            socket.request(1);
            return null;
        }

        @Override public CompletionStage<?> onClose(WebSocket socket, int status, String reason) {
            if (status == 1008 && Objects.equals(reason, "API key is no longer authorized")) {
                problem = new UtuNotiException("INVALID_API_KEY", 401, null, null);
            } else if (status == 1002 || status == 1003 || status == 1007 || status == 1008) {
                problem = Wire.protocol(0);
            } else {
                problem = new UtuNotiException("NETWORK_ERROR");
            }
            return null;
        }

        @Override public void onError(WebSocket socket, Throwable error) {
            if (problem == null) problem = new UtuNotiException("NETWORK_ERROR");
        }

        private void error(WebSocket socket, UtuNotiException problem) {
            this.problem = problem;
            socket.abort();
        }

        synchronized void popped(int size) {
            bytes -= size;
        }

        void checkCredential() throws UtuNotiException {
            UtuNotiException current = problem;
            if (current != null && current.status() == 401) throw current;
        }

        void check() throws UtuNotiException {
            if (problem != null) throw problem;
            if (System.nanoTime() - activity >= IDLE) throw new UtuNotiException("TIMEOUT");
        }

        synchronized void stop() {
            stopped = true;
            if (socket != null) socket.abort();
        }
    }
}
