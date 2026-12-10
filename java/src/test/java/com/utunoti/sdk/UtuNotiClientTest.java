package com.utunoti.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.utunoti.sdk.Models.Event;
import com.utunoti.sdk.Models.Identity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class UtuNotiClientTest {
    private static final String CHANNEL = "UC0000000000000000000001";
    private static final String OTHER = "UC0000000000000000000002";
    @TempDir Path directory;

    interface Route {
        void serve(HttpExchange exchange) throws IOException;
    }

    private static final class Server implements AutoCloseable {
        final HttpServer server;
        final String address;
        final java.util.concurrent.ExecutorService workers = Executors.newCachedThreadPool();

        Server(Route route) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            address = "http://127.0.0.1:" + server.getAddress().getPort();
            server.setExecutor(workers);
            server.createContext("/", exchange -> {
                try {
                    if (exchange.getRequestURI().getPath().equals("/v1/me")) {
                        respond(exchange, 200, Map.of("environment_id", address,
                                "account_id", "account", "notification_stream_id", "stream"));
                    } else {
                        route.serve(exchange);
                    }
                } finally {
                    exchange.close();
                }
            });
            server.start();
        }

        @Override public void close() {
            server.stop(0);
            workers.shutdownNow();
        }
    }

    private UtuNotiClient client(Server server, String key, double rate) throws Exception {
        return new UtuNotiClient(new UtuNotiClient.Options(key, server.address, null, directory, rate,
                Duration.ofSeconds(6), Duration.ofSeconds(2), 0));
    }

    private static void respond(HttpExchange exchange, int status, Object value) throws IOException {
        byte[] bytes = Wire.JSON.writeValueAsBytes(value);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    @Test void sharesSteadyPacingAcrossVerifiedCredentials() throws Exception {
        var arrival = new java.util.concurrent.CopyOnWriteArrayList<Long>();
        try (var server = new Server(exchange -> {
            arrival.add(System.nanoTime());
            String now = Instant.now().toString();
            respond(exchange, 200, Map.of("phase", "beta", "window_start", now, "reset_at", now,
                    "observed_at", now, "limit", 60, "used", 1, "remaining", 59));
        }); var first = client(server, "fixture-key-first", 4); var second = client(server, "fixture-key-second", 4)) {
            first.me();
            second.me();
            var callers = Executors.newFixedThreadPool(6);
            try {
                var jobs = new ArrayList<Callable<Models.AccountQuota>>();
                for (int i = 0; i < 6; i++) jobs.add(i % 2 == 0 ? first::getAccountQuota : second::getAccountQuota);
                for (var result : callers.invokeAll(jobs)) assertEquals(59, result.get().remaining());
            } finally {
                callers.shutdownNow();
            }
            assertEquals(6, arrival.size());
            for (int i = 1; i < arrival.size(); i++) {
                assertTrue(arrival.get(i) - arrival.get(i - 1) >= TimeUnit.MILLISECONDS.toNanos(210));
            }
        }
    }

    @Test void revalidatesPrivateSubscriptionsAndSharesMinuteRetry() throws Exception {
        var validators = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var mode = new java.util.concurrent.atomic.AtomicInteger(5);
        var retry = new java.util.concurrent.atomic.AtomicReference<Instant>();
        try (var server = new Server(exchange -> {
            assertEquals("/v1/subscriptions", exchange.getRequestURI().getPath());
            String validator = exchange.getRequestHeaders().getFirst("If-None-Match");
            validators.add(validator == null ? "" : validator);
            int state = mode.get();
            if (state == 5) {
                mode.set(1);
                exchange.sendResponseHeaders(304, -1);
                return;
            }
            if (state == 3) {
                retry.set(Instant.now().plusSeconds(12));
                exchange.getResponseHeaders().set("Retry-After", "60");
                respond(exchange, 403, Map.of("code", "LIST_RATE_LIMIT", "rate_limit_scope", "account_minute",
                        "retry_at", retry.get().toString()));
                return;
            }
            String etag = state == 2 ? "W/\"new\"" : "W/\"original\"";
            if (state != 4) exchange.getResponseHeaders().set("ETag", etag);
            if (state != 4 && etag.equals(validator)) {
                exchange.sendResponseHeaders(304, -1);
                return;
            }
            respond(exchange, 200, Map.of("items", List.of(Map.of("channel_id", CHANNEL,
                    "title", state == 2 ? "renamed" : "original", "subscribed_at", "2026-01-01T00:00:00Z"))));
        }); var first = client(server, "fixture-key-first", 100); var second = client(server, "fixture-key-second", 100)) {
            assertEquals("original", first.listSubscriptions().get(0).title());
            assertEquals("original", first.listSubscriptions().get(0).title());
            mode.set(2);
            assertEquals("renamed", first.listSubscriptions().get(0).title());
            assertEquals("renamed", second.listSubscriptions().get(0).title());
            mode.set(4);
            assertEquals("original", first.listSubscriptions().get(0).title());
            assertEquals("original", first.listSubscriptions().get(0).title());
            mode.set(3);
            var limited = assertThrows(UtuNotiException.class, first::listSubscriptions);
            assertEquals(403, limited.status());
            assertEquals("account_minute", limited.rateLimitScope());
            assertEquals(retry.get(), limited.retryAt());
            assertEquals(limited.retryAt(), assertThrows(UtuNotiException.class, second::getAccountQuota).retryAt());
            assertEquals(List.of("", "", "W/\"original\"", "W/\"original\"", "", "W/\"new\"", "", ""), validators);
        }
    }

    @Test void keepsConditionalBodyUntilHardExpiration() throws Exception {
        var validators = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var expiry = new java.util.concurrent.atomic.AtomicReference<Instant>();
        try (var server = new Server(exchange -> {
            String validator = exchange.getRequestHeaders().getFirst("If-None-Match");
            validators.add(validator == null ? "" : validator);
            exchange.getResponseHeaders().set("ETag", "W/\"fixture\"");
            if (validator != null) {
                exchange.getResponseHeaders().set("Cache-Control", "max-age=60");
                exchange.sendResponseHeaders(304, -1);
            } else {
                Instant hard = Instant.now().plusMillis(1600);
                expiry.set(hard);
                exchange.getResponseHeaders().set("UtuNoti-Data-Expires-At", hard.toString());
                exchange.getResponseHeaders().set("Cache-Control", "no-cache");
                respond(exchange, 200, Map.of("channel_id", CHANNEL, "items", List.of()));
            }
        }); var first = client(server, "fixture-key-first", 100); var second = client(server, "fixture-key-second", 100)) {
            assertTrue(first.getVideos(CHANNEL).items().isEmpty());
            assertTrue(second.getVideos(CHANNEL).items().isEmpty());
            assertTrue(second.getVideos(CHANNEL).items().isEmpty());
            assertEquals(List.of("", "W/\"fixture\""), validators);
            Thread.sleep(Math.max(1, Duration.between(Instant.now(), expiry.get()).toMillis() + 15));
            assertTrue(second.getVideos(CHANNEL).items().isEmpty());
            assertEquals(List.of("", "W/\"fixture\"", ""), validators);
        }
    }

    @Test void readsCatalogPagesAndChangesWithTypedPendingAndExpiry() throws Exception {
        String missingCursor = "a".repeat(12 * 1024);
        try (var server = new Server(exchange -> {
            String path = exchange.getRequestURI().getPath();
            String query = exchange.getRequestURI().getQuery();
            if (path.endsWith("/videos/page")) {
                assertNull(exchange.getRequestHeaders().getFirst("If-None-Match"));
                if ("cursor=pending".equals(query)) {
                    exchange.getResponseHeaders().set("Retry-After", "12");
                    respond(exchange, 202, Map.of("code", "LIST_REFRESH_PENDING"));
                } else if ("cursor=stale".equals(query)) {
                    respond(exchange, 409, Map.of("code", "LIST_REVISION_CHANGED"));
                } else {
                    assertTrue(query == null || "cursor=page+/=".equals(query) || ("cursor=" + missingCursor).equals(query));
                    var page = Wire.JSON.createObjectNode().put("channel_id", CHANNEL)
                            .put("history_status", "ready").put("change_cursor", "changes-start");
                    page.putArray("items");
                    if (query == null) page.put("next_cursor", "page+/=");
                    else page.putNull("next_cursor");
                    respond(exchange, 200, page);
                }
            } else if (path.endsWith("/video-changes")) {
                if ("cursor=expired".equals(query)) {
                    respond(exchange, 410, Map.of("code", "CATALOG_CURSOR_EXPIRED"));
                } else {
                    assertEquals("cursor=changes-start", query);
                    var body = Wire.JSON.createObjectNode().put("channel_id", CHANNEL)
                            .put("next_cursor", "changes-next").put("has_more", false).put("refresh_required", true);
                    body.putArray("items").addObject().put("sequence", "9007199254740993")
                            .put("video_id", "00000000001").put("operation", "remove").put("reason", "unavailable")
                            .putNull("item");
                    respond(exchange, 200, body);
                }
            } else {
                respond(exchange, 404, Map.of("code", "CHANNEL_NOT_FOUND"));
            }
        }); var client = client(server, "fixture-catalog-key", 100)) {
            var first = client.getVideoPage(CHANNEL);
            assertEquals("page+/=", first.nextCursor());
            assertNull(client.getVideoPage(CHANNEL, first.nextCursor()).nextCursor());
            var empty = client.getVideoPage(CHANNEL, missingCursor);
            assertTrue(empty.items().isEmpty());
            assertNull(empty.nextCursor());
            assertEquals(first.changeCursor(), empty.changeCursor());
            var changes = client.getVideoChanges(CHANNEL, first.changeCursor());
            assertTrue(changes.refreshRequired());
            assertEquals(Models.VideoChangeOperation.REMOVE, changes.items().get(0).operation());
            assertEquals("9007199254740993", changes.items().get(0).sequence());
            assertTrue(assertThrows(UtuNotiException.RefreshPending.class,
                    () -> client.getVideoPage(CHANNEL, "pending")).retryAt().isAfter(Instant.now().plusSeconds(10)));
            var stale = assertThrows(UtuNotiException.class, () -> client.getVideoPage(CHANNEL, "stale"));
            assertEquals(409, stale.status());
            assertEquals("LIST_REVISION_CHANGED", stale.code());
            var expired = assertThrows(UtuNotiException.class, () -> client.getVideoChanges(CHANNEL, "expired"));
            assertEquals(410, expired.status());
            assertEquals("CATALOG_CURSOR_EXPIRED", expired.code());
        }
    }

    @Test void exposesPendingAndSharedListRetryInsideCallerBudget() throws Exception {
        var calls = new AtomicInteger();
        Instant retry = Instant.now().plusSeconds(30);
        try (var server = new Server(exchange -> {
            calls.incrementAndGet();
            if (exchange.getRequestURI().getPath().contains(CHANNEL)) {
                exchange.getResponseHeaders().set("Retry-After", "1");
                respond(exchange, 202, Map.of("code", "LIST_REFRESH_PENDING", "retry_at", retry.toString()));
            } else {
                respond(exchange, 403, Map.of("code", "LIST_RATE_LIMIT", "retry_at", retry.toString()));
            }
        }); var first = client(server, "fixture-key-first", 100); var second = client(server, "fixture-key-second", 100)) {
            first.me();
            second.me();
            var pending = assertThrows(UtuNotiException.RefreshPending.class,
                    () -> first.getVideos(CHANNEL, Duration.ofSeconds(1)));
            assertEquals(retry, pending.retryAt());
            var quota = assertThrows(UtuNotiException.class, () -> first.getVideos(OTHER));
            assertEquals("LIST_RATE_LIMIT", quota.code());
            var shared = assertThrows(UtuNotiException.class, () -> second.getVideos(OTHER, Duration.ofMillis(250)));
            assertEquals(retry, shared.retryAt());
            assertEquals(2, calls.get());
        }
    }

    @Test void refusesRedirectsAndDoesNotReplayMutation() throws Exception {
        var mutations = new AtomicInteger();
        var redirects = new AtomicInteger();
        try (var target = new Server(exchange -> {
            redirects.incrementAndGet();
            exchange.sendResponseHeaders(204, -1);
        }); var server = new Server(exchange -> {
            if (exchange.getRequestURI().getPath().equals("/v1/subscriptions")) {
                mutations.incrementAndGet();
                exchange.getResponseHeaders().set("Retry-After", "0");
                respond(exchange, 503, Map.of("code", "SERVICE_UNAVAILABLE"));
            } else {
                exchange.getResponseHeaders().set("Location", target.address + "/target");
                exchange.sendResponseHeaders(307, -1);
            }
        }); var client = client(server, "fixture-key", 100)) {
            assertEquals("REDIRECT_BLOCKED", assertThrows(UtuNotiException.class, client::getAccountQuota).code());
            assertEquals("REDIRECT_BLOCKED", assertThrows(UtuNotiException.class, () -> client.watch(event -> {})).code());
            assertEquals(503, assertThrows(UtuNotiException.class, () -> client.follow(CHANNEL)).status());
            assertEquals(1, mutations.get());
            assertEquals(0, redirects.get());
        }
    }

    @Test void savesCursorDedupAndInvalidationUnderOneStreamLock() throws Exception {
        var store = new Store(directory, 4);
        var id = new Identity("environment", "account", "stream");
        var budget = Scheduling.Budget.start(Duration.ofSeconds(2));
        JsonNode body = Wire.JSON.createObjectNode().put("channel_id", CHANNEL).set("items", Wire.JSON.createArrayNode());
        Instant now = Instant.now();
        assertTrue(store.saveVideo(budget, id, CHANNEL, store.snapshot(budget, id, CHANNEL),
                body, "\"fixture\"", now.plusSeconds(30), now.plusSeconds(60), false));
        try (var lock = store.streamLock(id)) {
            assertEquals("STREAM_BUSY", assertThrows(UtuNotiException.class, () -> store.streamLock(id)).code());
            store.stream(budget, id, "ready", false, null);
            var hint = new Event("event", "channel.list_changed", CHANNEL, now, null, null, "v2");
            store.complete(budget, id, hint, "cursor", false);
        }
        var reopened = new Store(directory, 4);
        assertEquals("cursor", reopened.stream(budget, id).cursor());
        assertTrue(reopened.seen(budget, id, "event"));
        var cached = reopened.snapshot(budget, id, CHANNEL);
        assertFalse(cached.fresh(Instant.now()));
        assertEquals("\"fixture\"", cached.etag());
        assertTrue(cached.hard().isAfter(Instant.now()));
    }
}
