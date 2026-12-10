package com.utunoti.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;
import java.util.function.Consumer;

import static com.utunoti.sdk.Models.*;
import static com.utunoti.sdk.Scheduling.*;

/** A thread-safe client for one utu-noti API origin and credential. */
public final class UtuNotiClient implements AutoCloseable {
    public record Options(String apiKey, String baseUrl, String registrationUrl, Path cacheDir,
                          double requestsPerSecond, Duration timeout, Duration connectTimeout, int cacheEntries) {
        public Options() {
            this(null, null, null, null, 0, null, null, 0);
        }
    }

    @FunctionalInterface
    public interface Handler {
        void handle(Event event) throws Exception;
    }

    static final class Authorization {
        final Identity id;
        final Gate gate;
        volatile UtuNotiException revoked;
        final ReentrantLock subscriptionLock = new ReentrantLock();
        SubscriptionSnapshot subscriptions;

        Authorization(Identity id, Gate gate) {
            this.id = id;
            this.gate = gate;
        }
    }

    private record SubscriptionSnapshot(String etag, List<Subscription> items) {}

    record VideoKey(Authorization auth, String channel) {}
    record EventSelection(String resumeCursor, Map<String, Long> enabledAfter) {}

    private static final Pattern PRIVATE_ETAG = Pattern.compile("(?:W/)?\"[!#-~]*\"");
    private static final int MAX_CATALOG_CURSOR_LENGTH = 12 * 1024;
    private static final String DEFAULT_CONSUMER = "default";

    final URI base;
    final String key;
    final long interval;
    final Duration timeout;
    final Duration connectTimeout;
    final Store store;
    final Rest rest;
    final Set<WebSocket> sockets = ConcurrentHashMap.newKeySet();
    private final URI registration;
    private final ExecutorService workers = Executors.newCachedThreadPool(task -> {
        Thread thread = new Thread(task, "utunoti-worker");
        thread.setDaemon(true);
        return thread;
    });
    private final Flights<Boolean, Authorization> verifications = new Flights<>();
    private final Flights<VideoKey, VideoList> videos = new Flights<>();
    private final Gate bootstrap;
    private volatile Gate gate;
    private volatile Authorization auth;
    private volatile boolean closed;

    public UtuNotiClient() throws UtuNotiException {
        this(new Options());
    }

    public UtuNotiClient(Options options) throws UtuNotiException {
        Objects.requireNonNull(options);
        key = config(options.apiKey(), "UTUNOTI_API_KEY");
        base = Wire.endpoint(config(options.baseUrl(), "UTUNOTI_BASE_URL"), true);
        URI signup = Wire.endpoint(config(options.registrationUrl(), "UTUNOTI_REGISTRATION_URL"), false);
        registration = signup != null ? signup : base == null ? null : base.resolve("/login");
        if (!key.matches("[!-~]*") || Wire.hasKey(Objects.toString(base, ""), key)
                || Wire.hasKey(Objects.toString(registration, ""), key)) throw new UtuNotiException("INVALID_CONFIG");

        double rate = options.requestsPerSecond();
        if (rate == 0) {
            String value = System.getenv().getOrDefault("UTUNOTI_REQUESTS_PER_SECOND", "4");
            try {
                rate = Double.parseDouble(value);
            } catch (NumberFormatException invalid) {
                throw new UtuNotiException("INVALID_CONFIG");
            }
        }
        if (!Double.isFinite(rate) || rate <= 0 || 1_000_000_000d / rate >= Long.MAX_VALUE / 4d
                || options.cacheEntries() < 0) throw new UtuNotiException("INVALID_CONFIG");
        interval = (long) Math.ceil(1_000_000_000d / rate);
        timeout = duration(options.timeout() == null ? Duration.ofSeconds(30) : options.timeout());
        connectTimeout = duration(options.connectTimeout() == null ? Duration.ofSeconds(5) : options.connectTimeout());
        Path directory = options.cacheDir();
        if (directory == null) {
            String value = config(null, "UTUNOTI_CACHE_DIR");
            try {
                directory = value.isEmpty() ? defaultDirectory() : Path.of(value);
            } catch (java.nio.file.InvalidPathException invalid) {
                throw new UtuNotiException("INVALID_CONFIG");
            }
        }
        store = new Store(directory, options.cacheEntries() == 0 ? 256 : options.cacheEntries());
        bootstrap = BOOTSTRAP.computeIfAbsent(Store.digest(Objects.toString(base, ""), key), unused -> new Gate());
        gate = bootstrap;
        rest = new Rest(base, key, registration, interval, connectTimeout, workers);
    }

    private static Duration duration(Duration duration) throws UtuNotiException {
        if (duration.isZero() || duration.isNegative() || duration.compareTo(Duration.ofDays(365)) > 0) {
            throw new UtuNotiException("INVALID_CONFIG");
        }
        return duration;
    }

    private static String config(String value, String variable) {
        return value == null || value.isEmpty() ? System.getenv().getOrDefault(variable, "") : value;
    }

    private static Path defaultDirectory() {
        Path home = Path.of(System.getProperty("user.home"));
        String os = System.getProperty("os.name").toLowerCase(Locale.ROOT);
        if (os.contains("mac")) return home.resolve("Library/Caches/utunoti/java");
        if (os.contains("win")) {
            String appData = System.getenv().getOrDefault("LOCALAPPDATA", home.resolve("AppData/Local").toString());
            return Path.of(appData, "utunoti", "java");
        }
        String cache = System.getenv().getOrDefault("XDG_CACHE_HOME", home.resolve(".cache").toString());
        return Path.of(cache, "utunoti", "java");
    }

    void check(Authorization auth) throws UtuNotiException, InterruptedException {
        if (Thread.interrupted()) throw new InterruptedException();
        if (auth != null && auth.revoked != null) throw auth.revoked;
        if (closed) throw new UtuNotiException("CLIENT_CLOSED");
    }

    private Authorization verified(Budget budget) throws UtuNotiException, InterruptedException {
        budget.remaining();
        check(null);
        Authorization current = auth;
        if (current != null) return current;
        try {
            return verifications.join(true, workers, budget, timeout, (operation, unused) -> verify(operation));
        } catch (RejectedExecutionException closed) {
            throw new UtuNotiException("CLIENT_CLOSED");
        }
    }

    private Authorization verify(Budget budget) throws UtuNotiException, InterruptedException {
        Authorization existing = auth;
        if (existing != null) return existing;
        Rest.Response response;
        try {
            response = rest.send(budget, gate, false, false, "GET", "/v1/me", null, null, null);
        } catch (UtuNotiException failure) {
            if (key.isEmpty()) throw new UtuNotiException("API_KEY_REQUIRED", 401, null, registration);
            throw failure;
        }
        if (key.isEmpty() && response.status() != 401) throw new UtuNotiException("API_KEY_REQUIRED", 401, null, registration);
        if (response.status() != 200) throw rest.problem(response);
        var body = body(response);
        Identity id = new Identity(Wire.text(body, "environment_id", false, 200), Wire.text(body, "account_id", false, 200),
                Wire.text(body, "notification_stream_id", false, 200));
        store.verify(budget, id);
        Gate shared = ACCOUNTS.computeIfAbsent(new AccountKey(id.environmentId(), id.accountId()), unused -> new Gate());
        bootstrap.bindTo(shared);
        Authorization verified = new Authorization(id, shared);
        synchronized (this) {
            budget.remaining();
            check(null);
            gate = shared;
            auth = verified;
        }
        return verified;
    }

    UtuNotiException reject(Authorization auth, UtuNotiException problem) {
        if (problem.status() == 401) {
            synchronized (this) {
                if (this.auth == auth) {
                    auth.revoked = problem;
                    this.auth = null;
                }
            }
            for (WebSocket ws : sockets) ws.abort();
        }
        return problem;
    }

    private ObjectNode body(Rest.Response response) throws UtuNotiException {
        return Wire.parse(response.body(), response.status(), key);
    }

    private Rest.Response call(Budget budget, String method, String path, JsonNode payload, int... expected)
            throws UtuNotiException, InterruptedException {
        Authorization verified = verified(budget);
        Rest.Response response = rest.send(budget, verified.gate, false, false, method, path, payload, null, null);
        check(verified);
        for (int status : expected) {
            if (response.status() == status) return response;
        }
        throw reject(verified, rest.problem(response));
    }

    public Identity me() throws UtuNotiException, InterruptedException {
        Authorization verified = verified(Budget.start(timeout));
        check(verified);
        return verified.id;
    }

    public AccountQuota getAccountQuota() throws UtuNotiException, InterruptedException {
        var data = body(call(Budget.start(timeout), "GET", "/v1/usage", null, 200));
        return new AccountQuota(Wire.text(data, "phase", false, 200), Wire.time(data, "window_start", 200),
                Wire.time(data, "reset_at", 200), Wire.time(data, "observed_at", 200), Wire.count(data, "limit", 200),
                Wire.count(data, "used", 200), Wire.count(data, "remaining", 200));
    }

    public Channel resolveChannel(String input) throws UtuNotiException, InterruptedException {
        if (input == null || input.isBlank() || Wire.hasKey(input, key)) throw new UtuNotiException("INVALID_ARGUMENT");
        return Wire.channel(body(call(Budget.start(timeout), "POST", "/v1/channels/resolve",
                Wire.JSON.createObjectNode().put("input", input.strip()), 200)), 200);
    }

    public List<Subscription> listSubscriptions() throws UtuNotiException, InterruptedException {
        Budget budget = Budget.start(timeout);
        return subscriptions(budget, verified(budget));
    }

    List<Subscription> subscriptions(Budget budget, Authorization auth)
            throws UtuNotiException, InterruptedException {
        if (!auth.subscriptionLock.tryLock(budget.remaining(), TimeUnit.NANOSECONDS)) {
            throw new UtuNotiException("TIMEOUT");
        }
        try {
            check(auth);
            SubscriptionSnapshot snapshot = auth.subscriptions;
            String etag = snapshot == null ? null : snapshot.etag;
            Rest.Response response = subscriptionRequest(budget, auth, etag);
            if (response.status() == 304) {
                String returned = response.header("etag");
                if (snapshot != null && (returned == null || weakTag(returned).equals(weakTag(etag)))) {
                    return snapshot.items;
                }
                response = subscriptionRequest(budget, auth, null);
            }
            if (response.status() == 304) throw Wire.protocol(304);
            if (response.status() != 200) throw reject(auth, rest.problem(response));
            var list = new ArrayList<Subscription>();
            for (JsonNode item : Wire.items(body(response), 200)) list.add(Wire.subscription(item, 200));
            List<Subscription> items = List.copyOf(list);
            etag = response.header("etag");
            auth.subscriptions = etag != null && PRIVATE_ETAG.matcher(etag).matches() && !Wire.hasKey(etag, key)
                    ? new SubscriptionSnapshot(etag, items) : null;
            return items;
        } finally {
            auth.subscriptionLock.unlock();
        }
    }

    private Rest.Response subscriptionRequest(Budget budget, Authorization auth, String etag)
            throws UtuNotiException, InterruptedException {
        Rest.Response response = rest.send(budget, auth.gate, false, false,
                "GET", "/v1/subscriptions", null, null, etag);
        check(auth);
        return response;
    }

    private static String weakTag(String etag) {
        return etag.startsWith("W/") ? etag.substring(2) : etag;
    }

    public Subscription follow(String channel) throws UtuNotiException, InterruptedException {
        validate(channel);
        var response = call(Budget.start(timeout), "POST", "/v1/subscriptions",
                Wire.JSON.createObjectNode().put("channel_id", channel), 200, 201);
        Subscription followed = Wire.subscription(body(response), response.status());
        if (!channel.equals(followed.channelId())) throw Wire.protocol(response.status());
        return followed;
    }

    public void unfollow(String channel) throws UtuNotiException, InterruptedException {
        validate(channel);
        call(Budget.start(timeout), "DELETE", "/v1/subscriptions/" + channel, null, 204);
    }

    public VideoList getVideos(String channel) throws UtuNotiException, InterruptedException {
        return getVideos(channel, timeout);
    }

    public VideoList getVideos(String channel, Duration wait) throws UtuNotiException, InterruptedException {
        validate(channel);
        return videos(Budget.start(duration(wait)), channel, false);
    }

    /** Read up to 50 available videos directly from the service. */
    public VideoPage getVideoPage(String channel) throws UtuNotiException, InterruptedException {
        return getVideoPage(channel, null);
    }

    /** Continue a listing from a cursor returned by the service. */
    public VideoPage getVideoPage(String channel, String cursor) throws UtuNotiException, InterruptedException {
        validate(channel);
        String path = "/v1/channels/" + channel + "/videos/page" + (cursor == null ? "" : catalogQuery(cursor));
        var response = call(Budget.start(timeout), "GET", path, null, 200, 202);
        if (response.status() == 202) {
            var pending = rest.problem(response);
            if (!pending.code().equals("LIST_REFRESH_PENDING")) throw Wire.protocol(202);
            throw new UtuNotiException.RefreshPending(pending.retryAt() == null
                    ? Instant.now().plusNanos(backoff(0)) : pending.retryAt());
        }
        return Wire.videoPage(body(response), channel, response.status());
    }

    /** Read catalog changes after a cursor returned by the service. */
    public VideoChanges getVideoChanges(String channel, String cursor) throws UtuNotiException, InterruptedException {
        validate(channel);
        var response = call(Budget.start(timeout), "GET",
                "/v1/channels/" + channel + "/video-changes" + catalogQuery(cursor), null, 200);
        return Wire.videoChanges(body(response), channel, response.status());
    }

    private String catalogQuery(String cursor) throws UtuNotiException {
        if (cursor == null || cursor.isEmpty() || cursor.length() > MAX_CATALOG_CURSOR_LENGTH || Wire.hasKey(cursor, key)) {
            throw new UtuNotiException("INVALID_ARGUMENT");
        }
        return "?cursor=" + URLEncoder.encode(cursor, StandardCharsets.UTF_8);
    }

    private void validate(String channel) throws UtuNotiException {
        if (!Wire.channelId(channel) || Wire.hasKey(channel, key)) throw new UtuNotiException("INVALID_ARGUMENT");
    }

    VideoList videos(Budget budget, String channel, boolean background) throws UtuNotiException, InterruptedException {
        Authorization verified = verified(budget);
        check(verified);
        try {
            var result = videos.join(new VideoKey(verified, channel), workers, budget, timeout,
                    (operation, hint) -> refresh(operation, verified, channel, background, hint));
            check(verified);
            return result;
        } catch (RejectedExecutionException closed) {
            throw new UtuNotiException("CLIENT_CLOSED");
        }
    }

    private VideoList refresh(Budget budget, Authorization auth, String channel, boolean background, Consumer<Hint> announce)
            throws UtuNotiException, InterruptedException {
        Store.Snapshot snapshot = store.snapshot(budget, auth.id, channel);
        if (!background && snapshot.fresh(Instant.now())) {
            store.touch(budget, auth.id, channel, snapshot.version());
            return Wire.videos(snapshot.body(), channel, 0);
        }
        boolean unconditional = false;
        UtuNotiException waiting = null;
        for (int attempt = 0; attempt < 3; attempt++) {
            check(auth);
            var hint = auth.gate.listHint();
            if (hint != null) announce.accept(hint);
            try {
                String validator = unconditional ? null : snapshot.etag();
                var response = rest.send(budget, auth.gate, true, background, "GET",
                        "/v1/channels/" + channel + "/videos", null, snapshot.hard(), validator);
                check(auth);
                switch (response.status()) {
                    case 200 -> {
                        announce.accept(null);
                        ObjectNode incoming = body(response);
                        VideoList result = Wire.videos(incoming, channel, 200);
                        Instant hard = Wire.timestamp(response.header("utunoti-data-expires-at"));
                        String etag = response.header("etag");
                        if (etag != null && (!etag.matches("(?:W/)?\"[!#-~]*\"") || Wire.hasKey(etag, key))) etag = null;
                        save(budget, auth, channel, snapshot, incoming, etag, hard, response, false);
                        if (hard != null && !hard.isAfter(Instant.now())) throw Wire.protocol(200);
                        return result;
                    }
                    case 304 -> {
                        announce.accept(null);
                        if (validator == null || !snapshot.hard().isAfter(response.sent())) throw Wire.protocol(304);
                        String etag = response.header("etag");
                        if (etag != null && !etag.replaceFirst("^W/", "").equals(validator.replaceFirst("^W/", ""))) {
                            throw Wire.protocol(304);
                        }
                        String header = response.header("utunoti-data-expires-at");
                        Instant hard = header == null ? snapshot.hard() : Wire.timestamp(header);
                        if (hard != null && hard.isAfter(Instant.now()) && snapshot.hard().isAfter(Instant.now())
                                && save(budget, auth, channel, snapshot, snapshot.body(), validator, hard, response, true)) {
                            return Wire.videos(snapshot.body(), channel, 304);
                        }
                        snapshot = store.snapshot(budget, auth.id, channel);
                        if (snapshot.fresh(Instant.now())) return Wire.videos(snapshot.body(), channel, 0);
                        if (attempt == 2) throw Wire.protocol(304);
                        unconditional = true;
                        continue;
                    }
                    case 202 -> {
                        UtuNotiException pending = rest.problem(response);
                        if (!pending.code().equals("LIST_REFRESH_PENDING")) throw Wire.protocol(202);
                        waiting = new UtuNotiException.RefreshPending(pending.retryAt() == null
                                ? Instant.now().plusNanos(backoff(attempt)) : pending.retryAt());
                        announce.accept(Hint.retry(waiting));
                        throw waiting;
                    }
                    default -> {
                        UtuNotiException problem = reject(auth, rest.problem(response));
                        if (problem.status() == 403 && problem.code().equals("LIST_RATE_LIMIT")
                                && !"account_minute".equals(problem.rateLimitScope())) {
                            if (problem.retryAt() == null) problem = new UtuNotiException(problem.code(), 403,
                                    Instant.now().plusNanos(backoff(0)), null);
                            auth.gate.deferList(problem);
                        }
                        throw problem;
                    }
                }
            } catch (UtuNotiException problem) {
                if (problem.code().equals("TIMEOUT") && waiting != null) throw waiting;
                if (attempt == 2 || !retryable(problem)) throw problem;
                long delay = problem.retryAt() == null ? backoff(attempt) : Scheduling.delay(problem.retryAt());
                if (delay >= budget.remaining()) throw problem;
                TimeUnit.NANOSECONDS.sleep(delay);
                snapshot = store.snapshot(budget, auth.id, channel);
            }
        }
        throw Wire.protocol(0);
    }

    private boolean save(Budget budget, Authorization auth, String channel, Store.Snapshot snapshot,
                         JsonNode body, String etag, Instant hard, Rest.Response response, boolean conditional)
            throws UtuNotiException, InterruptedException {
        Instant now = Instant.now();
        if (hard != null && !hard.isAfter(now)) throw Wire.protocol(response.status());
        var directives = new HashMap<String, String>();
        for (String part : Objects.toString(response.header("cache-control"), "").split(",")) {
            String[] directive = part.trim().split("=", 2);
            directives.put(directive[0].trim().toLowerCase(Locale.ROOT), directive.length == 2 ? directive[1].trim().replace("\"", "") : "");
        }
        long maxAge = directives.containsKey("no-cache") ? 0 : seconds(directives.getOrDefault("max-age", "60"));
        long age = seconds(response.header("age"));
        Duration corrected = Duration.ofSeconds(age).plus(Duration.between(response.sent(), response.received()));
        Instant date = Rest.httpDate(response.header("date"));
        if (date != null && Duration.between(date, response.received()).compareTo(corrected) > 0) {
            corrected = Duration.between(date, response.received());
        }
        Duration fresh = Duration.ofSeconds(maxAge).minus(corrected);
        Instant soft = response.received().plus(fresh.isNegative() ? Duration.ZERO : fresh);
        if (hard != null && soft.isAfter(hard)) soft = hard;
        check(auth);
        boolean stored = store.saveVideo(budget, auth.id, channel, snapshot,
                hard == null || directives.containsKey("no-store") ? null : body, etag, soft, hard, conditional);
        check(auth);
        return stored && (hard == null || hard.isAfter(Instant.now()));
    }

    private static long seconds(String value) {
        return value != null && value.matches("[0-9]{1,10}") ? Long.parseLong(value) : 0;
    }

    static boolean retryable(UtuNotiException problem) {
        String code = problem.code();
        return code.equals("NETWORK_ERROR") || code.equals("TIMEOUT") || code.equals("LIST_REFRESH_PENDING")
                || problem.status() == 429 && problem.retryAt() != null
                || problem.status() == 503 && (code.equals("SERVICE_UNAVAILABLE") || problem.retryAt() != null);
    }

    static long backoff(int attempt) {
        return ThreadLocalRandom.current().nextLong(Math.min(30_000_000_000L, 500_000_000L << Math.min(attempt, 6)) + 1);
    }

    /** Save the event types for the default consumer. */
    public void configureEventTypes(Set<EventType> eventTypes) throws UtuNotiException, InterruptedException {
        configureEventTypes(eventTypes, DEFAULT_CONSUMER);
    }

    /** Save the event types for a consumer, including consumers that only pull events. */
    public void configureEventTypes(Set<EventType> eventTypes, String consumerId)
            throws UtuNotiException, InterruptedException {
        if (eventTypes == null) throw new UtuNotiException("INVALID_ARGUMENT");
        selectEvents(eventConsumer(consumerId, eventTypes));
    }

    /** Read an unconfirmed page of published videos for the default consumer. */
    public EventPage pullEvents() throws UtuNotiException, InterruptedException {
        return pullEvents(null, null, null, DEFAULT_CONSUMER);
    }

    /**
     * Read an unconfirmed page of up to 100 events. A null set defaults a new query
     * to published videos or continues the event types encoded in the supplied cursor.
     * An existing consumer's selection remains unchanged.
     */
    public EventPage pullEvents(Set<EventType> eventTypes, String cursor, Integer limit, String consumerId)
            throws UtuNotiException, InterruptedException {
        var payload = eventConsumer(consumerId, eventTypes);
        if (cursor != null) {
            validateEventCursor(cursor);
            payload.put("cursor", cursor);
        }
        if (limit != null) {
            if (limit < 1 || limit > 100) throw new UtuNotiException("INVALID_ARGUMENT");
            payload.put("limit", limit);
        }
        var data = body(call(Budget.start(timeout), "POST", "/v1/events/pull", payload, 200));
        var events = data.path("events");
        var more = data.path("has_more");
        var next = data.path("next_cursor");
        var gap = data.path("gap");
        if (!events.isArray() || events.size() > (limit == null ? 100 : limit)
                || !more.isBoolean() || !gap.isNull() && !gap.isObject()) throw Wire.protocol(200);
        String nextCursor = next.isNull() ? null : Wire.text(data, "next_cursor", false, 200);
        if (nextCursor == null && (more.booleanValue() || !events.isEmpty())) throw Wire.protocol(200);
        HistoryGap historyGap = null;
        if (gap.isObject()) {
            String reason = Wire.text(gap, "reason", false, 200);
            if (!reason.equals("history_unavailable")) throw Wire.protocol(200);
            historyGap = new HistoryGap(reason, Wire.time(gap, "available_since", 200));
        }
        var items = new ArrayList<Event>();
        for (JsonNode item : events) {
            Event event = Wire.event(item, 200);
            if (event.type().equals("channel.list_changed")) throw Wire.protocol(200);
            items.add(event);
        }
        return new EventPage(items, nextCursor, more.booleanValue(), historyGap);
    }

    /** Confirm a page for the default consumer. */
    public void ackEvents(String cursor) throws UtuNotiException, InterruptedException {
        ackEvents(cursor, DEFAULT_CONSUMER);
    }

    /** Confirm a page after completing it and all preceding pages. The same cursor can be retried. */
    public void ackEvents(String cursor, String consumerId) throws UtuNotiException, InterruptedException {
        validateEventCursor(cursor);
        var payload = eventConsumer(consumerId, null).put("cursor", cursor);
        var data = body(call(Budget.start(timeout), "POST", "/v1/events/ack", payload, 200));
        if (!data.path("confirmed").isBoolean() || !data.path("confirmed").booleanValue()) throw Wire.protocol(200);
    }

    private ObjectNode eventConsumer(String consumerId, Set<EventType> eventTypes) throws UtuNotiException {
        if (consumerId == null || !consumerId.matches("[A-Za-z0-9._-]{1,64}") || Wire.hasKey(consumerId, key)) {
            throw new UtuNotiException("INVALID_ARGUMENT");
        }
        var payload = Wire.JSON.createObjectNode().put("consumer_id", consumerId);
        if (eventTypes != null) {
            var types = payload.putArray("event_types");
            for (EventType type : eventTypes) {
                if (type == null) throw new UtuNotiException("INVALID_ARGUMENT");
                types.add(type.wireName());
            }
        }
        return payload;
    }

    private void validateEventCursor(String cursor) throws UtuNotiException {
        if (cursor == null || cursor.isEmpty() || cursor.length() > 1024 * 1024 || Wire.hasKey(cursor, key)) {
            throw new UtuNotiException("INVALID_ARGUMENT");
        }
    }

    EventSelection selectEvents(ObjectNode payload) throws UtuNotiException, InterruptedException {
        var data = body(call(Budget.start(timeout), "PUT", "/v1/events/consumer", payload, 200));
        var boundaries = data.path("enabled_after");
        var requested = payload.path("event_types");
        if (!Wire.text(data, "consumer_id", false, 200).equals(payload.path("consumer_id").textValue())
                || !boundaries.isObject() || boundaries.size() != requested.size()) throw Wire.protocol(200);
        Map<String, Long> enabledAfter = new HashMap<>();
        for (JsonNode type : requested) enabledAfter.put(type.textValue(), Wire.sequence(boundaries, type.textValue(), 200));
        return new EventSelection(Wire.text(data, "resume_cursor", false, 200), Map.copyOf(enabledAfter));
    }

    /** Consumes hosted notifications. Interrupt the calling thread to stop. */
    public void watch(Handler handler) throws UtuNotiException, InterruptedException {
        runWatch(handler, null);
    }

    /** Consume only the given event types using the default consumer. */
    public void watch(Handler handler, Set<EventType> eventTypes) throws UtuNotiException, InterruptedException {
        watch(handler, eventTypes, DEFAULT_CONSUMER);
    }

    /** Use a durable event selection and a separate local stream checkpoint for this consumer. */
    public void watch(Handler handler, Set<EventType> eventTypes, String consumerId)
            throws UtuNotiException, InterruptedException {
        if (eventTypes == null) throw new UtuNotiException("INVALID_ARGUMENT");
        runWatch(handler, eventConsumer(consumerId, eventTypes));
    }

    private void runWatch(Handler handler, ObjectNode payload) throws UtuNotiException, InterruptedException {
        if (handler == null) throw new UtuNotiException("INVALID_ARGUMENT");
        Authorization verified = verified(Budget.start(timeout));
        new SocketWatch(this, verified, handler, payload).run();
    }

    @Override public void close() {
        closed = true;
        for (WebSocket socket : sockets) socket.abort();
        rest.close();
        workers.shutdownNow();
    }
}
