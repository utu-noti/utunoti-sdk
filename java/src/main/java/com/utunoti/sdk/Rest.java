package com.utunoti.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.InterruptedIOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.ChainElement;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.util.Timeout;
import static com.utunoti.sdk.Scheduling.*;

final class Rest implements AutoCloseable {
    static final int MAX_BYTES = 4 * 1024 * 1024;
    private static final String TRANSMISSION = Rest.class.getName() + ".transmission";
    private final URI base;
    private final String key;
    private final URI registration;
    private final long interval;
    private final ExecutorService workers;
    private final CloseableHttpClient http;

    record Response(int status, Map<String, String> headers, byte[] body, Instant sent, Instant received) {
        String header(String name) {
            return headers.get(name.toLowerCase(Locale.ROOT));
        }
    }

    private static final class Transmission {
        final Budget budget;
        final Gate gate;
        final boolean minute;
        final boolean list;
        final boolean background;
        final Instant validatorExpiry;
        final String validator;
        Instant sent;
        Runnable release = () -> {};

        Transmission(Budget budget, Gate gate, boolean minute, boolean list, boolean background, Instant validatorExpiry, String validator) {
            this.budget = budget;
            this.gate = gate;
            this.minute = minute;
            this.list = list;
            this.background = background;
            this.validatorExpiry = validatorExpiry;
            this.validator = validator;
        }
    }

    Rest(URI base, String key, URI registration, long interval, Duration connect, ExecutorService workers) {
        this.base = base;
        this.key = key;
        this.registration = registration;
        this.interval = interval;
        this.workers = workers;
        var pool = PoolingHttpClientConnectionManagerBuilder.create()
                .setMaxConnPerRoute(16).setMaxConnTotal(16)
                .setDefaultConnectionConfig(ConnectionConfig.custom().setConnectTimeout(Timeout.of(connect)).build())
                .build();
        http = HttpClients.custom().setConnectionManager(pool).disableAutomaticRetries()
                .disableRedirectHandling().disableCookieManagement().disableAuthCaching()
                .addExecInterceptorBefore(ChainElement.MAIN_TRANSPORT.name(), "utunoti-pace", (request, scope, chain) -> {
                    // Pace with the socket ready so connection setup and pool wait cannot bunch requests together.
                    var transmission = (Transmission) scope.clientContext.getAttribute(TRANSMISSION);
                    try {
                        transmission.release = transmission.gate.acquire(transmission.budget, interval,
                                transmission.minute, transmission.list, transmission.background);
                    } catch (InterruptedException cancelled) {
                        Thread.currentThread().interrupt();
                        throw new InterruptedIOException();
                    }
                    transmission.sent = Instant.now();
                    if (transmission.validator != null && (transmission.validatorExpiry == null || transmission.validatorExpiry.isAfter(transmission.sent))) {
                        request.setHeader("If-None-Match", transmission.validator);
                    }
                    return chain.proceed(request, scope);
                }).build();
    }

    Response send(Budget budget, Gate gate, boolean list, boolean background,
                  String method, String path, JsonNode payload, Instant validatorExpiry, String validator)
            throws UtuNotiException, InterruptedException {
        if (base == null) throw new UtuNotiException("API_BASE_REQUIRED");
        HttpUriRequestBase request = new HttpUriRequestBase(method, base.resolve(path));
        request.setHeader("Accept", "application/json");
        if (!key.isEmpty()) request.setHeader("Authorization", "Bearer " + key);
        if (payload != null) request.setEntity(new StringEntity(payload.toString(), ContentType.APPLICATION_JSON));
        var transmission = new Transmission(budget, gate, !path.equals("/v1/me"), list, background, validatorExpiry, validator);
        Future<Response> task;
        try {
            task = workers.submit(() -> execute(request, transmission));
        } catch (RejectedExecutionException closed) {
            throw new UtuNotiException("CLIENT_CLOSED");
        }
        try {
            return task.get(budget.remaining(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeout) {
            throw new UtuNotiException("TIMEOUT");
        } catch (ExecutionException failed) {
            throw failure(failed.getCause());
        } catch (CancellationException cancelled) {
            throw new UtuNotiException("CLIENT_CLOSED");
        } finally {
            if (!task.isDone()) {
                request.cancel();
                task.cancel(true);
            }
        }
    }

    private Response execute(HttpUriRequestBase request, Transmission transmission) throws java.io.IOException, InterruptedException {
        try {
            Duration remaining = transmission.budget.duration();
            request.setConfig(RequestConfig.custom().setConnectionRequestTimeout(Timeout.of(remaining))
                    .setResponseTimeout(Timeout.of(remaining)).setAuthenticationEnabled(false).setHardCancellationEnabled(true).build());
            var context = HttpClientContext.create();
            context.setAttribute(TRANSMISSION, transmission);
            Response response = http.execute(request, context, incoming -> {
                    var headers = new TreeMap<String, String>();
                    for (var header : incoming.getHeaders()) {
                        headers.merge(header.getName().toLowerCase(Locale.ROOT), header.getValue(), (a, b) -> a + ", " + b);
                    }
                    int status = incoming.getCode();
                    byte[] body = new byte[0];
                    if (incoming.getEntity() != null) {
                        try (var stream = incoming.getEntity().getContent()) {
                            body = stream.readNBytes(MAX_BYTES + 1);
                        }
                        if (body.length > MAX_BYTES) {
                            if (status < 400 && status != 202) throw Wire.protocol(status);
                            body = new byte[0];
                        }
                    }
                    return new Response(status, headers, body, transmission.sent, Instant.now());
                });
                if (isRedirect(response.status)) throw new UtuNotiException("REDIRECT_BLOCKED", response.status, null, null);
                if (response.status == 403 && transmission.minute) {
                    UtuNotiException limited = problem(response);
                    if ("account_minute".equals(limited.rateLimitScope()) && limited.retryAt() != null) {
                        transmission.gate.deferMinute(limited);
                    }
                }
                if (response.status == 429 || response.status == 503) {
                    Instant retry = problem(response).retryAt();
                    if (retry != null) transmission.gate.defer(retry);
                }
                return response;
        } finally {
            transmission.release.run();
        }
    }

    static boolean isRedirect(int status) {
        return switch (status) {
            case 300, 301, 302, 303, 305, 307, 308 -> true;
            default -> false;
        };
    }

    UtuNotiException problem(Response response) {
        JsonNode body;
        try {
            body = Wire.parse(response.body, response.status, key);
        } catch (UtuNotiException invalid) {
            body = Wire.JSON.createObjectNode();
        }
        String code = body.path("code").asText("");
        if (!code.matches("[A-Z][A-Z0-9_]{0,63}")) {
            code = response.status == 401 ? key.isEmpty() ? "API_KEY_REQUIRED" : "INVALID_API_KEY" : "HTTP_ERROR";
        }
        URI signup = null;
        if (code.equals("API_KEY_REQUIRED")) {
            signup = registration;
            try {
                URI candidate = Wire.endpoint(body.path("registration_url").asText(""), false);
                if (candidate != null) signup = candidate;
            } catch (UtuNotiException ignored) {
                // Fall back to the validated configured registration URL.
            }
        }
        String scope = response.status == 403 && code.equals("LIST_RATE_LIMIT")
                && body.path("rate_limit_scope").asText("").equals("account_minute") ? "account_minute" : null;
        String retryField = body.path("retry_at").asText(null);
        Instant retry = scope == null ? null : Wire.timestamp(retryField);
        if (retry == null) retry = retryAt(response.header("retry-after"), retryField, response.received);
        return new UtuNotiException(code, response.status, retry, signup, scope);
    }

    static Instant httpDate(String date) {
        if (date == null) return null;
        try {
            return ZonedDateTime.parse(date, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
        } catch (DateTimeParseException invalid) {
            return null;
        }
    }

    private static Instant retryAt(String header, String field, Instant responseTime) {
        Instant payload = Wire.timestamp(field);
        Instant headerTime = httpDate(header);
        if (header != null && header.matches("[0-9]{1,10}")) headerTime = responseTime.plusSeconds(Long.parseLong(header));
        return payload == null || headerTime != null && headerTime.isAfter(payload) ? headerTime : payload;
    }

    @Override public void close() {
        http.close(CloseMode.IMMEDIATE);
    }
}
