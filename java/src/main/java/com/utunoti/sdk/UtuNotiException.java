package com.utunoti.sdk;

import java.io.IOException;
import java.net.URI;
import java.time.Instant;

/** A credential-safe SDK or service error. */
public class UtuNotiException extends IOException {
    private final String code;
    private final int status;
    private final Instant retryAt;
    private final URI registrationUrl;
    private final String rateLimitScope;

    UtuNotiException(String code) {
        this(code, 0, null, null);
    }

    UtuNotiException(String code, int status, Instant retryAt, URI registrationUrl) {
        this(code, status, retryAt, registrationUrl, null);
    }

    UtuNotiException(String code, int status, Instant retryAt, URI registrationUrl, String rateLimitScope) {
        super("utunoti: " + code + (status == 0 ? "" : " (HTTP " + status + ")"));
        this.code = code;
        this.status = status;
        this.retryAt = retryAt;
        this.registrationUrl = registrationUrl;
        this.rateLimitScope = rateLimitScope;
    }

    public String code() { return code; }
    public int status() { return status; }
    public Instant retryAt() { return retryAt; }
    public String rateLimitScope() { return rateLimitScope; }
    public URI registrationUrl() { return registrationUrl; }

    /** The service needs more time to fetch the video list. */
    public static final class RefreshPending extends UtuNotiException {
        RefreshPending(Instant retryAt) {
            super("LIST_REFRESH_PENDING", 202, retryAt, null);
        }
    }
}
