package com.utunoti.sdk;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import static com.utunoti.sdk.Models.*;

import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

final class Wire {
    static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Pattern CHANNEL = Pattern.compile("UC[A-Za-z0-9_-]{22}");
    private static final Pattern UTC = Pattern.compile(".*(?:[Zz]|\\+00:00)$");

    private Wire() {}

    static boolean channelId(String id) {
        return id != null && CHANNEL.matcher(id).matches();
    }

    static UtuNotiException protocol(int status) {
        return new UtuNotiException("PROTOCOL_ERROR", status, null, null);
    }

    static ObjectNode parse(byte[] body, int status, String key) throws UtuNotiException {
        try {
            JsonNode root = JSON.readTree(body);
            if (root instanceof ObjectNode object && !leaks(object, key)) return object;
        } catch (IOException ignored) {
            // Keep the HTTP status and omit the response body from diagnostics.
        }
        throw protocol(status);
    }

    static boolean hasKey(String value, String key) {
        return value != null && !key.isEmpty() && (value.equals(key) || key.length() >= 8 && value.contains(key));
    }

    private static boolean leaks(JsonNode node, String key) {
        if (node.isTextual()) return hasKey(node.textValue(), key);
        if (node.isObject()) {
            var fields = node.fields();
            while (fields.hasNext()) {
                var field = fields.next();
                if (hasKey(field.getKey(), key) || leaks(field.getValue(), key)) return true;
            }
        } else if (node.isArray()) {
            for (JsonNode item : node) {
                if (leaks(item, key)) return true;
            }
        }
        return false;
    }

    static String text(JsonNode root, String field, boolean allowEmpty, int status) throws UtuNotiException {
        JsonNode value = root.path(field);
        if (!value.isTextual() || !allowEmpty && value.textValue().isEmpty()) throw protocol(status);
        return value.textValue();
    }

    static Instant timestamp(String value) {
        try {
            if (value != null && UTC.matcher(value).matches()) return Instant.parse(value);
        } catch (DateTimeParseException ignored) {
            // The caller decides whether the timestamp is required.
        }
        return null;
    }

    static Instant time(JsonNode root, String field, int status) throws UtuNotiException {
        Instant time = timestamp(text(root, field, false, status));
        if (time == null) throw protocol(status);
        return time;
    }

    static long sequence(JsonNode root, String field, int status) throws UtuNotiException {
        String value = text(root, field, false, status);
        if (!value.matches("0|[1-9][0-9]{0,18}")) throw protocol(status);
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException invalid) {
            throw protocol(status);
        }
    }

    static long count(JsonNode root, String field, int status) throws UtuNotiException {
        JsonNode value = root.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) throw protocol(status);
        return value.longValue();
    }

    static Channel channel(JsonNode root, int status) throws UtuNotiException {
        String id = text(root, "channel_id", false, status);
        String title = text(root, "title", true, status);
        if (!channelId(id)) throw protocol(status);
        return new Channel(id, title.isEmpty() ? id : title);
    }

    static Subscription subscription(JsonNode root, int status) throws UtuNotiException {
        Channel channel = channel(root, status);
        return new Subscription(channel.channelId(), channel.title(), time(root, "subscribed_at", status));
    }

    static JsonNode items(JsonNode root, int status) throws UtuNotiException {
        JsonNode items = root.path("items");
        if (!items.isArray()) throw protocol(status);
        return items;
    }

    static VideoList videos(JsonNode root, String channel, int status) throws UtuNotiException {
        if (!channel.equals(text(root, "channel_id", false, status))) throw protocol(status);
        List<Video> videos = new ArrayList<>();
        for (JsonNode item : items(root, status)) {
            videos.add(video(item, status));
        }
        return new VideoList(channel, videos);
    }

    static Video video(JsonNode item, int status) throws UtuNotiException {
        return new Video(text(item, "video_id", false, status), text(item, "title", true, status),
                time(item, "published_at", status), text(item, "url", false, status));
    }

    static VideoPage videoPage(JsonNode root, String channel, int status) throws UtuNotiException {
        var page = videos(root, channel, status);
        if (page.items().size() > 50) throw protocol(status);
        String cursor = root.path("next_cursor").isNull() ? null : text(root, "next_cursor", false, status);
        return new VideoPage(channel, page.items(), cursor, text(root, "change_cursor", false, status),
                text(root, "history_status", false, status));
    }

    static VideoChanges videoChanges(JsonNode root, String channel, int status) throws UtuNotiException {
        if (!channel.equals(text(root, "channel_id", false, status))) throw protocol(status);
        var hasMore = root.path("has_more");
        var refreshRequired = root.path("refresh_required");
        if (!hasMore.isBoolean() || !refreshRequired.isBoolean()) throw protocol(status);
        List<VideoChange> changes = new ArrayList<>();
        for (JsonNode change : items(root, status)) {
            if (changes.size() == 50 || sequence(change, "sequence", status) == 0) throw protocol(status);
            String id = text(change, "video_id", false, status);
            var operation = switch (text(change, "operation", false, status)) {
                case "upsert" -> VideoChangeOperation.UPSERT;
                case "remove" -> VideoChangeOperation.REMOVE;
                default -> throw protocol(status);
            };
            var data = change.path("item");
            Video item = null;
            if (operation == VideoChangeOperation.UPSERT) {
                item = video(data, status);
                if (!id.equals(item.videoId())) throw protocol(status);
            } else if (!data.isNull()) {
                throw protocol(status);
            }
            changes.add(new VideoChange(text(change, "sequence", false, status), id, operation,
                    text(change, "reason", false, status), item));
        }
        return new VideoChanges(channel, changes, text(root, "next_cursor", false, status),
                hasMore.booleanValue(), refreshRequired.booleanValue());
    }

    static Event event(JsonNode root) throws UtuNotiException {
        return event(root, 0);
    }

    static Event event(JsonNode root, int status) throws UtuNotiException {
        String id = text(root, "event_id", false, status);
        String kind = text(root, "type", false, status);
        String channel = text(root, "channel_id", false, status);
        Instant observed = time(root, "observed_at", status);
        if (!channelId(channel)) throw protocol(status);
        return switch (kind) {
            case "video.published", "video.updated" -> new Event(id, kind, channel, observed,
                    text(root, "video_id", false, status), time(root, "published_at", status), null);
            case "channel.list_changed" -> new Event(id, kind, channel, observed,
                    null, null, text(root, "list_version", false, status));
            default -> throw protocol(status);
        };
    }

    private static boolean loopback(String host) {
        if (host == null) return false;
        if (host.equalsIgnoreCase("localhost")) return true;
        if (host.matches("127(?:\\.[0-9]{1,3}){3}")) {
            for (String part : host.split("\\.")) {
                if (Integer.parseInt(part) > 255) return false;
            }
            return true;
        }
        if (host.startsWith("[") && host.endsWith("]")) {
            try {
                return java.net.InetAddress.getByName(host).isLoopbackAddress();
            } catch (java.net.UnknownHostException invalid) {
                return false;
            }
        }
        return false;
    }

    static URI endpoint(String value, boolean origin) throws UtuNotiException {
        if (value.isEmpty()) return null;
        try {
            URI uri = URI.create(value);
            String host = uri.getHost();
            String scheme = uri.getScheme();
            boolean local = loopback(host);
            if (host == null || uri.getUserInfo() != null || uri.getFragment() != null
                    || !("https".equalsIgnoreCase(scheme) || "http".equalsIgnoreCase(scheme) && local)
                    || origin && (uri.getQuery() != null || !uri.getRawPath().matches("/?"))) {
                throw new IllegalArgumentException();
            }
            if (origin) return URI.create(scheme.toLowerCase(java.util.Locale.ROOT) + "://" + uri.getRawAuthority());
            return uri;
        } catch (IllegalArgumentException invalid) {
            throw new UtuNotiException("INVALID_CONFIG");
        }
    }
}
