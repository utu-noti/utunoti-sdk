package com.utunoti.sdk;

import com.utunoti.sdk.Models.EventType;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/** Invoked by the loopback fixture and Core acceptance harness. */
public final class EventRecoveryFixtureClient {
    private EventRecoveryFixtureClient() {}

    public static void main(String[] args) throws Exception {
        try {
            String consumer = System.getenv().getOrDefault("UTUNOTI_EVENT_CONSUMER", "default");
            String cursor = System.getenv("UTUNOTI_EVENT_CURSOR");
            switch (args[0]) {
                case "watch-fixture" -> watchFixture();
                case "pull" -> {
                    String limit = System.getenv("UTUNOTI_EVENT_LIMIT");
                    try (var client = client()) {
                        var page = client.pullEvents(types(System.getenv("UTUNOTI_EVENT_TYPES")),
                                cursor, limit == null ? null : Integer.valueOf(limit), consumer);
                        var data = Wire.JSON.createObjectNode().put("next_cursor", page.nextCursor())
                                .put("has_more", page.hasMore());
                        var ids = data.putArray("event_ids");
                        for (var event : page.events()) ids.add(event.eventId());
                        if (page.gap() == null) data.putNull("gap");
                        else data.putObject("gap").put("reason", page.gap().reason())
                                .put("available_since", page.gap().availableSince().toString());
                        System.out.println(data);
                    }
                }
                case "configure" -> {
                    var requested = types(System.getenv("UTUNOTI_EVENT_TYPES"));
                    try (var client = client()) {
                        client.configureEventTypes(requested == null ? Set.of() : requested, consumer);
                        System.out.println("{\"configured\":true}");
                    }
                }
                case "ack" -> {
                    try (var client = client()) {
                        client.ackEvents(cursor, consumer);
                        System.out.println("{\"confirmed\":true}");
                    }
                }
                default -> throw new IllegalArgumentException("Expected pull, configure, ack or watch-fixture");
            }
        } catch (UtuNotiException failure) {
            System.err.println(failure.code());
            throw failure;
        }
    }

    private static UtuNotiClient client() throws UtuNotiException {
        return new UtuNotiClient(new UtuNotiClient.Options(null, null, null, null,
                0, Duration.ofSeconds(30), Duration.ofSeconds(5), 0));
    }

    private static Set<EventType> types(String value) {
        if (value == null) return null;
        var types = EnumSet.noneOf(EventType.class);
        if (value.isEmpty()) return types;
        for (String name : value.split(",")) {
            switch (name) {
                case "video.published" -> types.add(EventType.VIDEO_PUBLISHED);
                case "video.updated" -> types.add(EventType.VIDEO_UPDATED);
                default -> throw new IllegalArgumentException("Unexpected event type");
            }
        }
        return types;
    }

    private static void watchFixture() throws Exception {
        String consumer = "watch-test";
        String channel = "UC0000000000000000000001";
        var first = new ArrayList<String>();
        try (var client = client()) {
            client.getVideos(channel);
            try {
                client.watch(event -> {
                    first.add(event.eventId());
                    throw new IllegalStateException("Retry this event");
                }, Set.of(EventType.VIDEO_PUBLISHED), consumer);
                throw new AssertionError("Watch returned after handler error");
            } catch (UtuNotiException failure) {
                if (!failure.code().equals("HANDLER_ERROR") || !first.equals(List.of("retry"))) throw failure;
            }
        }
        var second = new ArrayList<String>();
        try (var client = client()) {
            try {
                client.watch(event -> second.add(event.eventId()), EnumSet.allOf(EventType.class), consumer);
                throw new AssertionError("Watch returned before fixture end");
            } catch (UtuNotiException end) {
                if (!end.code().equals("PROTOCOL_ERROR") || !second.equals(List.of("retry", "new-update"))) throw end;
            }
            client.getVideos(channel);
        }
    }
}
