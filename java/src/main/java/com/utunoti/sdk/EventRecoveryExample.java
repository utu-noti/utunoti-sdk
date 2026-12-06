package com.utunoti.sdk;

import com.utunoti.sdk.Models.EventType;
import java.util.Set;

/** Example for a local acceptance build and its matching service. */
public final class EventRecoveryExample {
    private EventRecoveryExample() {}

    public static void main(String[] args) throws Exception {
        String consumer = "video-worker";
        var types = Set.of(EventType.VIDEO_PUBLISHED, EventType.VIDEO_UPDATED);
        UtuNotiClient.Handler handle = event -> {
            // Replace this with durable processing, deduplicated by event ID.
            System.out.println(event.eventId());
        };
        try (var client = new UtuNotiClient()) {
            switch (args.length == 0 ? "pull" : args[0]) {
                case "watch" -> client.watch(handle, types, consumer);
                case "pull" -> {
                    String cursor = null;
                    boolean more;
                    do {
                        var page = client.pullEvents(types, cursor, 50, consumer);
                        if (page.gap() != null) {
                            System.err.println("History available since " + page.gap().availableSince());
                        }
                        for (var event : page.events()) handle.handle(event);
                        cursor = page.nextCursor();
                        if (cursor != null) client.ackEvents(cursor, consumer);
                        more = page.hasMore();
                    } while (more);
                }
                default -> throw new IllegalArgumentException("Expected pull or watch");
            }
        }
    }
}
