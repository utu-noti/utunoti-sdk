package com.utunoti.sdk;

import java.time.Instant;
import java.util.List;

public final class Models {
    private Models() {}

    public record Identity(String environmentId, String accountId, String notificationStreamId) {}
    public record Channel(String channelId, String title) {}
    public record Subscription(String channelId, String title, Instant subscribedAt) {}
    public record AccountQuota(String phase, Instant windowStart, Instant resetAt, Instant observedAt,
                               long limit, long used, long remaining) {}
    public record Video(String videoId, String title, Instant publishedAt, String url) {}
    public record VideoList(String channelId, List<Video> items) {
        public VideoList {
            items = List.copyOf(items);
        }
    }
    public record VideoPage(String channelId, List<Video> items, String nextCursor,
                            String changeCursor, String historyStatus) {
        public VideoPage {
            items = List.copyOf(items);
        }
    }
    public enum VideoChangeOperation { UPSERT, REMOVE }
    public record VideoChange(String sequence, String videoId, VideoChangeOperation operation,
                              String reason, Video item) {}
    public record VideoChanges(String channelId, List<VideoChange> items, String nextCursor,
                               boolean hasMore, boolean refreshRequired) {
        public VideoChanges {
            items = List.copyOf(items);
        }
    }
    public enum EventType {
        VIDEO_PUBLISHED("video.published"),
        VIDEO_UPDATED("video.updated");

        private final String wireName;

        EventType(String wireName) {
            this.wireName = wireName;
        }

        String wireName() {
            return wireName;
        }
    }

    public record HistoryGap(String reason, Instant availableSince) {}
    public record EventPage(List<Event> events, String nextCursor, boolean hasMore, HistoryGap gap) {
        public EventPage {
            events = List.copyOf(events);
        }
    }

    public record Event(String eventId, String type, String channelId, Instant observedAt,
                        String videoId, Instant publishedAt, String listVersion) {}
}
