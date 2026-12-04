package com.utunoti.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.utunoti.sdk.Models.Event;
import com.utunoti.sdk.Models.Identity;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;
import com.utunoti.sdk.Scheduling.Budget;

final class Store {
    private final Path directory;
    private final int capacity;

    Store(Path directory, int capacity) {
        this.directory = directory.toAbsolutePath().normalize();
        this.capacity = capacity;
    }

    record Snapshot(JsonNode body, String etag, Instant soft, Instant hard, long version, long hint) {
        boolean fresh(Instant now) {
            return body != null && soft != null && hard != null && soft.isAfter(now) && hard.isAfter(now);
        }
    }

    record Stream(String cursor, boolean rebuilding, String anchor) {
        String resume() {
            return rebuilding ? anchor : cursor;
        }
    }

    private record Change<T>(T result, boolean save) {}

    @FunctionalInterface
    private interface Transaction<T> {
        Change<T> edit(ObjectNode state) throws UtuNotiException;
    }

    static String digest(String... parts) {
        try {
            var sha = MessageDigest.getInstance("SHA-256");
            for (String part : parts) {
                byte[] value = part.getBytes(StandardCharsets.UTF_8);
                sha.update(ByteBuffer.allocate(4).putInt(value.length).array());
                sha.update(value);
            }
            return HexFormat.of().formatHex(sha.digest());
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }

    private void prepare() throws IOException {
        if (directory.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            Files.createDirectories(directory, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } else {
            Files.createDirectories(directory);
        }
    }

    private Path account(Identity id) {
        return directory.resolve("account-" + digest(id.environmentId(), id.accountId()) + ".json");
    }

    private static FileLock tryLock(FileChannel handle) throws IOException {
        try {
            return handle.tryLock();
        } catch (OverlappingFileLockException occupied) {
            return null;
        }
    }

    private static FileLock accountLock(FileChannel handle, Budget budget) throws IOException, InterruptedException {
        while (true) {
            long left = budget.remaining();
            FileLock lock = tryLock(handle);
            if (lock != null) return lock;
            TimeUnit.NANOSECONDS.sleep(Math.min(left, 10_000_000));
        }
    }

    private <T> T apply(Budget budget, Identity id, Transaction<T> transaction) throws UtuNotiException, InterruptedException {
        budget.remaining();
        Path account = account(id);
        Path lock = account.resolveSibling(account.getFileName() + ".lock");
        try {
            prepare();
            try (FileChannel handle = FileChannel.open(lock, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                 FileLock ignored = accountLock(handle, budget)) {
                JsonNode parsed = Files.exists(account) ? Wire.JSON.readTree(account.toFile()) : Wire.JSON.createObjectNode();
                if (!(parsed instanceof ObjectNode state)) throw storage();
                boolean purged = purge(state.withObjectProperty("videos"), Instant.now());
                Change<T> change = transaction.edit(state);
                if (change.save() || purged) {
                    budget.remaining();
                    write(account, state);
                }
                return change.result();
            }
        } catch (UtuNotiException problem) {
            throw problem;
        } catch (IOException | IllegalArgumentException | UnsupportedOperationException badStorage) {
            if (Thread.interrupted()) throw new InterruptedException();
            throw storage();
        }
    }

    private void write(Path destination, ObjectNode body) throws IOException {
        Path temp = Files.createTempFile(directory, ".state-", ".tmp");
        try {
            byte[] bytes = Wire.JSON.writeValueAsBytes(body);
            try (FileChannel output = FileChannel.open(temp, StandardOpenOption.WRITE)) {
                ByteBuffer data = ByteBuffer.wrap(bytes);
                while (data.hasRemaining()) output.write(data);
                output.force(true);
            }
            Files.move(temp, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    private static boolean purge(ObjectNode videos, Instant now) {
        var iterator = videos.fields();
        boolean changed = false;
        while (iterator.hasNext()) {
            Instant hard = Wire.timestamp(iterator.next().getValue().path("hard").asText(null));
            if (hard == null || !hard.isAfter(now)) {
                iterator.remove();
                changed = true;
            }
        }
        return changed;
    }

    void verify(Budget budget, Identity id) throws UtuNotiException, InterruptedException {
        apply(budget, id, state -> new Change<>(null, false));
    }

    Snapshot snapshot(Budget budget, Identity id, String channel) throws UtuNotiException, InterruptedException {
        return apply(budget, id, state -> {
            JsonNode video = state.path("videos").path(channel);
            return new Change<>(new Snapshot(video.get("body"), video.path("etag").asText(null),
                    Wire.timestamp(video.path("soft").asText(null)), Wire.timestamp(video.path("hard").asText(null)),
                    video.path("version").asLong(), state.path("hints").path(channel).asLong()), false);
        });
    }

    boolean saveVideo(Budget budget, Identity id, String channel, Snapshot previous, JsonNode body,
                      String etag, Instant soft, Instant hard, boolean conditional)
            throws UtuNotiException, InterruptedException {
        return apply(budget, id, state -> {
            var videos = state.withObjectProperty("videos");
            long current = videos.path(channel).path("version").asLong();
            if (current != 0 && current != previous.version || conditional && current == 0) return new Change<>(false, false);
            if (body == null) {
                return new Change<>(true, videos.remove(channel) != null);
            }
            String refreshed = state.path("hints").path(channel).asLong() == previous.hint ? soft.toString() : Instant.EPOCH.toString();
            videos.putObject(channel).put("etag", etag).put("soft", refreshed).put("hard", hard.toString())
                    .put("version", advance(state)).put("accessed", Instant.now().toString()).set("body", body);
            if (videos.size() > capacity) {
                String oldestChannel = null;
                Instant oldest = Instant.MAX;
                var iterator = videos.fields();
                while (iterator.hasNext()) {
                    var entry = iterator.next();
                    Instant accessed = Wire.timestamp(entry.getValue().path("accessed").asText(null));
                    if (!entry.getKey().equals(channel) && accessed != null && accessed.isBefore(oldest)) {
                        oldest = accessed;
                        oldestChannel = entry.getKey();
                    }
                }
                if (oldestChannel != null) videos.remove(oldestChannel);
            }
            return new Change<>(true, true);
        });
    }

    void touch(Budget budget, Identity id, String channel, long version) throws UtuNotiException, InterruptedException {
        apply(budget, id, state -> {
            JsonNode node = state.path("videos").path(channel);
            Instant last = Wire.timestamp(node.path("accessed").asText(null));
            Instant now = Instant.now();
            if (node instanceof ObjectNode video && version == video.path("version").asLong()
                    && last != null && last.isBefore(now.minusSeconds(60))) {
                video.put("accessed", now.toString());
                return new Change<>(null, true);
            }
            return new Change<>(null, false);
        });
    }

    FileChannel streamLock(Identity id) throws UtuNotiException {
        Path path = directory.resolve("stream-" + digest(id.environmentId(), id.accountId(), id.notificationStreamId()) + ".lock");
        try {
            prepare();
            FileChannel handle = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            try {
                if (tryLock(handle) != null) return handle;
                throw new UtuNotiException("STREAM_BUSY");
            } catch (IOException failure) {
                handle.close();
                throw failure;
            }
        } catch (UtuNotiException problem) {
            throw problem;
        } catch (IOException failure) {
            throw storage();
        }
    }

    Stream stream(Budget budget, Identity id) throws UtuNotiException, InterruptedException {
        return apply(budget, id, state -> {
            JsonNode stream = state.path("streams").path(id.notificationStreamId());
            return new Change<>(new Stream(stream.path("cursor").asText(null),
                    stream.path("rebuilding").asBoolean(), stream.path("anchor").asText(null)), false);
        });
    }

    void stream(Budget budget, Identity id, String cursor, boolean rebuilding, String anchor)
            throws UtuNotiException, InterruptedException {
        apply(budget, id, state -> {
            state.withObjectProperty("streams").withObjectProperty(id.notificationStreamId())
                    .put("cursor", cursor).put("rebuilding", rebuilding).put("anchor", anchor);
            return new Change<>(null, true);
        });
    }

    boolean seen(Budget budget, Identity id, String event) throws UtuNotiException, InterruptedException {
        return apply(budget, id, state -> new Change<>(
                state.path("streams").path(id.notificationStreamId()).path("seen").has(event), false));
    }

    void complete(Budget budget, Identity id, Event event, String cursor, boolean duplicate)
            throws UtuNotiException, InterruptedException {
        apply(budget, id, state -> {
            var stream = state.withObjectProperty("streams").withObjectProperty(id.notificationStreamId());
            var seen = stream.withObjectProperty("seen");
            Instant now = Instant.now();
            Instant cutoff = now.minus(Duration.ofDays(31));
            var entries = seen.fields();
            while (entries.hasNext()) {
                Instant completed = Wire.timestamp(entries.next().getValue().asText(null));
                if (completed == null || completed.isBefore(cutoff)) entries.remove();
            }
            seen.put(event.eventId(), now.toString());
            stream.put("cursor", cursor);
            if (!duplicate && event.type().equals("channel.list_changed")) {
                state.withObjectProperty("hints").put(event.channelId(), advance(state));
                if (state.path("videos").path(event.channelId()) instanceof ObjectNode video) {
                    video.put("soft", Instant.EPOCH.toString());
                }
            }
            return new Change<>(null, true);
        });
    }

    private static long advance(ObjectNode state) {
        long value = state.path("sequence").asLong() + 1;
        state.put("sequence", value);
        return value;
    }

    private static UtuNotiException storage() {
        return new UtuNotiException("STORAGE_ERROR");
    }
}
