package com.utunoti.sdk;

import com.utunoti.sdk.Models.VideoList;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/** Runnable end-to-end client for the loopback fixture or the Rust demo. */
public final class Smoke {
    private Smoke() {}

    public static void main(String[] args) throws Exception {
        try (var client = new UtuNotiClient()) {
            if ("1".equals(System.getenv("UTUNOTI_SMOKE_SUBSCRIPTION_CONTRACT"))) {
                checkSubscriptionContract(client);
                return;
            }
            var id = client.me();
            System.out.printf("account=%s environment=%s%n", id.accountId(), id.environmentId());
            var initial = client.getAccountQuota();
            var channel = client.resolveChannel(System.getenv().getOrDefault(
                    "UTUNOTI_SMOKE_CHANNEL", "UC0000000000000000000001"));
            String channelId = channel.channelId();
            boolean alreadyFollowing = client.listSubscriptions().stream().anyMatch(item -> item.channelId().equals(channelId));
            client.follow(channelId);
            try {
                parallelReads(client, channelId);
                VideoList list = lists(client, channelId);
                if ("1".equals(System.getenv("UTUNOTI_SMOKE_NOTIFY"))) notifications(client);
                var quota = client.getAccountQuota();
                System.out.printf("channel=%s videos=%d phase=%s used_before=%d used_after=%d remaining=%d%n",
                        list.channelId(), list.items().size(), quota.phase(), initial.used(), quota.used(), quota.remaining());
            } finally {
                if (!alreadyFollowing) client.unfollow(channelId);
            }
        } catch (UtuNotiException service) {
            if (service.registrationUrl() != null) System.err.println(service.registrationUrl());
            throw service;
        }
    }

    private static void checkSubscriptionContract(UtuNotiClient client) throws Exception {
        if (!client.listSubscriptions().isEmpty() || !client.listSubscriptions().isEmpty()) {
            throw new IllegalStateException("smoke: expected no followed channels");
        }
        var followed = client.listSubscriptions().stream().map(item -> item.channelId()).toList();
        if (!followed.equals(List.of(System.getenv("UTUNOTI_SMOKE_CHANNEL")))) {
            throw new IllegalStateException("smoke: missing externally followed channel");
        }
        Instant retryAt = null;
        for (int i = 0; i < 2; i++) {
            try {
                client.listSubscriptions();
            } catch (UtuNotiException error) {
                if (error.status() != 403 || !"LIST_RATE_LIMIT".equals(error.code())
                        || error.retryAt() == null || !error.retryAt().isAfter(Instant.now())
                        || (retryAt != null && !retryAt.equals(error.retryAt()))) {
                    throw error;
                }
                retryAt = error.retryAt();
                continue;
            }
            throw new IllegalStateException("smoke: expected a retryable account-minute limit");
        }
    }

    private static void parallelReads(UtuNotiClient client, String channel) throws Exception {
        var pool = Executors.newFixedThreadPool(8);
        try {
            var calls = new ArrayList<java.util.concurrent.Future<Void>>();
            int reads = "1".equals(System.getenv("UTUNOTI_SMOKE_REAL_CORE")) ? 2 : 8;
            for (int i = 0; i < reads; i++) {
                boolean quota = i % 2 == 0;
                calls.add(pool.submit(() -> {
                    if (quota) {
                        client.getAccountQuota();
                    } else if (client.listSubscriptions().stream().noneMatch(item -> item.channelId().equals(channel))) {
                        throw new IllegalStateException("smoke: followed channel is absent");
                    }
                    return null;
                }));
            }
            for (var call : calls) call.get();
        } finally {
            pool.shutdownNow();
        }
    }

    private static VideoList lists(UtuNotiClient client, String channel) throws Exception {
        Instant deadline = Instant.now().plusSeconds(60);
        while (Instant.now().isBefore(deadline)) {
            try {
                return client.getVideos(channel);
            } catch (UtuNotiException.RefreshPending pending) {
                long delay = Math.max(100, Duration.between(Instant.now(), pending.retryAt()).toMillis());
                if (delay >= Duration.between(Instant.now(), deadline).toMillis()) throw pending;
                Thread.sleep(delay);
            }
        }
        throw new IllegalStateException("smoke: video list did not become ready");
    }

    private static void notifications(UtuNotiClient client) throws Exception {
        var results = new LinkedBlockingQueue<Object>();
        Thread thread = new Thread(() -> {
            try {
                client.watch(event -> results.add(event.eventId()));
            } catch (InterruptedException finished) {
                Thread.currentThread().interrupt();
            } catch (UtuNotiException problem) {
                results.add(problem);
            }
        }, "utunoti-smoke-watch");
        thread.start();
        try {
            for (String expected : List.of("smoke-publish", "smoke-update")) {
                Object event = results.poll(15, TimeUnit.SECONDS);
                if (event instanceof UtuNotiException problem) throw problem;
                if (!expected.equals(event)) throw new IllegalStateException("smoke: unexpected notification sequence");
                System.out.printf("event=%s%n", event);
            }
            if (results.poll(350, TimeUnit.MILLISECONDS) != null) {
                throw new IllegalStateException("smoke: unexpected additional notification");
            }
        } finally {
            thread.interrupt();
            thread.join(5000);
        }
    }
}
