import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { UtuNotiError } from "utunoti";
import { Pacer } from "../dist/scheduling.js";
import { cache, channelId, fixture, identity, quota, send, subscription, videoList } from "./fixtures.mjs";

test("reads catalog pages and changes directly and preserves pending and expired cursors", async (t) => {
  const pageCalls = [];
  const cursor = "page+/=";
  const missingCursor = "a".repeat(12 * 1024);
  const video = { video_id: "00000000001", title: "fixture", published_at: "2026-01-01T01:02:03Z",
    url: "https://www.youtube.com/watch?v=00000000001" };
  const service = await fixture(t, (req, res) => {
    const url = new URL(req.url, "http://localhost");
    const token = url.searchParams.get("cursor");
    if (url.pathname.endsWith("/videos/page")) {
      assert.equal(req.headers["if-none-match"], undefined);
      pageCalls.push(token);
      if (pageCalls.length === 1) send(res, 202, { code: "LIST_REFRESH_PENDING" }, { "retry-after": "12" });
      else if (token === "stale") send(res, 409, { code: "LIST_REVISION_CHANGED" });
      else {
        assert.ok(token === null || token === cursor || token === missingCursor);
        send(res, 200, { channel_id: channelId, items: token === missingCursor ? [] : [video],
          next_cursor: token === null ? cursor : null,
          change_cursor: "changes-start", history_status: "ready" });
      }
    } else if (url.pathname.endsWith("/video-changes")) {
      if (token === "expired") send(res, 410, { code: "CATALOG_CURSOR_EXPIRED" });
      else {
        assert.equal(token, "changes-start");
        send(res, 200, { channel_id: channelId, items: [{ sequence: "9007199254740993", video_id: video.video_id,
          operation: "upsert", reason: "changed", item: video }], next_cursor: "changes-next",
          has_more: false, refresh_required: true });
      }
    } else return false;
  });
  const client = service.client();
  const pending = await client.getVideoPage(channelId);
  assert.equal(pending.code, "LIST_REFRESH_PENDING");
  assert.ok(Date.parse(pending.retry_at) > Date.now() + 10_000);
  const first = await client.getVideoPage(channelId);
  assert.equal(first.next_cursor, cursor);
  assert.equal((await client.getVideoPage(channelId, cursor)).next_cursor, null);
  const empty = await client.getVideoPage(channelId, missingCursor);
    assert.deepEqual(empty.items, []);
    assert.equal(empty.next_cursor, null);
    assert.equal(empty.change_cursor, first.change_cursor);
    const changes = await client.getVideoChanges(channelId, first.change_cursor);
  assert.equal(changes.items[0].sequence, "9007199254740993");
  assert.deepEqual(changes.items[0].item, video);
  assert.equal(changes.refresh_required, true);
  await assert.rejects(client.getVideoPage(channelId, "stale"), { status: 409, code: "LIST_REVISION_CHANGED" });
  await assert.rejects(client.getVideoChanges(channelId, "expired"), { status: 410, code: "CATALOG_CURSOR_EXPIRED" });
  assert.deepEqual(pageCalls, [null, null, cursor, missingCursor, "stale"]);
});

test("paces REST through two verified clients and rejects an expired queue entry before sending", async (t) => {
  const sentAt = [];
  let received = 0;
  const run = Pacer.prototype.run;
  // Timestamp dispatch so delayed socket callbacks do not change the observed pacing.
  t.mock.method(Pacer.prototype, "run", function (interval, signal, expires, send) {
    return run.call(this, interval, signal, expires, () => {
      sentAt.push(performance.now());
      return send();
    });
  });
  const service = await fixture(t, (req, res) => {
    received++;
    if (req.url === "/v1/channels/resolve") {
      send(res, 200, subscription);
      return;
    }
    return false;
  });
  const first = service.client({ requestsPerSecond: 4 });
  const second = service.client({ requestsPerSecond: 12, apiKey: "second-local-key" });
  assert.deepEqual(await first.me(), identity);
  await second.me();
  const results = await Promise.allSettled([
    first.getAccountQuota(), second.listSubscriptions(),
    first.resolveChannel("@example"),
    second.getAccountQuota(), first.listSubscriptions(),
  ]);
  // Timeout cancellation is exercised with a third client below and its own operation deadline.
  assert.ok(results.every(({ status }) => status === "fulfilled"));
  assert.deepEqual(results[0].value, quota);
  const measured = sentAt.slice(2);
  assert.equal(measured.length, 5);
  assert.ok(measured.slice(1).every((ms, index) => ms - measured[index] >= 235), JSON.stringify(sentAt));

  const short = service.client({ requestsPerSecond: 4, timeoutMs: 60, apiKey: "short-test-key" });
  await short.me();
  const started = received;
  await assert.rejects(short.getAccountQuota(), { code: "TIMEOUT" });
  await delay(300);
  assert.equal(received, started);
});

test("pacing includes auth retry and mutations are attempted once", async (t) => {
  let auth = 0;
  let authStart;
  let mutation = 0;
  const service = await fixture(t, (req, res) => {
    if (req.url === "/v1/me" && ++auth === 1) {
      authStart = performance.now();
      send(res, 503, { code: "SERVICE_UNAVAILABLE" }, { "retry-after": "1" });
      return;
    }
    if (req.url === "/v1/me") assert.ok(performance.now() - authStart >= 980);
    if (req.method === "POST") {
      mutation++;
      send(res, 503, { code: "SERVICE_UNAVAILABLE" }, { "retry-after": "0" });
      return;
    }
    return false;
  });
  const client = service.client();
  await assert.rejects(client.subscribe(channelId), { status: 503, code: "SERVICE_UNAVAILABLE" });
  assert.equal(auth, 2);
  assert.equal(mutation, 1);
});

test("validates, coalesces and persists cached lists per account and revalidates with ETag", async (t) => {
  const validators = [];
  const service = await fixture(t, (req, res) => {
    if (req.url === "/v1/me" && req.headers.authorization === "Bearer other-local-key") {
      send(res, 200, { ...identity, account_id: "other-account" });
      return;
    }
    if (!req.url.endsWith("/videos")) return false;
    validators.push(req.headers["if-none-match"]);
    if (validators.length === 1) {
      send(res, 200, videoList, cache(0));
    } else if (validators.length === 2) {
      send(res, 304, undefined, { "cache-control": "private, max-age=60", etag: 'W/"cache-v1"' });
    } else {
      send(res, 200, videoList, cache(60));
    }
  });
  const client = service.client();
  assert.deepEqual(await Promise.all(Array.from({ length: 8 }, () => client.getVideos(channelId))),
    Array.from({ length: 8 }, () => videoList));
  assert.deepEqual(validators, [undefined]);
  assert.deepEqual(await client.getVideos(channelId), videoList);
  assert.deepEqual(validators, [undefined, '"cache-v1"']);
  await client.close();

  const restarted = service.client({ apiKey: "rotated-local-key" });
  assert.deepEqual(await restarted.getVideos(channelId), videoList);
  assert.equal(validators.length, 2);
  const other = service.client({ apiKey: "other-local-key" });
  assert.deepEqual(await other.getVideos(channelId), videoList);
  assert.deepEqual(validators, [undefined, '"cache-v1"', undefined]);
});

test("fetches unconditionally when a hard expiry makes a 304 unusable", async (t) => {
  const validators = [];
  const service = await fixture(t, (req, res) => {
    if (!req.url.endsWith("/videos")) return false;
    validators.push(req.headers["if-none-match"]);
    if (validators.length === 1) send(res, 200, videoList, cache(0, 250));
    else if (validators.length === 2) setTimeout(() => send(res, 304, undefined, cache(60)), 300);
    else send(res, 200, videoList, cache(60));
  });
  const client = service.client();
  await client.getVideos(channelId);
  assert.deepEqual(await client.getVideos(channelId), videoList);
  assert.deepEqual(validators, [undefined, '"cache-v1"', undefined]);
});

test("returns a typed pending result and honors the later of both retry hints", async (t) => {
  let hits = 0;
  const retry_at = new Date(Date.now() + 30_000).toISOString();
  const service = await fixture(t, (req, res) => {
    if (!req.url.endsWith("/videos")) return false;
    hits++;
    send(res, 202, { code: "LIST_REFRESH_PENDING", retry_at }, { "retry-after": "1" });
  });
  const client = service.client({ timeoutMs: 5000 });
  assert.deepEqual(await client.getVideos(channelId), { code: "LIST_REFRESH_PENDING", retry_at });
  assert.equal(hits, 1);
});

test("canceling a shared waiter leaves the other video request able to finish", async (t) => {
  let hits = 0;
  let started;
  const receiving = new Promise((resolve) => { started = resolve; });
  const service = await fixture(t, (req, res) => {
    if (!req.url.endsWith("/videos")) return false;
    hits++;
    started();
    setTimeout(() => send(res, 200, videoList, cache(60)), 100);
  });
  const client = service.client();
  const controller = new AbortController();
  const reason = new Error("only one waiter left");
  const rejected = assert.rejects(client.getVideos(channelId, { signal: controller.signal }), (error) => error === reason);
  const surviving = client.getVideos(channelId);
  await receiving;
  controller.abort(reason);
  await rejected;
  assert.deepEqual(await surviving, videoList);
  assert.equal(hits, 1);
});

test("blocks redirects and credentials echoed by the API", async (t) => {
  let leaks = 0;
  const destination = await fixture(t, (_req, res) => {
    leaks++;
    send(res, 403);
  });
  const source = await fixture(t, (req, res) => {
    if (req.url === "/v1/usage") send(res, 307, undefined, { location: destination.url });
    else send(res, 200, { ...identity, account_id: "local-sdk-key" });
  });
  const client = source.client();
  await assert.rejects(client.me(), { code: "PROTOCOL_ERROR", status: 200 });
  assert.equal(leaks, 0);

  const redirector = await fixture(t, (req, res) => {
    if (req.url !== "/v1/usage") return false;
    send(res, 307, undefined, { location: destination.url });
  });
  await assert.rejects(redirector.client().getAccountQuota(), (error) => error instanceof UtuNotiError &&
    error.code === "REDIRECT_BLOCKED" && error.status === 307);
  assert.equal(leaks, 0);
});

test("shares the list quota retry threshold across verified clients", async (t) => {
  let requests = 0;
  const retry_at = new Date(Date.now() + 60_000).toISOString();
  const service = await fixture(t, (req, res) => {
    if (!req.url.endsWith("/videos")) return false;
    requests++;
    send(res, 403, { code: "LIST_RATE_LIMIT", retry_at });
  });
  const first = service.client({ timeoutMs: 1500 });
  const second = service.client({ timeoutMs: 1500, apiKey: "alternate-local-key" });
  await Promise.all([first.me(), second.me()]);
  for (const client of [first, second]) {
    await assert.rejects(client.getVideos(channelId), { status: 403, code: "LIST_RATE_LIMIT", retry_at });
  }
  assert.equal(requests, 1);
  assert.deepEqual(await second.getAccountQuota(), quota);
});

test("revalidates private subscription snapshots and isolates credentials", async (t) => {
  const validators = [];
  let etag = '"followed-v1"';
  let title = "Initial channel";
  let revoked = false;
  const service = await fixture(t, (req, res) => {
    if (req.url !== "/v1/subscriptions") return false;
    if (revoked) return send(res, 401, { code: "INVALID_API_KEY" });
    const validator = req.headers["if-none-match"];
    validators.push(validator);
    if (validators.length === 1 || etag && validator === etag) return send(res, 304, undefined, { etag });
    send(res, 200, { items: [{ ...subscription, title }] }, etag ? { etag } : {});
  });
  const client = service.client();
  const first = await client.listSubscriptions();
  assert.deepEqual(await client.listSubscriptions(), first);
  etag = '"followed-v2"';
  title = "Changed elsewhere";
  assert.equal((await client.listSubscriptions())[0].title, title);
  assert.equal((await service.client({ apiKey: "rotated-key-local" }).listSubscriptions())[0].title, title);
  etag = undefined;
  await client.listSubscriptions();
  await client.listSubscriptions();
  revoked = true;
  await assert.rejects(client.listSubscriptions(), { code: "INVALID_API_KEY", status: 401 });
  assert.deepEqual(validators, [undefined, undefined, '"followed-v1"', '"followed-v1"', undefined, '"followed-v2"', undefined]);
});

test("shares account-minute cooldown across keys and keeps video quota separate", async (t) => {
  const retry_at = new Date(Date.now() + 55_000).toISOString();
  let scoped = false;
  let writes = 0;
  const service = await fixture(t, (req, res) => {
    const other = req.headers.authorization === "Bearer other-account-key";
    if (req.url === "/v1/me" && other) return send(res, 200, { ...identity, account_id: "other" });
    if (req.url.endsWith("/videos")) return send(res, 403, { code: "LIST_RATE_LIMIT", retry_at });
    if (req.url === "/v1/subscriptions" && req.method === "POST") writes++;
    if (req.url === "/v1/subscriptions" && scoped && !other) {
      return send(res, 403, { code: "LIST_RATE_LIMIT", retry_at, rate_limit_scope: "account_minute" });
    }
    return false;
  });
  const first = service.client();
  const rotated = service.client({ apiKey: "rotated-local-key" });
  await assert.rejects(first.getVideos(channelId), { code: "LIST_RATE_LIMIT", retry_at, rate_limit_scope: undefined });
  assert.deepEqual(await rotated.listSubscriptions(), [subscription]);
  scoped = true;
  const limit = { code: "LIST_RATE_LIMIT", status: 403, retry_at, rate_limit_scope: "account_minute" };
  await assert.rejects(first.listSubscriptions(), limit);
  await assert.rejects(rotated.subscribe(channelId), limit);
  await Promise.all([first.close(), rotated.close()]);
  await assert.rejects(service.client({ apiKey: "fresh-local-key" }).subscribe(channelId), limit);
  assert.equal(writes, 0);
  assert.deepEqual(await service.client({ apiKey: "other-account-key" }).listSubscriptions(), [subscription]);
});

test("sends only one unconditional fallback after an unusable subscription 304", async (t) => {
  let calls = 0;
  const service = await fixture(t, (req, res) => {
    if (req.url !== "/v1/subscriptions") return false;
    assert.equal(req.headers["if-none-match"], undefined);
    if (++calls === 1) send(res, 304);
    else send(res, 503, { code: "SERVICE_UNAVAILABLE" }, { "retry-after": "0" });
  });
  await assert.rejects(service.client().listSubscriptions(), { status: 503, code: "SERVICE_UNAVAILABLE" });
  assert.equal(calls, 2);
});
