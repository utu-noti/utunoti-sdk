import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import { cache, channelId, fixture, frame, send, videoList } from "./fixtures.mjs";

function json(ws, body) {
  ws.send(JSON.stringify(body));
}

test("persists handler success before ACK, excludes a concurrent consumer, and invalidates video cache", { timeout: 10_000 }, async (t) => {
  let connections = 0;
  let fetched = 0;
  const resumes = [];
  const acks = [];
  let opened;
  const handling = new Promise((resolve) => { opened = resolve; });
  let finish;
  const held = new Promise((resolve) => { finish = resolve; });
  const controller = new AbortController();
  const done = new Error("watch test finished");
  const service = await fixture(t, (req, res) => {
    if (!req.url.endsWith("/videos")) return false;
    fetched++;
    if (fetched === 2) {
      assert.equal(req.headers["if-none-match"], '"cache-v1"');
      send(res, 304, undefined, cache(60));
      return;
    }
    send(res, 200, videoList, cache(60));
  }, (ws, request) => {
    const current = ++connections;
    assert.equal(request.headers.authorization, "Bearer local-sdk-key");
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw);
      if (msg.type === "resume") {
        resumes.push(msg.cursor);
        json(ws, { type: "ready", cursor: msg.cursor ?? "origin" });
        json(ws, frame("video.published", "a", "first"));
        if (current > 1) json(ws, frame("channel.list_changed", "b", "changed"));
      } else {
        acks.push(msg.cursor);
        if (current === 1) ws.close(1001);
        else if (msg.cursor === "b") controller.abort(done);
      }
    });
  });
  const client = service.client();
  await client.getVideos(channelId);
  const seen = [];
  const watching = assert.rejects(client.watch(async (event) => {
    seen.push(event.event_id);
    opened();
    await held;
  }, { signal: controller.signal }), (error) => error === done);
  await handling;
  const contender = service.client();
  await assert.rejects(contender.watch(() => {}), { code: "STREAM_BUSY" });
  assert.deepEqual(acks, []);
  finish();
  await watching;
  assert.deepEqual(resumes, [null, "a"]);
  assert.deepEqual(acks, ["a", "a", "b"]);
  assert.deepEqual(seen, ["first"]);
  assert.deepEqual(await client.getVideos(channelId), videoList);
  assert.equal(fetched, 2);
});

test("leaves a failed event unacknowledged and resumes from the persisted ready cursor after restart", { timeout: 10_000 }, async (t) => {
  const resumes = [];
  const acks = [];
  const controller = new AbortController();
  const done = new Error("watch test finished");
  const service = await fixture(t, () => false, (ws) => {
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw);
      if (msg.type === "resume") {
        resumes.push(msg.cursor);
        json(ws, { type: "ready", cursor: msg.cursor ?? "initial" });
        json(ws, frame("video.updated", "updated", "same-id"));
      } else {
        acks.push(msg.cursor);
        controller.abort(done);
      }
    });
  });
  const client = service.client();
  await assert.rejects(client.watch(() => { throw new Error("private callback details"); }), { code: "HANDLER_ERROR" });
  assert.deepEqual(acks, []);
  await client.close();

  const next = service.client();
  const seen = [];
  await assert.rejects(next.watch((event) => { seen.push(event.event_id); }, { signal: controller.signal }),
    (error) => error === done);
  assert.deepEqual(resumes, [null, "initial"]);
  assert.deepEqual(seen, ["same-id"]);
  assert.deepEqual(acks, ["updated"]);
});

test("counts WebSocket handshake retries in pacing and follows Retry-After", { timeout: 10_000 }, async (t) => {
  const times = [];
  const controller = new AbortController();
  const done = new Error("watch test finished");
  const service = await fixture(t, (req) => {
    times.push([req.url, performance.now()]);
    return false;
  }, (ws) => {
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw);
      if (msg.type === "resume") {
        json(ws, { type: "ready", cursor: "initial" });
        json(ws, frame("video.updated", "updated", "updated"));
      } else controller.abort(done);
    });
  }, (request, socket) => {
    assert.equal(request.url, "/v1/ws");
    times.push([request.url, performance.now()]);
    if (times.filter(([path]) => path === "/v1/ws").length > 1) return false;
    const body = JSON.stringify({ code: "WS_CONNECTION_LIMIT" });
    socket.end("HTTP/1.1 403 Forbidden\r\nRetry-After: 1\r\nContent-Type: application/json\r\nContent-Length: " +
      Buffer.byteLength(body) + "\r\nConnection: close\r\n\r\n" + body);
  });
  await assert.rejects(service.client({ requestsPerSecond: 4 }).watch(() => {}, { signal: controller.signal }),
    (error) => error === done);
  assert.deepEqual(times.map(([path]) => path), ["/v1/me", "/v1/ws", "/v1/ws"]);
  assert.ok(times[1][1] - times[0][1] >= 235, JSON.stringify(times));
  assert.ok(times[2][1] - times[1][1] >= 980, JSON.stringify(times));
});

test("blocks a WebSocket upgrade redirect before sending authorization to a second origin", { timeout: 10_000 }, async (t) => {
  let leaked = 0;
  const target = await fixture(t, () => {
    leaked++;
    return false;
  }, undefined, (_req, socket) => {
    leaked++;
    socket.destroy();
  });
  const source = await fixture(t, () => false, undefined, (_request, socket) => {
    socket.end("HTTP/1.1 307 Temporary Redirect\r\nLocation: " +
      target.url.replace(/^http:/, "ws:") + "/v1/ws\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
  });
  await assert.rejects(source.client().watch(() => {}), { code: "REDIRECT_BLOCKED", status: 307 });
  await delay(50);
  assert.equal(leaked, 0);
});

test("stops an in-progress handler when the WebSocket explicitly rejects the key", { timeout: 10_000 }, async (t) => {
  let wsForRevocation;
  const service = await fixture(t, () => false, (ws) => {
    wsForRevocation = ws;
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw);
      assert.equal(msg.type, "resume");
      json(ws, { type: "ready", cursor: "origin" });
      json(ws, frame("video.published", "event-cursor", "published"));
    });
  });
  const client = service.client();
  let deliveredSignal;
  await assert.rejects(client.watch((_event, signal) => {
    deliveredSignal = signal;
    wsForRevocation.close(1008, "API key is no longer authorized");
    return new Promise(() => {});
  }), { code: "INVALID_API_KEY", status: 401 });
  assert.equal(deliveredSignal.aborted, true);
});

test("retains a list change received during a request even when the cache is at capacity", { timeout: 10_000 }, async (t) => {
  let receiveList;
  const request = new Promise((resolve) => { receiveList = resolve; });
  let receiveSocket;
  const joined = new Promise((resolve) => { receiveSocket = resolve; });
  let firstReply;
  let hits = 0;
  const controller = new AbortController();
  const done = new Error("watch test finished");
  const otherChannel = "UC" + "B".repeat(22);
  const service = await fixture(t, (req, res) => {
    if (req.url.endsWith("/" + otherChannel + "/videos")) {
      send(res, 200, { ...videoList, channel_id: otherChannel }, cache(60));
      return;
    }
    if (!req.url.endsWith("/videos")) return false;
    hits++;
    if (hits === 1) {
      firstReply = res;
      receiveList();
    } else {
      assert.equal(req.headers["if-none-match"], '"cache-v1"');
      send(res, 304, undefined, cache(60));
    }
  }, (ws) => {
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw);
      if (msg.type === "resume") {
        json(ws, { type: "ready", cursor: "origin" });
        receiveSocket(ws);
      } else {
        assert.equal(msg.cursor, "list-change");
        controller.abort(done);
      }
    });
  });
  const client = service.client({ cacheEntries: 1 });
  await client.getVideos(otherChannel);
  const watching = assert.rejects(client.watch(() => assert.fail("Internal invalidation called the handler"),
    { signal: controller.signal }), (error) => error === done);
  const ws = await joined;
  const pending = client.getVideos(channelId);
  await request;
  json(ws, frame("channel.list_changed", "list-change", "notice"));
  await watching;
  send(firstReply, 200, videoList, cache(60));
  await pending;
  assert.deepEqual(await client.getVideos(channelId), videoList);
  assert.equal(hits, 2);
});

test("resumes and ACKs notifications during an active REST cooldown", { timeout: 10_000 }, async (t) => {
  const resumes = [];
  const acks = [];
  const events = [];
  const retry_at = new Date(Date.now() + 55_000).toISOString();
  const controller = new AbortController();
  const done = new Error("watch test finished");
  const service = await fixture(t, (req, res) => {
    if (req.url !== "/v1/usage") return false;
    send(res, 403, { code: "LIST_RATE_LIMIT", retry_at, rate_limit_scope: "account_minute" });
  }, (ws) => {
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw);
      if (msg.type === "resume") {
        resumes.push(msg.cursor);
        json(ws, { type: "ready", cursor: msg.cursor ?? "start" });
        json(ws, frame("video.published", "event-1", "publish-1"));
        if (resumes.length === 2) json(ws, frame("video.updated", "event-2", "update-2"));
      } else {
        acks.push(msg.cursor);
        if (resumes.length === 1) ws.close(1001);
        else if (msg.cursor === "event-2") controller.abort(done);
      }
    });
  });
  const client = service.client();
  await assert.rejects(client.getAccountQuota(), { code: "LIST_RATE_LIMIT", rate_limit_scope: "account_minute" });
  await assert.rejects(client.watch((event) => events.push(event.event_id), { signal: controller.signal }),
    (error) => error === done);
  assert.deepEqual(resumes, [null, "event-1"]);
  assert.deepEqual(acks, ["event-1", "event-1", "event-2"]);
  assert.deepEqual(events, ["publish-1", "update-2"]);
  assert.ok(Date.now() < Date.parse(retry_at));
});

test("keeps the rebuild cursor and completed snapshots across a minute-rate retry", { timeout: 10_000 }, async (t) => {
  t.mock.method(Math, "random", () => 0);
  const second = "UC" + "B".repeat(22);
  const resumes = [];
  const acks = [];
  const fetched = [];
  let subscriptionCalls = 0;
  let limitedUntil;
  let rebuildingSocket;
  const controller = new AbortController();
  const done = new Error("watch test finished");
  const service = await fixture(t, (req, res) => {
    if (req.url === "/v1/subscriptions") {
      subscriptionCalls++;
      return send(res, 200, { items: [channelId, second].map((channel_id) =>
        ({ channel_id, title: channel_id, subscribed_at: "2026-12-03T08:30:00Z" })) });
    }
    if (!req.url.endsWith("/videos")) return false;
    const channel_id = req.url.split("/")[3];
    fetched.push(channel_id);
    if (channel_id === second) {
      if (limitedUntil === undefined) {
        return setTimeout(() => {
          limitedUntil = Date.now() + 1000;
          send(res, 403, { code: "LIST_RATE_LIMIT", rate_limit_scope: "account_minute",
            retry_at: new Date(limitedUntil).toISOString() });
          rebuildingSocket.ping("during-minute-wait");
        }, 100);
      }
      assert.ok(Date.now() >= limitedUntil);
    }
    send(res, 200, { channel_id, items: [] }, cache(60));
  }, (ws) => {
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw);
      if (msg.type === "resume") {
        resumes.push(msg.cursor);
        if (resumes.length === 1) {
          json(ws, { type: "resume_unavailable" });
          return;
        }
        if (resumes.length === 2) {
          rebuildingSocket = ws;
          ws.once("pong", (payload) => {
            assert.equal(payload.toString(), "during-minute-wait");
            ws.close(1001);
          });
        } else assert.ok(Date.now() < limitedUntil);
        json(ws, { type: "ready", cursor: "rebuild" });
        json(ws, frame("video.published", "buffered", "publish"));
        json(ws, frame("video.published", "duplicate", "publish"));
      } else {
        acks.push(msg.cursor);
        if (msg.cursor === "duplicate") controller.abort(done);
      }
    });
  });
  const client = service.client();
  const seen = [];
  await assert.rejects(client.watch((event) => seen.push(event.event_id), { signal: controller.signal }),
    (error) => error === done);
  assert.deepEqual(resumes, [null, null, "rebuild"]);
  assert.deepEqual(fetched, [channelId, second, second]);
  assert.equal(subscriptionCalls, 1);
  assert.deepEqual(acks, ["buffered", "duplicate"]);
  assert.deepEqual(seen, ["publish"]);
});
