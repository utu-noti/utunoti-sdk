import assert from "node:assert/strict";
import test from "node:test";
import { cache, channelId, fixture, frame, sampleTime, send, videoList } from "./fixtures.mjs";

function requestBody(req, handler) {
  let raw = "";
  req.setEncoding("utf8");
  req.on("data", (chunk) => { raw += chunk; });
  req.on("end", () => handler(JSON.parse(raw)));
}

test("filters callback types after activation, advances skipped frames, and replays a failed callback", { timeout: 10_000 }, async (t) => {
  const selections = [];
  const resumes = [];
  const acks = [];
  const handled = [];
  const fetches = [];
  const first = new AbortController();
  const last = new AbortController();
  const done = new Error("watch test finished");
  const service = await fixture(t, (req, res) => {
    if (req.url === "/v1/events/consumer") {
      assert.equal(req.method, "PUT");
      assert.equal(req.headers.authorization, "Bearer local-sdk-key");
      requestBody(req, ({ consumer_id, event_types }) => {
        assert.equal(consumer_id, "workers");
        selections.push(event_types);
        const enabled_after = { "video.published": "9007199254740990" };
        if (event_types.includes("video.updated")) enabled_after["video.updated"] = "9007199254740992";
        send(res, 200, { consumer_id, enabled_after, resume_cursor: "c0" });
      });
    } else if (req.url.endsWith("/videos")) {
      fetches.push(req.headers["if-none-match"]);
      if (fetches.length === 1) send(res, 200, videoList, cache(60));
      else send(res, 304, undefined, cache(60));
    } else return false;
  }, (ws) => {
    const publish = (cursor, kind, id, sequence) => {
      ws.send(JSON.stringify({ ...frame(kind, cursor, id), sequence }));
    };
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw);
      if (msg.type === "resume") {
        resumes.push(msg.cursor);
        ws.send(JSON.stringify({ type: "ready", cursor: msg.cursor }));
        if (resumes.length === 1) {
          publish("c1", "video.updated", "disabled", "9007199254740991");
          publish("c2", "channel.list_changed", "list", "9007199254740992");
          publish("c3", "video.published", "publication", "9007199254740993");
        } else if (resumes.length === 2) {
          publish("c4", "video.updated", "at-boundary", "9007199254740992");
          publish("c5", "video.updated", "update", "9007199254740993");
        } else {
          publish("c5", "video.updated", "update", "9007199254740993");
        }
      } else {
        assert.equal(msg.type, "ack");
        acks.push(msg.cursor);
        if (msg.cursor === "c3") first.abort(done);
        if (msg.cursor === "c5") last.abort(done);
      }
    });
  });
  const consumerId = "workers";
  const both = ["video.published", "video.updated"];
  const client = service.client();
  await client.getVideos(channelId);
  const handler = (event) => { handled.push(event.event_id); };
  await assert.rejects(client.watch(handler, {
    consumerId, eventTypes: ["video.published"], signal: first.signal,
  }), (error) => error === done);
  await client.getVideos(channelId);
  await assert.rejects(client.watch((event) => {
    handler(event);
    throw new Error("handler interrupted");
  }, { consumerId, eventTypes: both }), { code: "HANDLER_ERROR" });
  await client.close();

  const next = service.client();
  await assert.rejects(next.watch(handler, { consumerId, eventTypes: both, signal: last.signal }),
    (error) => error === done);
  assert.deepEqual(resumes, ["c0", "c3", "c4"]);
  assert.deepEqual(acks, ["c1", "c2", "c3", "c4", "c5"]);
  assert.deepEqual(handled, ["publication", "update", "update"]);
  assert.deepEqual(selections, [["video.published"], both, both]);
  assert.deepEqual(fetches, [undefined, '"cache-v1"']);
});

test("reads signed recovery pages without confirming and retries explicit ACKs", { timeout: 10_000 }, async (t) => {
  const calls = [];
  const firstEvent = frame("video.published", "unused", "retained-publish").event;
  const lastEvent = frame("video.updated", "unused", "retained-update").event;
  const gap = { reason: "history_unavailable", available_since: sampleTime };
  const service = await fixture(t, (req, res) => {
    if (!req.url.startsWith("/v1/events/")) return false;
    assert.equal(req.method, "POST");
    assert.equal(req.headers.authorization, "Bearer local-sdk-key");
    requestBody(req, (body) => {
      calls.push([req.url, body]);
      if (req.url === "/v1/events/ack") {
        if (body.consumer_id === "workers") send(res, 200, { confirmed: true });
        else send(res, 400, { code: "INVALID_EVENT_CURSOR" });
        return;
      }
      const later = body.cursor === "signed-1";
      send(res, 200, {
        events: [later ? lastEvent : firstEvent], next_cursor: later ? "signed-2" : "signed-1",
        has_more: !later, gap: later ? null : gap,
      });
    });
  });

  const consumerId = "workers";
  const eventTypes = ["video.published", "video.updated"];
  const options = { consumerId, eventTypes, limit: 1 };
  const first = service.client();
  const page = await first.pullEvents(options);
  assert.deepEqual(page, { events: [firstEvent], next_cursor: "signed-1", has_more: true, gap });
  await first.close();

  const next = service.client();
  assert.deepEqual(await next.pullEvents(options), page);
  await assert.rejects(next.ackEvents(page.next_cursor, { consumerId: "other" }), { code: "INVALID_EVENT_CURSOR" });
  await next.ackEvents(page.next_cursor, { consumerId });
  await next.ackEvents(page.next_cursor, { consumerId });
  const last = await next.pullEvents({ consumerId, cursor: page.next_cursor });
  assert.deepEqual(last, { events: [lastEvent], next_cursor: "signed-2", has_more: false, gap: null });
  await next.ackEvents(last.next_cursor, { consumerId });
  await assert.rejects(next.pullEvents({ limit: 101 }), { code: "INVALID_ARGUMENT" });
  assert.deepEqual(calls, [
    ["/v1/events/pull", { consumer_id: consumerId, event_types: eventTypes, limit: 1 }],
    ["/v1/events/pull", { consumer_id: consumerId, event_types: eventTypes, limit: 1 }],
    ["/v1/events/ack", { consumer_id: "other", cursor: "signed-1" }],
    ["/v1/events/ack", { consumer_id: consumerId, cursor: "signed-1" }],
    ["/v1/events/ack", { consumer_id: consumerId, cursor: "signed-1" }],
    ["/v1/events/pull", { consumer_id: consumerId, cursor: "signed-1" }],
    ["/v1/events/ack", { consumer_id: consumerId, cursor: "signed-2" }],
  ]);
});
