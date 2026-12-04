import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { WebSocketServer } from "ws";
import { UtuNotiClient } from "utunoti";

export const channelId = "UC" + "A".repeat(22);
export const sampleTime = "2026-12-03T08:30:00Z";
export const quota = {
  phase: "public_beta",
  window_start: sampleTime,
  reset_at: "2026-12-03T09:00:00Z",
  observed_at: sampleTime,
  limit: 60,
  used: 7,
  remaining: 53,
};
export const subscription = { channel_id: channelId, title: "Example", subscribed_at: sampleTime };
export const identity = { environment_id: "test-environment", account_id: "test-account", notification_stream_id: "stream" };
export const videoList = { channel_id: channelId, items: [] };

export function send(res, status, body, headers = {}) {
  res.writeHead(status, { "content-type": "application/json", ...headers });
  res.end(body === undefined ? "" : JSON.stringify(body));
}

export function cache(maxAge, hardMs = 60_000) {
  return {
    "cache-control": "private, max-age=" + maxAge,
    "utunoti-data-expires-at": new Date(Date.now() + hardMs).toISOString(),
    etag: '"cache-v1"',
  };
}

export function frame(type, cursor, id) {
  const notification = { type, event_id: id, channel_id: channelId, observed_at: sampleTime };
  if (type === "channel.list_changed") notification.list_version = "v2";
  else Object.assign(notification, { video_id: "video-test", published_at: sampleTime });
  return { type: "event", cursor, event: notification };
}

export async function fixture(t, rest, connected, upgrade) {
  const directory = await mkdtemp(join(tmpdir(), "utunoti-node-"));
  const clients = new Set();
  const http = createServer((req, res) => {
    req.resume();
    if (rest(req, res) !== false) return;
    if (req.url === "/v1/me") send(res, 200, identity);
    else if (req.url === "/v1/usage") send(res, 200, quota);
    else if (req.url === "/v1/subscriptions" && req.method === "GET") send(res, 200, { items: [subscription] });
    else send(res, 404, { code: "CHANNEL_NOT_FOUND" });
  });
  const sockets = new WebSocketServer({ noServer: true });
  if (connected) sockets.on("connection", connected);
  if (connected || upgrade) {
    http.on("upgrade", (request, socket, head) => {
      if (upgrade && upgrade(request, socket) !== false) return;
      sockets.handleUpgrade(request, socket, head, (ws) => sockets.emit("connection", ws, request));
    });
  }
  http.listen(0, "127.0.0.1");
  await once(http, "listening");
  const url = "http://127.0.0.1:" + http.address().port;
  t.after(async () => {
    await Promise.all([...clients].map((client) => client.close()));
    for (const socket of sockets.clients) socket.terminate();
    sockets.close();
    await new Promise((resolve) => http.close(resolve));
    await rm(directory, { recursive: true, force: true });
  });
  return {
    url, directory,
    client(options = {}) {
      const client = new UtuNotiClient({ baseUrl: url, apiKey: "local-sdk-key", cacheDir: directory,
        requestsPerSecond: 200, ...options });
      clients.add(client);
      return client;
    },
  };
}
