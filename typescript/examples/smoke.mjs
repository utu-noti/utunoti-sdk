import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { UtuNotiClient } from "utunoti";

const { UTUNOTI_BASE_URL, UTUNOTI_API_KEY, UTUNOTI_CACHE_DIR, UTUNOTI_SMOKE_CHANNEL, UTUNOTI_SMOKE_NOTIFY } = process.env;
if (!UTUNOTI_BASE_URL || !UTUNOTI_API_KEY || !UTUNOTI_SMOKE_CHANNEL || !UTUNOTI_CACHE_DIR) {
  throw new Error("Set UTUNOTI_BASE_URL, UTUNOTI_API_KEY, UTUNOTI_SMOKE_CHANNEL and UTUNOTI_CACHE_DIR.");
}
const client = new UtuNotiClient();
let temporaryChannel;

async function checkSubscriptionContract() {
  assert.deepEqual(await client.listSubscriptions(), []);
  assert.deepEqual(await client.listSubscriptions(), []);
  assert.deepEqual((await client.listSubscriptions()).map(({ channel_id }) => channel_id), [UTUNOTI_SMOKE_CHANNEL]);
  let retry;
  for (let attempt = 0; attempt < 2; attempt += 1) {
    await assert.rejects(client.listSubscriptions(), (error) => {
      assert.equal(error.status, 403);
      assert.equal(error.code, "LIST_RATE_LIMIT");
      assert.ok(Date.parse(error.retry_at) > Date.now());
      if (retry !== undefined) assert.equal(error.retry_at, retry);
      retry = error.retry_at;
      return true;
    });
  }
}

try {
  if (process.env.UTUNOTI_SMOKE_SUBSCRIPTION_CONTRACT === "1") {
    await checkSubscriptionContract();
  } else {
    await checkOriginalSmoke();
  }
} finally {
  try {
    if (temporaryChannel) await client.unsubscribe(temporaryChannel);
  } finally {
    await client.close();
  }
}

async function checkOriginalSmoke() {
  const identity = await client.me();
  assert.ok(identity.environment_id && identity.account_id && identity.notification_stream_id);
  const before = await client.getAccountQuota();
  const channel = await client.resolveChannel(UTUNOTI_SMOKE_CHANNEL);
  const prior = await client.listSubscriptions();
  if (!prior.some((item) => item.channel_id === channel.channel_id)) temporaryChannel = channel.channel_id;
  assert.equal((await client.subscribe(channel.channel_id)).channel_id, channel.channel_id);

  const reads = process.env.UTUNOTI_SMOKE_REAL_CORE === "1" ? 2 : 7;
  const lists = await Promise.all(Array.from({ length: reads }, () => client.listSubscriptions()));
  for (const list of lists) assert.ok(list.some((item) => item.channel_id === channel.channel_id));

  const until = performance.now() + 60_000;
  let videos;
  while (performance.now() < until) {
    videos = await client.getVideos(channel.channel_id);
    if (!("code" in videos)) break;
    const wait = Math.max(0, Date.parse(videos.retry_at) - Date.now());
    if (performance.now() + wait >= until) break;
    await delay(wait);
  }
  assert.ok(videos && "items" in videos && videos.channel_id === channel.channel_id);

  if (UTUNOTI_SMOKE_NOTIFY === "1") {
    const controller = new AbortController();
    const processed = [];
    let grace;
    const timeout = setTimeout(() => controller.abort(new Error("Timed out waiting for smoke notifications.")), 20_000);
    const done = new Error("Smoke notifications received.");
    try {
      await client.watch((event) => {
        processed.push(event.event_id);
        if (processed.length === 2) grace = setTimeout(() => controller.abort(done), 250);
      }, { signal: controller.signal });
    } catch (error) {
      if (error !== done) throw error;
    } finally {
      clearTimeout(grace);
      clearTimeout(timeout);
    }
    assert.deepEqual(processed, ["smoke-publish", "smoke-update"]);
    console.log("Notification resume and dedup passed.");
  }

  const after = await client.getAccountQuota();
  for (const quota of [before, after]) {
    for (const key of ["phase", "window_start", "reset_at", "observed_at", "limit", "used", "remaining"]) {
      assert.ok(Object.hasOwn(quota, key));
    }
  }
  const changedThroughNewWindow = before.window_start !== after.window_start;
  if (!changedThroughNewWindow) assert.ok(after.used >= before.used);
  console.log("utu-noti SDK smoke passed for " + channel.channel_id + ".");
}
