import { UtuNotiClient, UtuNotiError } from "utunoti";

const input = process.argv[2];
if (!input) {
  console.error("Usage: node examples/query.mjs CHANNEL_ID_OR_HANDLE");
  process.exitCode = 2;
} else {
  const client = new UtuNotiClient();
  try {
    const channel = await client.resolveChannel(input);
    const quota = await client.getAccountQuota();
    const result = await client.getVideos(channel.channel_id);
    console.log(JSON.stringify({ channel, quota, result }, null, 2));
  } catch (error) {
    if (!(error instanceof UtuNotiError)) throw error;
    console.error(JSON.stringify({ code: error.code, status: error.status, retry_at: error.retry_at,
      registration_url: error.registration_url }));
    process.exitCode = 1;
  } finally {
    await client.close();
  }
}
