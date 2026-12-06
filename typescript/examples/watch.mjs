import { UtuNotiClient, UtuNotiError } from "utunoti";

const controller = new AbortController();
const interrupt = () => controller.abort();
process.once("SIGINT", interrupt);

const publishedOnly = process.argv.includes("--published-only");
const selection = publishedOnly ? { eventTypes: ["video.published"], consumerId: "example" } : {};
const client = new UtuNotiClient();
try {
  await client.watch((event, signal) => {
    signal.throwIfAborted();
    return new Promise((resolve, reject) => {
      process.stdout.write(JSON.stringify(event) + "\n", (error) => {
        if (error) reject(error);
        else resolve();
      });
    });
  }, { signal: controller.signal, ...selection });
} catch (error) {
  if (!controller.signal.aborted) {
    if (!(error instanceof UtuNotiError)) throw error;
    console.error(JSON.stringify({ code: error.code, status: error.status, retry_at: error.retry_at,
      registration_url: error.registration_url }));
    process.exitCode = 1;
  }
} finally {
  process.removeListener("SIGINT", interrupt);
  await client.close();
}
