import { parentPort, workerData } from "node:worker_threads";
import { StateDatabase } from "./database.js";
import { UtuNotiError } from "./errors.js";

const db = new StateDatabase(workerData.directory, workerData.capacity);
const port = parentPort!;
port.on("message", ({ id, method, args }: { id: number; method: keyof StateDatabase; args: never[] }) => {
  try {
    const value = (db[method] as (...values: never[]) => unknown)(...args);
    port.postMessage({ id, value });
  } catch (error) {
    const code = error instanceof UtuNotiError ? error.code : "STORAGE_ERROR";
    port.postMessage({ id, code });
  }
});
