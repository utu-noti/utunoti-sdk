import { Worker } from "node:worker_threads";
import type { StateDatabase } from "./database.js";
import { UtuNotiError } from "./errors.js";

export class Storage {
  #worker?: Worker;
  #id = 0;
  #closed = false;
  #close?: Promise<void>;
  #requests = new Map<number, { resolve: (value: never) => void; reject: (error: UtuNotiError) => void }>();

  constructor(private directory: string, private capacity: number) {}

  #start(): Worker {
    const worker = new Worker(new URL("./storage-worker.js", import.meta.url), {
      workerData: { directory: this.directory, capacity: this.capacity },
      execArgv: [],
    });
    worker.on("message", ({ id, value, code }: { id: number; value: never; code?: string }) => {
      const request = this.#requests.get(id);
      this.#requests.delete(id);
      if (code) request?.reject(new UtuNotiError(code));
      else request?.resolve(value);
      if (!this.#requests.size) worker.unref();
    });
    const fail = () => {
      if (this.#worker !== worker) return;
      this.#worker = undefined;
      for (const request of this.#requests.values()) request.reject(new UtuNotiError("STORAGE_ERROR"));
      this.#requests.clear();
    };
    worker.on("error", fail);
    worker.on("exit", fail);
    this.#worker = worker;
    return worker;
  }

  #send<M extends keyof StateDatabase>(
    worker: Worker, method: M, args: Parameters<StateDatabase[M]>,
  ): Promise<ReturnType<StateDatabase[M]>> {
    return new Promise((resolve, reject) => {
      const id = this.#id++;
      this.#requests.set(id, { resolve, reject });
      worker.ref();
      try {
        worker.postMessage({ id, method, args });
      } catch {
        this.#requests.delete(id);
        if (!this.#requests.size) worker.unref();
        reject(new UtuNotiError("STORAGE_ERROR"));
      }
    });
  }

  call<M extends keyof StateDatabase>(
    method: M, ...args: Parameters<StateDatabase[M]>
  ): Promise<ReturnType<StateDatabase[M]>> {
    if (this.#closed) return Promise.reject(new UtuNotiError("CLIENT_CLOSED"));
    return this.#send(this.#worker ?? this.#start(), method, args);
  }

  close(): Promise<void> {
    if (this.#close) return this.#close;
    this.#closed = true;
    const worker = this.#worker;
    this.#close = (async () => {
      if (!worker) return;
      try {
        await this.#send(worker, "close", []);
      } finally {
        await worker.terminate();
      }
    })();
    return this.#close;
  }
}
