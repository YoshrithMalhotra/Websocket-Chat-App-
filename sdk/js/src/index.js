// StreamForge SDK for Node.js 18+. No dependencies.
//
//   import { StreamForge } from "streamforge";
//   const sf = new StreamForge();            // STREAMFORGE_URL, STREAMFORGE_API_KEY
//   await sf.queue("emails").publish({ to: "ana@example.com" });
//   sf.queue("emails").consume(async (msg) => sendEmail(msg.body), { concurrency: 5 });

export const VERSION = "0.1.0";
export const DEFAULT_BASE_URL = "http://localhost:8080";

const env = (k) => (typeof process !== "undefined" ? process.env?.[k] : undefined);
const sleep = (ms, signal) =>
  new Promise((resolve) => {
    const t = setTimeout(resolve, ms);
    signal?.addEventListener("abort", () => { clearTimeout(t); resolve(); }, { once: true });
  });

/** An error response from StreamForge. */
export class StreamForgeError extends Error {
  constructor(status, code, message) {
    super(message);
    this.name = "StreamForgeError";
    this.status = status;
    this.code = code;
  }
}

export class StreamForge {
  /**
   * @param {object} [options]
   * @param {string} [options.apiKey]   defaults to STREAMFORGE_API_KEY
   * @param {string} [options.baseUrl]  defaults to STREAMFORGE_URL, then http://localhost:8080
   * @param {number} [options.maxRetries] retries after network errors, 429 and 5xx (default 3)
   * @param {typeof fetch} [options.fetch]
   */
  constructor(options = {}) {
    this.apiKey = options.apiKey ?? env("STREAMFORGE_API_KEY");
    if (!this.apiKey) throw new Error("streamforge: no API key; pass { apiKey } or set STREAMFORGE_API_KEY");
    this.baseUrl = (options.baseUrl ?? env("STREAMFORGE_URL") ?? DEFAULT_BASE_URL).replace(/\/+$/, "");
    this.maxRetries = options.maxRetries ?? 3;
    this._fetch = options.fetch ?? globalThis.fetch;
  }

  async _request(method, path, body, { signal } = {}) {
    let lastErr;
    for (let attempt = 0; attempt <= this.maxRetries; attempt++) {
      if (attempt > 0) {
        await sleep(100 * 2 ** attempt + Math.random() * 100, signal);
        if (signal?.aborted) throw signal.reason ?? new Error("aborted");
      }
      let res;
      try {
        res = await this._fetch(this.baseUrl + path, {
          method,
          signal,
          headers: {
            Authorization: `Bearer ${this.apiKey}`,
            "Content-Type": "application/json",
            "User-Agent": `streamforge-js/${VERSION}`,
          },
          body: body === undefined ? undefined : JSON.stringify(body),
        });
      } catch (err) {
        if (signal?.aborted) throw err;
        lastErr = err;
        continue;
      }
      if (res.status === 204) return null;
      const text = await res.text();
      const data = text ? JSON.parse(text) : null;
      if (res.ok) return data;
      const e = data?.error ?? {};
      lastErr = new StreamForgeError(res.status, e.code ?? "http_error", e.message ?? `HTTP ${res.status}`);
      if (res.status !== 429 && res.status < 500) throw lastErr;
    }
    throw lastErr;
  }

  /**
   * Create a queue. Durations are in seconds. A dead-letter queue named
   * "<name>-dlq" is created too unless deadLetter is false or deadLetterQueue names another.
   */
  async createQueue({ name, visibilityTimeout, maxAttempts, retryDelay, retention, deadLetter, deadLetterQueue }) {
    return queueInfo(
      await this._request("POST", "/v1/queues", {
        name,
        visibility_timeout_seconds: visibilityTimeout,
        max_attempts: maxAttempts,
        retry_delay_seconds: retryDelay,
        retention_seconds: retention,
        dead_letter: deadLetter,
        dead_letter_queue: deadLetterQueue,
      }),
    );
  }

  async listQueues() {
    const out = await this._request("GET", "/v1/queues");
    return out.queues.map(queueInfo);
  }

  async deleteQueue(name) {
    await this._request("DELETE", `/v1/queues/${encodeURIComponent(name)}`);
  }

  async usage() {
    return this._request("GET", "/v1/usage");
  }

  /** A handle on a queue. Does not contact the server. */
  queue(name) {
    return new Queue(this, name);
  }
}

function queueInfo(q) {
  return {
    id: q.id,
    name: q.name,
    visibilityTimeout: q.visibility_timeout_seconds,
    maxAttempts: q.max_attempts,
    retryDelay: q.retry_delay_seconds,
    retention: q.retention_seconds,
    deadLetterQueue: q.dead_letter_queue,
    isDeadLetter: q.is_dead_letter,
    createdAt: new Date(q.created_at),
    depth: { available: q.depth.available, inFlight: q.depth.in_flight, delayed: q.depth.delayed, total: q.depth.total },
  };
}

export class Queue {
  constructor(client, name) {
    this.client = client;
    this.name = name;
  }

  _path(suffix = "") {
    return `/v1/queues/${encodeURIComponent(this.name)}${suffix}`;
  }

  async info() {
    return queueInfo(await this.client._request("GET", this._path()));
  }

  /**
   * Publish one message. body is any JSON-serializable value.
   * @returns {Promise<{id: string, availableAt: Date}>}
   */
  async publish(body, { attributes, delaySeconds } = {}) {
    const [out] = await this.publishBatch([{ body, attributes, delaySeconds }]);
    return out;
  }

  /** Publish up to 100 messages atomically: all are stored or none. */
  async publishBatch(messages) {
    const out = await this.client._request("POST", this._path("/messages"), {
      messages: messages.map((m) => ({ body: m.body, attributes: m.attributes, delay_seconds: m.delaySeconds })),
    });
    return out.messages.map((m) => ({ id: m.id, availableAt: new Date(m.available_at) }));
  }

  /**
   * Lease messages. Each must be acknowledged with msg.ack() before its
   * visibility timeout passes, or it will be delivered again.
   */
  async receive({ maxMessages = 1, waitSeconds = 0, visibilityTimeout, signal } = {}) {
    const out = await this.client._request(
      "POST",
      this._path("/receive"),
      { max_messages: maxMessages, wait_seconds: waitSeconds, visibility_timeout_seconds: visibilityTimeout },
      { signal },
    );
    const receivedAt = Date.now();
    return out.messages.map((m) => new Message(this, m, receivedAt));
  }

  /** Delete every message on the queue. */
  async purge() {
    return (await this.client._request("POST", this._path("/purge"), {})).deleted;
  }

  /** Move this dead-letter queue's messages back to the queues they failed on. */
  async redrive() {
    return (await this.client._request("POST", this._path("/redrive"), {})).moved;
  }

  /**
   * Process messages until stopped. The handler's return acknowledges the
   * message; a throw retries it with the queue's backoff and dead-letters it
   * after its last attempt. While a handler runs, its message's visibility
   * timeout is extended so long jobs are not delivered twice.
   *
   * @param {(msg: Message) => Promise<unknown>} handler
   * @param {{concurrency?: number, autoExtend?: boolean, signal?: AbortSignal, onError?: (err: Error) => void}} [options]
   * @returns {{ stop: () => Promise<void>, done: Promise<void> }}
   */
  consume(handler, { concurrency = 1, autoExtend = true, signal, onError } = {}) {
    const controller = new AbortController();
    if (signal) {
      if (signal.aborted) controller.abort();
      else signal.addEventListener("abort", () => controller.abort(), { once: true });
    }
    const report = onError ?? ((err) => console.error("[streamforge]", err.message));
    let fatal;

    const worker = async () => {
      let backoff = 1000;
      while (!controller.signal.aborted) {
        let msgs;
        try {
          msgs = await this.receive({ maxMessages: 1, waitSeconds: 20, signal: controller.signal });
          backoff = 1000;
        } catch (err) {
          if (controller.signal.aborted) return;
          if (err instanceof StreamForgeError && [401, 403, 404].includes(err.status)) {
            fatal = err;
            controller.abort();
            return;
          }
          report(err);
          await sleep(backoff, controller.signal);
          backoff = Math.min(backoff * 2, 30000);
          continue;
        }
        for (const msg of msgs) await this._process(msg, handler, autoExtend, report);
      }
    };

    const done = Promise.all(Array.from({ length: concurrency }, worker)).then(() => {
      if (fatal) throw fatal;
    });
    return {
      done,
      stop: async () => {
        controller.abort();
        await done.catch(() => {});
      },
    };
  }

  async _process(msg, handler, autoExtend, report) {
    let timer;
    const lease = msg.visibleUntil.getTime() - msg._receivedAt;
    if (autoExtend && lease > 2000) {
      timer = setInterval(() => {
        msg.extend(Math.ceil(lease / 1000)).catch((err) => report(err));
      }, lease / 2);
    }
    let failure;
    try {
      await handler(msg);
    } catch (err) {
      failure = err instanceof Error ? err : new Error(String(err));
    } finally {
      clearInterval(timer);
    }
    try {
      if (failure) await msg.nack(failure);
      else await msg.ack();
    } catch (err) {
      report(err);
    }
  }
}

export class Message {
  constructor(queue, m, receivedAt) {
    this.queue = queue;
    this.id = m.id;
    this.body = m.body;
    this.attributes = m.attributes ?? {};
    this.attempt = m.attempt;
    this.receipt = m.receipt;
    this.enqueuedAt = new Date(m.enqueued_at);
    this.visibleUntil = new Date(m.visible_until);
    this._receivedAt = receivedAt;
  }

  /** Acknowledge the message, deleting it. */
  async ack() {
    const out = await this.queue.client._request("POST", this.queue._path("/ack"), { receipt: this.receipt });
    if (!out.acked) throw new StreamForgeError(404, "not_found", "receipt expired: the message was already acknowledged or re-delivered");
  }

  /**
   * Report that processing failed. The message is retried after delaySeconds,
   * or the queue's backoff, or dead-lettered after its last attempt.
   * @returns {Promise<{status: "retrying" | "dead_lettered" | "discarded", retryAt?: Date}>}
   */
  async nack(error, { delaySeconds } = {}) {
    const out = await this.queue.client._request("POST", this.queue._path("/nack"), {
      receipt: this.receipt,
      error: error ? String(error.message ?? error) : undefined,
      delay_seconds: delaySeconds,
    });
    return { status: out.status, retryAt: out.retry_at ? new Date(out.retry_at) : undefined };
  }

  /** Keep the message hidden for `seconds` more, counted from now. */
  async extend(seconds) {
    const out = await this.queue.client._request("POST", this.queue._path("/extend"), {
      receipt: this.receipt,
      visibility_timeout_seconds: Math.max(1, Math.round(seconds)),
    });
    this.visibleUntil = new Date(out.visible_until);
  }
}
