// Integration tests: start a real StreamForge server and drive it with the SDK.
// Uses STREAMFORGE_BIN if set, otherwise builds the server with `go build`.
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { createServer } from "node:net";
import { StreamForge, StreamForgeError } from "../src/index.js";

const repo = join(dirname(fileURLToPath(import.meta.url)), "../../..");
let dir, server, baseUrl, apiKey;

const freePort = () =>
  new Promise((resolve) => {
    const s = createServer().listen(0, "127.0.0.1", () => {
      const { port } = s.address();
      s.close(() => resolve(port));
    });
  });

before(async () => {
  dir = mkdtempSync(join(tmpdir(), "sf-js-"));
  let bin = process.env.STREAMFORGE_BIN;
  if (!bin) {
    bin = join(dir, "streamforge");
    execFileSync("go", ["build", "-o", bin, "./cmd/streamforge"], { cwd: repo, stdio: "inherit" });
  }
  const port = await freePort();
  baseUrl = `http://127.0.0.1:${port}`;
  server = spawn(bin, ["serve"], {
    env: { ...process.env, STREAMFORGE_ADDR: `127.0.0.1:${port}`, STREAMFORGE_DB: join(dir, "test.db") },
    stdio: "ignore",
  });
  for (let i = 0; i < 100; i++) {
    try {
      if ((await fetch(baseUrl + "/healthz")).ok) break;
    } catch {}
    await new Promise((r) => setTimeout(r, 100));
  }
  // Sign up through the dashboard API and create a key, as a user would.
  const signup = await fetch(baseUrl + "/v1/auth/signup", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email: "js@example.com", password: "correct horse battery" }),
  });
  assert.equal(signup.status, 201);
  const cookie = signup.headers.get("set-cookie").split(";")[0];
  const key = await fetch(baseUrl + "/v1/keys", {
    method: "POST",
    headers: { "Content-Type": "application/json", Cookie: cookie, "X-StreamForge-Client": "test" },
    body: JSON.stringify({ name: "js tests" }),
  });
  apiKey = (await key.json()).secret;
});

after(() => {
  server?.kill();
  rmSync(dir, { recursive: true, force: true });
});

const client = () => new StreamForge({ apiKey, baseUrl, maxRetries: 0 });

test("publish, receive, ack and nack", async () => {
  const sf = client();
  const info = await sf.createQueue({ name: "orders", maxAttempts: 2, retryDelay: 1 });
  assert.equal(info.deadLetterQueue, "orders-dlq");
  const orders = sf.queue("orders");

  const { id } = await orders.publish({ order: 1 }, { attributes: { source: "web" } });
  await orders.publishBatch([{ body: { order: 2 } }, { body: "plain string" }]);

  const msgs = await orders.receive({ maxMessages: 10 });
  assert.equal(msgs.length, 3);
  assert.equal(msgs[0].id, id);
  assert.deepEqual(msgs[0].body, { order: 1 });
  assert.equal(msgs[0].attributes.source, "web");
  assert.equal(msgs[0].attempt, 1);
  assert.equal(msgs[2].body, "plain string");

  await msgs[0].ack();
  await assert.rejects(msgs[0].ack(), (e) => e instanceof StreamForgeError && e.status === 404);

  const r1 = await msgs[1].nack(new Error("boom"));
  assert.equal(r1.status, "retrying");
  assert.ok(r1.retryAt instanceof Date);
  const r2 = await msgs[2].nack(new Error("bad"), { delaySeconds: 0 });
  assert.equal(r2.status, "retrying");

  const again = await orders.receive({ maxMessages: 10, waitSeconds: 1 });
  assert.equal(again.length, 1);
  assert.equal(again[0].attempt, 2);
  assert.equal((await again[0].nack(new Error("still bad"))).status, "dead_lettered");

  const dlq = await sf.queue("orders-dlq").info();
  assert.equal(dlq.depth.total, 1);
  assert.equal(await sf.queue("orders-dlq").redrive(), 1);
  assert.equal(await orders.purge(), 2);
});

test("consume acknowledges, retries and extends", async () => {
  const sf = client();
  await sf.createQueue({ name: "jobs", visibilityTimeout: 3, retryDelay: 1, maxAttempts: 3 });
  const jobs = sf.queue("jobs");
  await jobs.publishBatch([{ body: { n: 1 } }, { body: { n: 2, flaky: true } }, { body: { n: 3, slow: true } }]);

  const seen = [];
  const consumer = jobs.consume(
    async (msg) => {
      seen.push(`${msg.body.n}:${msg.attempt}`);
      if (msg.body.flaky && msg.attempt === 1) throw new Error("transient");
      if (msg.body.slow) await new Promise((r) => setTimeout(r, 4500)); // longer than the 3s timeout
    },
    { concurrency: 3, onError: () => {} },
  );

  const deadline = Date.now() + 15000;
  while (Date.now() < deadline) {
    const { depth } = await jobs.info();
    if (depth.total === 0 && seen.length === 4) break;
    await new Promise((r) => setTimeout(r, 100));
  }
  await consumer.stop();
  assert.deepEqual(seen.sort(), ["1:1", "2:1", "2:2", "3:1"]);
  assert.equal((await jobs.info()).depth.total, 0);
});

test("errors", async () => {
  const sf = client();
  await assert.rejects(sf.queue("missing").publish("x"), (e) => e.status === 404 && e.code === "not_found");
  await assert.rejects(sf.createQueue({ name: "bad name" }), (e) => e.status === 400);
  const bad = new StreamForge({ apiKey: "sf_live_nope", baseUrl, maxRetries: 0 });
  await assert.rejects(bad.listQueues(), (e) => e.status === 401);
  const consumer = bad.queue("jobs").consume(async () => {});
  await assert.rejects(consumer.done, (e) => e.status === 401);
  assert.throws(() => new StreamForge({ baseUrl }), /API key/);
});

test("queues and usage", async () => {
  const sf = client();
  const names = (await sf.listQueues()).map((q) => q.name);
  assert.ok(names.includes("orders") && names.includes("orders-dlq"));
  await sf.deleteQueue("orders");
  assert.ok(!(await sf.listQueues()).some((q) => q.name === "orders" || q.name === "orders-dlq"));
  const usage = await sf.usage();
  assert.equal(usage.plan.id, "free");
  assert.ok(usage.messages_published >= 6);
});
