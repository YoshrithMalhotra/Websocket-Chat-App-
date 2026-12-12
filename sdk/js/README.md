# StreamForge SDK for Node.js

Zero-dependency client for [StreamForge](../../README.md) managed message queues. Node.js 18 or later.

```sh
npm install ./sdk/js   # from a checkout of this repository
```

```js
import { StreamForge } from "streamforge";

// Reads STREAMFORGE_URL and STREAMFORGE_API_KEY, or pass { baseUrl, apiKey }.
const sf = new StreamForge();

await sf.createQueue({ name: "emails", maxAttempts: 5 }); // also creates emails-dlq
const emails = sf.queue("emails");

// Producer
await emails.publish({ to: "ana@example.com", template: "welcome" });
await emails.publishBatch([{ body: { to: "a@example.com" } }, { body: { to: "b@example.com" }, delaySeconds: 60 }]);

// Consumer: returning acknowledges the message; throwing retries it with
// exponential backoff, and after the last attempt moves it to emails-dlq.
const consumer = emails.consume(async (msg) => {
  await sendEmail(msg.body.to, msg.body.template);
}, { concurrency: 5 });

process.on("SIGTERM", () => consumer.stop()); // finishes running handlers first
```

While a handler runs, `consume` keeps extending the message's visibility timeout, so long jobs (video processing, AI inference) are not delivered to a second worker.

## Lower-level API

```js
const [msg] = await emails.receive({ maxMessages: 1, waitSeconds: 20 });
msg.id; msg.body; msg.attributes; msg.attempt; msg.enqueuedAt;
await msg.extend(120);               // keep it hidden 2 more minutes
await msg.ack();                     // done: delete it
await msg.nack(new Error("SMTP 550"));          // retry with backoff
await msg.nack(err, { delaySeconds: 300 });     // retry in 5 minutes

await sf.queue("emails-dlq").redrive(); // send dead-lettered messages back
await emails.purge();
await sf.listQueues();
await sf.usage();
```

Errors from the API are `StreamForgeError` with `status` and `code`. Network errors, 429 and 5xx responses are retried up to `maxRetries` times (default 3).

## Tests

`npm test` runs the SDK against a real server started with `bin/streamforge` (build it first with `./mvnw package` at the repository root). Set `STREAMFORGE_BIN` to use another launcher.
