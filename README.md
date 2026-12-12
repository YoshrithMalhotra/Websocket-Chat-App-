# StreamForge

Managed messaging infrastructure that makes reliable asynchronous processing simple, accessible, and scalable for developers.

**Build applications. We'll handle the messaging infrastructure.**

StreamForge is a managed message queue: create queues, publish JSON messages, and process them with workers, with durable storage, at-least-once delivery, automatic retries, dead-letter queues and live metrics. This repository holds Release 1 (managed message queues); see [the product vision](docs/PRODUCT_VISION.md) for what comes later.

## What's here

| Part | Where |
|---|---|
| Server: broker, HTTP API, accounts and API keys (Spring Boot, Java 21) | [`src/main/java/dev/streamforge`](src/main/java/dev/streamforge) |
| Developer dashboard and landing page | `src/main/resources/static` (served by the server) |
| Node.js SDK | [`sdk/js`](sdk/js/README.md) |
| Python SDK | [`sdk/python`](sdk/python/README.md) |
| Go SDK | [`sdk/go/streamforge`](sdk/go/README.md) |
| HTTP API reference | [`docs/API.md`](docs/API.md) |

## Run it

Requires Java 21+. The Maven wrapper downloads everything else.

```sh
./mvnw package          # builds target/streamforge.jar and runs the tests
bin/streamforge         # starts the server on port 8080
```

Open http://localhost:8080, create an account, then create an API key and a queue. The **Quickstart** page in the dashboard has copy-paste examples for curl, Node.js, Python and Go.

Or with Docker:

```sh
docker build -t streamforge .
docker run -p 8080:8080 -v streamforge-data:/data streamforge
```

### Try it from the command line

```sh
export STREAMFORGE_URL=http://localhost:8080
export STREAMFORGE_API_KEY=sf_live_...   # from the dashboard

curl -X POST $STREAMFORGE_URL/v1/queues -H "Authorization: Bearer $STREAMFORGE_API_KEY" -d '{"name":"emails"}'
curl -X POST $STREAMFORGE_URL/v1/queues/emails/messages -H "Authorization: Bearer $STREAMFORGE_API_KEY" -d '{"body":{"to":"ana@example.com"}}'
curl -X POST $STREAMFORGE_URL/v1/queues/emails/receive -H "Authorization: Bearer $STREAMFORGE_API_KEY" -d '{"wait_seconds":5}'
```

## Configuration

All settings are environment variables.

| Variable | Default | Purpose |
|---|---|---|
| `PORT` | `8080` | Port to listen on |
| `STREAMFORGE_ADDR` | `:$PORT` | Full listen address (`host:port`); overrides `PORT` |
| `STREAMFORGE_DB` | `data/streamforge.db` | SQLite database file. Put it on a persistent volume. |
| `STREAMFORGE_SECURE_COOKIES` | `false` | Set `true` when served over HTTPS |
| `STREAMFORGE_TRUST_PROXY` | `false` | Take client IPs from `X-Forwarded-For` (behind a load balancer) |
| `STREAMFORGE_ALLOW_SIGNUPS` | `true` | Set `false` to close public sign-up |
| `STREAMFORGE_API_RATE` / `STREAMFORGE_API_BURST` | `100` / `200` | Per-account API rate limit (requests/s, burst) |

### Plans

Accounts start on **Free** (100,000 messages a month, 10 queues, 3-day retention). **Pro** ($29: 5M messages, 100 queues, 14 days) and **Scale** ($199: 50M messages, 1,000 queues, 14 days) are defined in `Plans.java`. Billing is not connected yet; change an account's plan with:

```sh
bin/streamforge set-plan ana@example.com pro
```

## How it works

- **Stack.** Spring Boot 4 on Java 21, with Tomcat on virtual threads so that thousands of 20-second long polls cost little. Data access is plain SQL through `JdbcTemplate`.
- **Storage.** One SQLite database in WAL mode with full fsync: every publish is on disk before the API responds. All writes go through one connection, so each operation is a single serialized transaction. Reads use a separate pool.
- **Delivery.** `receive` leases messages by setting a visibility deadline and a fresh receipt in one `UPDATE … RETURNING`. Long-polling receivers wait on an in-process signal that publishes fire, with a 1-second recheck for delays and timeouts.
- **Abandoned long polls.** Servlet containers do not report clients that hang up, so a waiting receive writes a single space (valid leading JSON whitespace) about once a second, and probes the connection again before leasing. A receive whose client has gone leases nothing, and if the final write fails its messages are handed back at once.
- **Failures.** A nack or expired lease makes the message available again after exponential backoff. When it has used `max_attempts`, it moves to the dead-letter queue, keeping its last error and source queue so it can be redriven.
- **Maintenance.** A sweeper runs every 5 seconds: it deletes messages past retention, dead-letters messages whose final attempt timed out, and prunes metrics older than 8 days.
- **Metrics.** Each operation increments a per-queue, per-minute counter row in the same transaction, which feeds the dashboard charts.
- **Security.** Passwords are hashed with PBKDF2-SHA256 (600,000 iterations). API keys and session tokens are stored only as SHA-256 hashes. Keys cannot manage keys or the account. Dashboard writes require a custom header, which blocks cross-site requests. Sign-up and login are rate-limited per IP.

### Current limits of this design

The server is a single process with a local database. That keeps operations simple, and on a 4-core cloud VM it measured about 39,000 messages/s published in batches of 100, 18,000/s received and acknowledged, and 1,200 to 1,500 single-message publishes/s (each waits for its own fsync). But it means:

- Run **one instance** per database file. Horizontal scaling needs a shared store (Postgres with `SKIP LOCKED` is the natural next step; the broker's SQL is written to port).
- Back up the database file (for example with [Litestream](https://litestream.io)) for disaster recovery.
- Put it behind a TLS-terminating proxy, and set `STREAMFORGE_SECURE_COOKIES=true` and `STREAMFORGE_TRUST_PROXY=true`.

## Development

```sh
./mvnw verify                        # broker and HTTP API tests, then the jar
cd sdk/js && npm test                # Node.js SDK against a real server
cd sdk/python && python -m unittest  # Python SDK against a real server
cd sdk/go && go test -race ./...     # Go SDK against a real server
```

The SDK suites start `bin/streamforge`, so build the jar first (or point `STREAMFORGE_BIN` at another launcher). CI runs all of them on every push (`.github/workflows/ci.yml`).

The server keeps the same HTTP API and database schema as the earlier Go version: existing databases, API keys and passwords keep working.

> The Go SDK's module path is `github.com/YoshrithMalhotra/streamforge/sdk/go`. Rename this GitHub repository to `streamforge` so that `go get` works.
