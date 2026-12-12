# StreamForge HTTP API

All endpoints take and return JSON. Authenticate with an API key from the dashboard:

```
Authorization: Bearer sf_live_...
```

Errors use one shape, with a stable `code`:

```json
{ "error": { "code": "not_found", "message": "queue \"emails\" not found" } }
```

| Status | Code | Meaning |
|---|---|---|
| 400 | `invalid_request` | Bad JSON, unknown field, or a value out of range |
| 401 | `unauthorized` | Missing, invalid or revoked API key |
| 402 | `plan_limit_exceeded` | Monthly messages or queue count used up |
| 403 | `forbidden` | Endpoint not available with this credential |
| 404 | `not_found` | Queue, receipt or key does not exist |
| 409 | `conflict` | Queue name already taken |
| 429 | `rate_limited` | Too many requests (default 100/s per account); retry after `Retry-After` |
| 500 | `internal_error` | Our fault; safe to retry |

## Delivery model

- **At-least-once.** A received message is hidden for its *visibility timeout*. Acknowledge it (`ack`) to delete it. If you don't, it becomes available again and is redelivered, so handlers should be idempotent.
- **Receipts.** Each delivery has a new `receipt`. Ack, nack and extend take the receipt, not the message id. A receipt stops working once the message is delivered again.
- **Retries.** `nack` (or a timeout) retries the message after `retry_delay_seconds × 2^(attempt-1)`, capped at 15 minutes.
- **Dead-letter queues.** After `max_attempts` deliveries, a failing message moves to the queue's dead-letter queue (by default `<name>-dlq`, created with the queue) with its last error. With no dead-letter queue it is discarded.
- **Ordering** is best-effort oldest-first, not strict FIFO.
- **Retention.** Messages not acknowledged within `retention_seconds` are deleted.

## Queues

### `POST /v1/queues`

```json
{
  "name": "emails",
  "visibility_timeout_seconds": 30,
  "max_attempts": 5,
  "retry_delay_seconds": 10,
  "retention_seconds": 259200,
  "dead_letter": true,
  "dead_letter_queue": null
}
```

Only `name` is required (1–80 of `A-Z a-z 0-9 - _`). Limits: visibility timeout 1s–12h; max attempts 1–100; retry delay 0–900s; retention 60s up to the plan's maximum. Set `dead_letter: false` for no dead-letter queue, or `dead_letter_queue` to use an existing queue. Returns `201` with the queue.

### `GET /v1/queues`

`{ "queues": [Queue] }`. Each queue includes its current depth:

```json
{
  "id": "q_...", "name": "emails",
  "visibility_timeout_seconds": 30, "max_attempts": 5, "retry_delay_seconds": 10, "retention_seconds": 259200,
  "dead_letter_queue": "emails-dlq", "is_dead_letter": false, "created_at": "2026-12-10T12:00:00Z",
  "depth": { "available": 12, "in_flight": 3, "delayed": 0, "total": 15 }
}
```

### `GET /v1/queues/{name}` · `PATCH /v1/queues/{name}` · `DELETE /v1/queues/{name}`

`PATCH` accepts any of `visibility_timeout_seconds`, `max_attempts`, `retry_delay_seconds`, `retention_seconds`. `DELETE` removes the queue, its messages, and its auto-created dead-letter queue if no other queue uses it (`204`).

## Messages

### `POST /v1/queues/{name}/messages` — publish

One message:

```json
{ "body": {"to": "ana@example.com"}, "attributes": {"trace_id": "abc"}, "delay_seconds": 0 }
```

Or a batch of up to 100, stored atomically:

```json
{ "messages": [ { "body": 1 }, { "body": "two", "delay_seconds": 60 } ] }
```

`body` is any JSON value up to 256 KB. Up to 20 string `attributes`. `delay_seconds` 0–900. Response `201`:

```json
{ "messages": [ { "id": "msg_...", "available_at": "2026-12-10T12:00:00Z" } ] }
```

### `POST /v1/queues/{name}/receive`

```json
{ "max_messages": 10, "wait_seconds": 20, "visibility_timeout_seconds": 60 }
```

All optional (defaults 1, 0, queue setting). `wait_seconds` (max 20) long-polls: the request returns as soon as a message arrives. While it waits, the server sends a space about once a second to check that the client is still connected, so a long-poll response is always `200` and may begin with whitespace, which every JSON parser skips. Response:

```json
{
  "messages": [{
    "id": "msg_...", "body": {"to": "ana@example.com"}, "attributes": {},
    "attempt": 1, "receipt": "rcpt_...",
    "enqueued_at": "2026-12-10T12:00:00Z", "visible_until": "2026-12-10T12:00:30Z"
  }]
}
```

### `POST /v1/queues/{name}/ack`

`{ "receipt": "rcpt_..." }` or `{ "receipts": ["rcpt_...", ...] }` (up to 100). Response: `{ "acked": 1, "not_found": [] }`.

### `POST /v1/queues/{name}/nack`

```json
{ "receipt": "rcpt_...", "error": "SMTP 550: mailbox unavailable", "delay_seconds": 30 }
```

`error` is stored and shown in the dashboard. Omit `delay_seconds` to use the queue's backoff. Response: `{ "status": "retrying", "retry_at": "..." }`, `{ "status": "dead_lettered" }` or `{ "status": "discarded" }`.

### `POST /v1/queues/{name}/extend`

`{ "receipt": "rcpt_...", "visibility_timeout_seconds": 120 }` keeps an in-flight message hidden for 120 more seconds from now. Response: `{ "visible_until": "..." }`. Fails with `404` once the timeout has passed.

### `GET /v1/queues/{name}/messages?limit=50`

Lists the oldest messages without leasing them, each with `state` (`available`, `in_flight`, `delayed`), `attempts`, `last_error` and, in a dead-letter queue, `source_queue`.

### `POST /v1/queues/{name}/redrive`

Moves a dead-letter queue's messages back to the queues they failed on, with attempts reset. Response: `{ "moved": 3 }`.

### `POST /v1/queues/{name}/purge`

Deletes every message on the queue. Response: `{ "deleted": 42 }`.

## Monitoring

### `GET /v1/queues/{name}/metrics?minutes=60`

Per-minute counts for the last 1–1440 minutes (kept for 7 days):

```json
{
  "queue": "emails", "window_minutes": 60,
  "series": [ { "time": "...", "published": 40, "delivered": 39, "acked": 38, "retried": 1, "dead_lettered": 0, "avg_processing_ms": 310 } ],
  "totals": { "published": 2400, "delivered": 2390, "acked": 2370, "retried": 20, "dead_lettered": 2, "avg_processing_ms": 298 },
  "depth": { "available": 12, "in_flight": 3, "delayed": 0, "total": 15 },
  "oldest_available_age_seconds": 4
}
```

`avg_processing_ms` is the average time from delivery to acknowledgement.

### `GET /v1/usage`

```json
{ "period": "2026-12", "plan": { "id": "free", "messages_per_month": 100000, "max_queues": 10, ... },
  "messages_published": 61, "queues": 2, "stored_messages": 31, "stored_bytes": 2048 }
```

### `GET /v1/plans`

The plans and their limits. No authentication.

## Dashboard-only endpoints

These use the dashboard's session cookie, not API keys, so a leaked key cannot mint new keys. Requests that change data must send the header `X-StreamForge-Client` (any value) as CSRF protection.

- `POST /v1/auth/signup` `{ "email", "password" }` · `POST /v1/auth/login` · `POST /v1/auth/logout`
- `GET /v1/account` — the account and its usage
- `POST /v1/account/password` `{ "current_password", "new_password" }` — signs out every other session
- `DELETE /v1/account` `{ "password" }` — deletes the account and everything it owns
- `GET /v1/keys` · `POST /v1/keys` `{ "name" }` (the response's `secret` is shown once) · `DELETE /v1/keys/{id}`

## Limits

| | |
|---|---|
| Message body | 256 KB |
| Request body | 5 MB |
| Messages per publish / receive / ack | 100 |
| Long-poll wait | 20 s |
| Delay | 15 min |
| Visibility timeout | 1 s – 12 h |
| API rate | 100 requests/s per account, bursts of 200 |
