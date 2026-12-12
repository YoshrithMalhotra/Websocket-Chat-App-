# StreamForge SDK for Python

Client for [StreamForge](../../README.md) managed message queues. Python 3.9+, standard library only.

```sh
pip install ./sdk/python   # from a checkout of this repository
```

```python
from streamforge import StreamForge

sf = StreamForge()  # reads STREAMFORGE_URL and STREAMFORGE_API_KEY, or pass api_key= and base_url=

sf.create_queue("transcribe", visibility_timeout=60, max_attempts=3)  # also creates transcribe-dlq
jobs = sf.queue("transcribe")

# Producer
jobs.publish({"file": "s3://bucket/talk.mp3"}, attributes={"lang": "en"})
jobs.publish_batch([{"body": {"file": "a.mp3"}}, {"body": {"file": "b.mp3"}, "delay_seconds": 60}])

# Consumer: returning acknowledges; raising retries with backoff, and after
# the last attempt moves the message to transcribe-dlq with the error text.
def handle(msg):
    transcribe(msg.body["file"])

jobs.consume(handle, concurrency=4)  # blocks; Ctrl-C finishes running handlers, then returns
```

Handlers run in threads. While one runs, `consume` keeps extending its message's visibility timeout, so long jobs such as AI inference are not handed to a second worker. To stop `consume` from another thread, pass `stop=threading.Event()` and set it.

## Lower-level API

```python
[msg] = jobs.receive(max_messages=1, wait_seconds=20)
msg.id, msg.body, msg.attributes, msg.attempt, msg.enqueued_at
msg.extend(120)                         # keep it hidden 2 more minutes
msg.ack()                               # done: delete it
msg.nack(err)                           # retry with backoff
msg.nack(err, delay_seconds=300)        # retry in 5 minutes

sf.queue("transcribe-dlq").redrive()    # send dead-lettered messages back
jobs.purge(); sf.list_queues(); sf.usage(); sf.delete_queue("transcribe")
```

API errors raise `StreamForgeError` with `status`, `code` and `message`. Network errors, 429 and 5xx responses are retried up to `max_retries` times (default 3).

## Tests

From `sdk/python`: `python -m unittest -v`. The tests start a real server with `bin/streamforge` (build it first with `./mvnw package` at the repository root), or with `STREAMFORGE_BIN`.
