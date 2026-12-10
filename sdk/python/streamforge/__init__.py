"""Python SDK for StreamForge managed message queues. Standard library only.

    from streamforge import StreamForge

    sf = StreamForge()  # reads STREAMFORGE_URL and STREAMFORGE_API_KEY
    emails = sf.queue("emails")

    emails.publish({"to": "ana@example.com", "template": "welcome"})

    # Return to acknowledge; raise to retry with backoff.
    def handle(msg):
        send_email(msg.body["to"], msg.body["template"])

    emails.consume(handle, concurrency=5)  # blocks; Ctrl-C stops it cleanly
"""

from __future__ import annotations

import json
import logging
import os
import random
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

__all__ = ["StreamForge", "Queue", "Message", "QueueInfo", "StreamForgeError", "VERSION"]

VERSION = "0.1.0"
DEFAULT_BASE_URL = "http://localhost:8080"

log = logging.getLogger("streamforge")


class StreamForgeError(Exception):
    """An error response from StreamForge."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(f"{message} ({status} {code})")
        self.status = status
        self.code = code
        self.message = message


def _time(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    # Python < 3.11 cannot parse "Z" or nanosecond fractions.
    s = s.replace("Z", "+00:00")
    if "." in s:
        head, rest = s.split(".", 1)
        frac, _, tz = rest.partition("+")
        frac = frac[:6].ljust(6, "0")  # Go trims trailing zeros; old Pythons need 3 or 6 digits
        s = f"{head}.{frac}+{tz}" if tz else f"{head}.{frac}"
    return datetime.fromisoformat(s)


def _drop_none(d: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in d.items() if v is not None}


class StreamForge:
    """A client authenticated with an API key from the dashboard. Thread-safe."""

    def __init__(
        self,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        max_retries: int = 3,
        timeout: float = 60.0,
    ):
        self.api_key = api_key or os.environ.get("STREAMFORGE_API_KEY")
        if not self.api_key:
            raise ValueError("streamforge: no API key; pass api_key or set STREAMFORGE_API_KEY")
        self.base_url = (base_url or os.environ.get("STREAMFORGE_URL") or DEFAULT_BASE_URL).rstrip("/")
        self.max_retries = max_retries
        self.timeout = timeout  # must exceed the 20s long-poll maximum

    def _request(self, method: str, path: str, body: Any = None) -> Any:
        data = None if body is None else json.dumps(body).encode()
        last: Exception = RuntimeError("no attempts made")
        for attempt in range(self.max_retries + 1):
            if attempt:
                time.sleep(0.1 * 2**attempt + random.random() * 0.1)
            req = urllib.request.Request(self.base_url + path, data=data, method=method)
            req.add_header("Authorization", f"Bearer {self.api_key}")
            req.add_header("Content-Type", "application/json")
            req.add_header("User-Agent", f"streamforge-python/{VERSION}")
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    raw = resp.read()
                    return json.loads(raw) if raw else None
            except urllib.error.HTTPError as e:
                raw = e.read()
                try:
                    err = json.loads(raw)["error"]
                    last = StreamForgeError(e.code, err.get("code", "http_error"), err.get("message", ""))
                except (ValueError, KeyError, TypeError):
                    last = StreamForgeError(e.code, "http_error", raw.decode(errors="replace").strip())
                if e.code != 429 and e.code < 500:
                    raise last from None
            except (urllib.error.URLError, OSError) as e:
                last = e
        raise last

    def create_queue(
        self,
        name: str,
        *,
        visibility_timeout: Optional[int] = None,
        max_attempts: Optional[int] = None,
        retry_delay: Optional[int] = None,
        retention: Optional[int] = None,
        dead_letter: Optional[bool] = None,
        dead_letter_queue: Optional[str] = None,
    ) -> "QueueInfo":
        """Create a queue. Durations are in seconds. Also creates "<name>-dlq"
        unless dead_letter is False or dead_letter_queue names another queue."""
        out = self._request("POST", "/v1/queues", _drop_none({
            "name": name,
            "visibility_timeout_seconds": visibility_timeout,
            "max_attempts": max_attempts,
            "retry_delay_seconds": retry_delay,
            "retention_seconds": retention,
            "dead_letter": dead_letter,
            "dead_letter_queue": dead_letter_queue,
        }))
        return QueueInfo._from(out)

    def list_queues(self) -> List["QueueInfo"]:
        return [QueueInfo._from(q) for q in self._request("GET", "/v1/queues")["queues"]]

    def delete_queue(self, name: str) -> None:
        self._request("DELETE", f"/v1/queues/{urllib.parse.quote(name, safe='')}")

    def usage(self) -> Dict[str, Any]:
        return self._request("GET", "/v1/usage")

    def queue(self, name: str) -> "Queue":
        """A handle on a queue. Does not contact the server."""
        return Queue(self, name)


@dataclass
class QueueInfo:
    id: str
    name: str
    visibility_timeout: int
    max_attempts: int
    retry_delay: int
    retention: int
    dead_letter_queue: Optional[str]
    is_dead_letter: bool
    created_at: Optional[datetime]
    available: int = 0
    in_flight: int = 0
    delayed: int = 0
    total: int = 0

    @classmethod
    def _from(cls, q: Dict[str, Any]) -> "QueueInfo":
        d = q.get("depth") or {}
        return cls(
            id=q["id"], name=q["name"],
            visibility_timeout=q["visibility_timeout_seconds"], max_attempts=q["max_attempts"],
            retry_delay=q["retry_delay_seconds"], retention=q["retention_seconds"],
            dead_letter_queue=q.get("dead_letter_queue"), is_dead_letter=q["is_dead_letter"],
            created_at=_time(q.get("created_at")),
            available=d.get("available", 0), in_flight=d.get("in_flight", 0),
            delayed=d.get("delayed", 0), total=d.get("total", 0),
        )


class Queue:
    def __init__(self, client: StreamForge, name: str):
        self.client = client
        self.name = name

    def _path(self, suffix: str = "") -> str:
        return f"/v1/queues/{urllib.parse.quote(self.name, safe='')}{suffix}"

    def info(self) -> QueueInfo:
        return QueueInfo._from(self.client._request("GET", self._path()))

    def publish(self, body: Any, *, attributes: Optional[Dict[str, str]] = None, delay_seconds: Optional[int] = None) -> str:
        """Publish one JSON-serializable message and return its id."""
        return self.publish_batch([{"body": body, "attributes": attributes, "delay_seconds": delay_seconds}])[0]

    def publish_batch(self, messages: List[Dict[str, Any]]) -> List[str]:
        """Publish up to 100 messages, each {"body", "attributes"?, "delay_seconds"?}.
        Either all are stored or none."""
        out = self.client._request("POST", self._path("/messages"), {
            "messages": [_drop_none({"body": m["body"], "attributes": m.get("attributes"),
                                     "delay_seconds": m.get("delay_seconds")}) for m in messages],
        })
        return [m["id"] for m in out["messages"]]

    def receive(self, max_messages: int = 1, wait_seconds: float = 0, visibility_timeout: Optional[int] = None) -> List["Message"]:
        """Lease messages. Acknowledge each with msg.ack() before its visibility
        timeout passes, or it will be delivered again."""
        out = self.client._request("POST", self._path("/receive"), _drop_none({
            "max_messages": max_messages, "wait_seconds": wait_seconds,
            "visibility_timeout_seconds": visibility_timeout,
        }))
        now = time.monotonic()
        return [Message(self, m, now) for m in out["messages"]]

    def purge(self) -> int:
        return self.client._request("POST", self._path("/purge"), {})["deleted"]

    def redrive(self) -> int:
        """Move this dead-letter queue's messages back to the queues they failed on."""
        return self.client._request("POST", self._path("/redrive"), {})["moved"]

    def consume(
        self,
        handler: Callable[["Message"], Any],
        *,
        concurrency: int = 1,
        auto_extend: bool = True,
        stop: Optional[threading.Event] = None,
    ) -> None:
        """Process messages until `stop` is set or KeyboardInterrupt, then let
        running handlers finish. A handler that returns acknowledges its
        message; one that raises retries it with the queue's backoff (and
        dead-letters it after its last attempt). While a handler runs, its
        message's visibility timeout is extended so it is not delivered twice.

        Raises StreamForgeError on authentication errors or a missing queue."""
        stop = stop or threading.Event()
        fatal: List[BaseException] = []

        def worker() -> None:
            backoff = 1.0
            while not stop.is_set():
                try:
                    # Short waits so a stop request is noticed within a few seconds.
                    msgs = self.receive(max_messages=1, wait_seconds=5)
                    backoff = 1.0
                except StreamForgeError as e:
                    if e.status in (401, 403, 404):
                        fatal.append(e)
                        stop.set()
                        return
                    log.warning("streamforge: receive failed (%s); retrying in %.0fs", e, backoff)
                    stop.wait(backoff)
                    backoff = min(backoff * 2, 30)
                    continue
                except Exception as e:  # network trouble
                    log.warning("streamforge: receive failed (%s); retrying in %.0fs", e, backoff)
                    stop.wait(backoff)
                    backoff = min(backoff * 2, 30)
                    continue
                for msg in msgs:
                    self._process(msg, handler, auto_extend)

        threads = [threading.Thread(target=worker, name=f"streamforge-{self.name}-{i}", daemon=True) for i in range(concurrency)]
        for t in threads:
            t.start()
        try:
            while any(t.is_alive() for t in threads):
                for t in threads:
                    t.join(timeout=0.5)
        except KeyboardInterrupt:
            stop.set()
            for t in threads:
                t.join()
        if fatal:
            raise fatal[0]

    def _process(self, msg: "Message", handler: Callable[["Message"], Any], auto_extend: bool) -> None:
        done = threading.Event()
        lease = (msg.visible_until.timestamp() - time.time()) if msg.visible_until else 0
        if auto_extend and lease > 2:
            def extender() -> None:
                while not done.wait(lease / 2):
                    try:
                        msg.extend(lease)
                    except Exception as e:
                        log.warning("streamforge: could not extend message %s: %s", msg.id, e)
            threading.Thread(target=extender, daemon=True).start()
        try:
            handler(msg)
            failure: Optional[BaseException] = None
        except Exception as e:
            failure = e
        finally:
            done.set()
        try:
            if failure is None:
                msg.ack()
            else:
                msg.nack(failure)
        except Exception as e:
            log.error("streamforge: could not %s message %s: %s", "ack" if failure is None else "nack", msg.id, e)


class Message:
    """A received message. `body` is the decoded JSON value."""

    def __init__(self, queue: Queue, m: Dict[str, Any], received_monotonic: float):
        self.queue = queue
        self.id: str = m["id"]
        self.body: Any = m["body"]
        self.attributes: Dict[str, str] = m.get("attributes") or {}
        self.attempt: int = m["attempt"]  # 1 on first delivery
        self.receipt: str = m["receipt"]
        self.enqueued_at = _time(m.get("enqueued_at"))
        self.visible_until = _time(m.get("visible_until"))

    def __repr__(self) -> str:
        return f"Message(id={self.id!r}, attempt={self.attempt}, body={self.body!r})"

    def ack(self) -> None:
        """Acknowledge the message, deleting it."""
        out = self.queue.client._request("POST", self.queue._path("/ack"), {"receipt": self.receipt})
        if not out["acked"]:
            raise StreamForgeError(404, "not_found", "receipt expired: the message was already acknowledged or re-delivered")

    def nack(self, error: Any = None, *, delay_seconds: Optional[float] = None) -> Dict[str, Any]:
        """Report failure. Retried after delay_seconds or the queue's backoff,
        or dead-lettered after its last attempt. Returns {"status", "retry_at"?}."""
        return self.queue.client._request("POST", self.queue._path("/nack"), _drop_none({
            "receipt": self.receipt,
            "error": None if error is None else str(error) or type(error).__name__,
            "delay_seconds": delay_seconds,
        }))

    def extend(self, seconds: float) -> None:
        """Keep the message hidden for `seconds` more, counted from now."""
        out = self.queue.client._request("POST", self.queue._path("/extend"), {
            "receipt": self.receipt, "visibility_timeout_seconds": max(1, round(seconds)),
        })
        self.visible_until = _time(out["visible_until"])
