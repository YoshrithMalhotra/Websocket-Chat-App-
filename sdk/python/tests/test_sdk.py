"""Integration tests: start a real StreamForge server and drive it with the SDK.

Uses STREAMFORGE_BIN if set, otherwise builds the server with `go build`.
Run from sdk/python:  python -m unittest -v
"""

import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.request
from pathlib import Path

from streamforge import StreamForge, StreamForgeError

REPO = Path(__file__).resolve().parents[3]


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _post(url, body, headers=None):
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json", **(headers or {})})
    return urllib.request.urlopen(req)


class SDKTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.mkdtemp(prefix="sf-py-")
        binary = os.environ.get("STREAMFORGE_BIN")
        if not binary:
            binary = os.path.join(cls.dir, "streamforge")
            subprocess.run(["go", "build", "-o", binary, "./cmd/streamforge"], cwd=REPO, check=True)
        port = _free_port()
        cls.base = f"http://127.0.0.1:{port}"
        env = {**os.environ, "STREAMFORGE_ADDR": f"127.0.0.1:{port}", "STREAMFORGE_DB": os.path.join(cls.dir, "t.db")}
        cls.server = subprocess.Popen([binary, "serve"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            try:
                urllib.request.urlopen(cls.base + "/healthz")
                break
            except OSError:
                time.sleep(0.1)
        resp = _post(cls.base + "/v1/auth/signup", {"email": "py@example.com", "password": "correct horse battery"})
        cookie = resp.headers["Set-Cookie"].split(";")[0]
        key = _post(cls.base + "/v1/keys", {"name": "py tests"}, {"Cookie": cookie, "X-StreamForge-Client": "test"})
        cls.api_key = json.load(key)["secret"]

    @classmethod
    def tearDownClass(cls):
        cls.server.terminate()
        cls.server.wait()
        shutil.rmtree(cls.dir, ignore_errors=True)

    def client(self):
        return StreamForge(api_key=self.api_key, base_url=self.base, max_retries=0)

    def test_publish_receive_ack_nack(self):
        sf = self.client()
        info = sf.create_queue("orders", max_attempts=2, retry_delay=1)
        self.assertEqual(info.dead_letter_queue, "orders-dlq")
        orders = sf.queue("orders")

        first = orders.publish({"order": 1}, attributes={"source": "web"})
        orders.publish_batch([{"body": {"order": 2}}, {"body": "plain string"}])

        msgs = orders.receive(max_messages=10)
        self.assertEqual(len(msgs), 3)
        self.assertEqual(msgs[0].id, first)
        self.assertEqual(msgs[0].body, {"order": 1})
        self.assertEqual(msgs[0].attributes["source"], "web")
        self.assertEqual(msgs[0].attempt, 1)
        self.assertIsNotNone(msgs[0].visible_until)

        msgs[0].ack()
        with self.assertRaises(StreamForgeError) as cm:
            msgs[0].ack()
        self.assertEqual(cm.exception.status, 404)

        self.assertEqual(msgs[1].nack(ValueError("boom"))["status"], "retrying")
        self.assertEqual(msgs[2].nack("bad", delay_seconds=0)["status"], "retrying")
        again = orders.receive(max_messages=10, wait_seconds=1)
        self.assertEqual(len(again), 1)
        self.assertEqual(again[0].attempt, 2)
        self.assertEqual(again[0].nack("still bad")["status"], "dead_lettered")

        dlq = sf.queue("orders-dlq")
        self.assertEqual(dlq.info().total, 1)
        self.assertEqual(dlq.redrive(), 1)
        self.assertEqual(orders.purge(), 2)
        sf.delete_queue("orders")
        self.assertFalse(any(q.name.startswith("orders") for q in sf.list_queues()))

    def test_consume(self):
        sf = self.client()
        sf.create_queue("jobs", visibility_timeout=3, retry_delay=1, max_attempts=3)
        jobs = sf.queue("jobs")
        jobs.publish_batch([{"body": {"n": 1}}, {"body": {"n": 2, "flaky": True}}, {"body": {"n": 3, "slow": True}}])

        seen, lock, stop = [], threading.Lock(), threading.Event()

        def handle(msg):
            with lock:
                seen.append(f"{msg.body['n']}:{msg.attempt}")
            if msg.body.get("flaky") and msg.attempt == 1:
                raise RuntimeError("transient")
            if msg.body.get("slow"):
                time.sleep(4.5)  # longer than the 3s visibility timeout

        t = threading.Thread(target=jobs.consume, args=(handle,), kwargs={"concurrency": 3, "stop": stop})
        t.start()
        deadline = time.time() + 20
        while time.time() < deadline:
            if jobs.info().total == 0 and len(seen) == 4:
                break
            time.sleep(0.1)
        stop.set()
        t.join(timeout=15)
        self.assertFalse(t.is_alive())
        self.assertEqual(sorted(seen), ["1:1", "2:1", "2:2", "3:1"])

    def test_errors(self):
        sf = self.client()
        with self.assertRaises(StreamForgeError) as cm:
            sf.queue("missing").publish("x")
        self.assertEqual((cm.exception.status, cm.exception.code), (404, "not_found"))
        with self.assertRaises(StreamForgeError) as cm:
            sf.create_queue("bad name")
        self.assertEqual(cm.exception.status, 400)
        bad = StreamForge(api_key="sf_live_nope", base_url=self.base, max_retries=0)
        with self.assertRaises(StreamForgeError) as cm:
            bad.queue("jobs").consume(lambda m: None)
        self.assertEqual(cm.exception.status, 401)
        with self.assertRaises(ValueError):
            StreamForge(api_key="", base_url=self.base)
        self.assertEqual(sf.usage()["plan"]["id"], "free")


if __name__ == "__main__":
    unittest.main()
