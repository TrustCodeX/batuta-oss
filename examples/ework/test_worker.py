import base64
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.request import Request, urlopen

import worker


class Gateway(unittest.TestCase):
    def test_decisions(self):
        for state in ("needs-action", "in-process", "awaiting-confirmation", "cancelled", "failed"):
            self.assertIsNone(worker.decision({"progress": state, "negotiation": {"owner": "accepted"}}))
        self.assertEqual(worker.decision({"progress": "completed"}), "approved")
        self.assertEqual(worker.decision({"progress": "cancelled", "negotiation": {"owner": "declined"}}),
                         "rejected")

    def test_transport(self):
        for url in ("http://external.example", "https://user@host", "https://host/path"):
            with self.assertRaises(ValueError):
                worker.origin(url)

    @patch("worker.HTTP")
    def test_requests_share_one_client(self, http):
        http.open.return_value.__enter__.return_value.read.return_value = b"{}"
        with patch("worker.build_opener") as build:
            worker.request("https://gateway.example/x", "key")
            worker.request("https://gateway.example/x", "key", {"to": "alias@example.org"})
        self.assertEqual(http.open.call_count, 2)
        build.assert_not_called()


@unittest.skipUnless(os.getenv("BATUTA_TEST_ENGINE"), "set BATUTA_TEST_ENGINE")
class Integration(unittest.TestCase):
    def api(self, path, data=None, method=None, token=None):
        req = Request(self.base + "/api/" + path, data=json.dumps(data).encode() if data is not None else None,
                      method=method, headers={"Content-Type": "application/json",
                                              "Authorization": "Bearer " + (token or self.admin)})
        with urlopen(req, timeout=5) as res:
            return json.loads(res.read() or b"{}")

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            addr = "127.0.0.1:" + str(sock.getsockname()[1])
        self.base = "http://" + addr
        self.admin = os.urandom(24).hex()
        proc = subprocess.Popen([os.environ["BATUTA_TEST_ENGINE"]], env={
            "BATUTA_ADMIN_TOKEN": self.admin, "BATUTA_WORKER_TOKEN": os.urandom(24).hex(),
            "BATUTA_ADDR": addr, "BATUTA_DB": self.dir.name + "/engine.json",
            "BATUTA_SETTINGS_KEY": base64.b64encode(os.urandom(32)).decode()})
        self.addCleanup(proc.wait, 5)
        self.addCleanup(proc.terminate)
        for _ in range(100):
            try:
                self.api("health")
                break
            except OSError:
                time.sleep(.05)
        self.installation = self.api("worker-credentials", {"name": "ework", "grants": [{"queue": worker.QUEUE}]})
        self.peer = self.api("worker-credentials", {"name": "another", "grants": [{"queue": "another"}]})
        self.peer_call(op="register", manifest={
            "id": "future", "name": "Another client", "version": "1.0.0",
            "actions": [{"id": "review", "label": "Review", "queue": "another", "type": "HUMAN"}]})
        self.setup_gateway()
        self.w = self.connect()
        self.w.exchange("register", manifest=worker.MANIFEST)
        for key, step, value in [("EWORK_TO", "notify", self.to),
                                 ("EWORK_RECIPIENTS", "approve", json.dumps({"user1": self.to}))]:
            self.api("settings/" + key, dict(kind="secret", workflow="mixed", step=step,
                     credential=self.installation["id"], value=value), "PUT")
        raw = Path(__file__).with_name("workflow.json").read_text()
        wf = json.loads(raw.replace("EWORK_CREDENTIAL", self.installation["id"]))
        # Replace both chat providers with a single unrelated HUMAN action.
        wf["steps"][1]["extension"]["channels"][1:] = [
            dict(id="future", version="1.0.0", action="review", credential=self.peer["id"],
                 workspace="org", approvers=["user1"])]
        self.api("workflows/mixed/1", wf, "PUT")

    def connect(self):
        db = sqlite3.connect(self.dir.name + "/pending.db")
        self.addCleanup(db.close)
        return worker.Worker(self.base, self.installation["token"], self.gateway, self.key, "org", db)

    def peer_call(self, **body):
        return self.api("worker/extension", body, token=self.peer["token"])

    def setup_gateway(self):
        self.gateway, self.key, self.to = "https://gateway.example", "mock-key", "alias@example.org"
        self.offers = {}
        real = worker.request

        def fake(url, token, body=None):
            if not url.startswith(self.gateway + "/"):
                return real(url, token, body)
            self.assertEqual(token, self.key)
            if body is None:
                return self.offers[url.rsplit("/", 1)[-1]]
            oid = str(len(self.offers) + 1)
            self.assertEqual(body["to"], self.to)
            self.offers[oid] = dict(id=oid, to=self.to, progress="needs-action")
            return dict(id=oid, to=self.to, accepted=True)

        mock = patch.object(worker, "request", fake)
        mock.start()
        self.addCleanup(mock.stop)

    def respond(self, oid, action):
        if action == "decline":
            self.offers[oid].update(progress="cancelled", negotiation={"owner": "declined"})
        else:
            self.offers[oid].update(progress="in-process" if action == "start" else "completed")

    def test_roundtrip(self):
        for action, want in [("complete", "COMPLETED"), ("decline", "FAILED")]:
            run = self.api("workflows/mixed/1/start", {"input": {"text": "Teste de votação"}})
            path = "runs/" + run["id"]
            self.w.notify()
            self.w.dispatch()
            claim = self.peer_call(op="claim")
            self.assertEqual(claim["participants"], 2)
            self.assertFalse(claim.get("settings", {}).get("secrets"))
            outcome = self.peer_call(op="vote", task=claim["task"], workspace="org",
                                     recipient="user1", receipt=claim["receipt"], decision="approved")
            self.assertEqual(outcome["outcome"], "pending")
            self.w.db.close()
            self.w = self.connect()
            oid = self.w.db.execute("SELECT offer FROM pending").fetchone()[0]
            if action == "complete":
                self.respond(oid, "start")
                self.w.check()
                self.assertEqual(self.api(path)["status"], "RUNNING")
                self.w.db.execute("UPDATE pending SET checked=0")
            self.respond(oid, action)
            self.w.check()
            result = self.api(path)
            self.assertEqual(result["status"], want)
            self.assertEqual(self.w.db.execute("SELECT COUNT(*) FROM pending").fetchone()[0], 0)
            if want == "COMPLETED":
                self.assertEqual(result["output"]["actor"], "ework/org/user1")


class WebAPI(unittest.TestCase):
    def test_human_decision(self):
        for state, answer, expected in [
            ("completed", "yes", "approved"), ("completed", "no", "rejected"),
            ("declined", None, "rejected"), ("completed", None, None),
            ("completed", "unknown", None), ("accepted", None, None), ("canceled", None, None),
        ]:
            item = dict(direction="outgoing", executor="none", requires_human=True,
                        status=state, answer=dict(kind="decision", given=answer))
            self.assertEqual(worker.web_decision(item), expected)
            for change in (dict(direction="incoming"), dict(executor="sender"), dict(requires_human=False)):
                with self.assertRaises(ValueError):
                    worker.web_decision(item | change)

    def test_permissions_and_pending_scope(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        args = ("https://batuta.example", "token", "https://web.example", "key", "org", db)
        with patch.object(worker, "request", return_value={"ework_address": "test@example.org",
                                                         "api_key": {"permission": "send"}}):
            with self.assertRaises(ValueError):
                worker.Worker(*args, web=True)
        worker.Worker(*args)
        db.execute("INSERT INTO pending(task,expires) VALUES ('test',?)", (time.time() + 600,))
        db.commit()
        with patch.object(worker, "request", return_value={"ework_address": "test@example.org",
                                                         "api_key": {"permission": "full"}}):
            with self.assertRaises(ValueError):
                worker.Worker(*args, web=True)


class WebIntegration(Integration):
    def connect(self):
        db = sqlite3.connect(self.dir.name + "/pending.db")
        self.addCleanup(db.close)
        return worker.Worker(self.base, self.installation["token"], self.gateway, self.key, "org", db, web=True)

    def setup_gateway(self):
        self.gateway, self.key, self.to = "https://web.example", "web-key", "recipient@example.org"
        self.offers, keys = {}, set()
        real = worker.request

        def fake(url, token, body=None, *, idempotency=None):
            if not url.startswith(self.gateway + "/"):
                return real(url, token, body)
            self.assertEqual(token, self.key)
            if url == self.gateway + "/v1/me":
                return dict(ework_address="sender@example.org", api_key={"permission": "full"})
            if body is None:
                oid = url.rsplit("/", 1)[-1]
                self.assertEqual(url, self.gateway + "/v1/tasks/" + oid)
                return self.offers[oid]
            self.assertEqual(url, self.gateway + "/v1/tasks")
            self.assertEqual(body["to"], self.to)
            self.assertTrue(idempotency)
            self.assertNotIn(idempotency, keys)
            keys.add(idempotency)
            oid = "tsk_" + str(len(keys))
            reply = dict(id=oid, direction="outgoing", to=self.to, status="sent")
            if len(keys) % 2 == 0:
                self.assertTrue(body["requires_human"])
                self.assertEqual(body["executor"], "none")
                self.assertEqual(body["answer"], "decision")
                self.assertIn("/#/runs/", body["description"])
                reply.update(executor="none", requires_human=True, answer=dict(kind="decision", given=None))
            else:
                self.assertNotIn("answer", body)
            self.offers[oid] = reply
            return reply

        mock = patch.object(worker, "request", fake)
        mock.start()
        self.addCleanup(mock.stop)

    def respond(self, oid, action):
        task = self.offers[oid]
        if action == "start":
            task["status"] = "accepted"
        else:
            task["status"] = "completed"
            task["answer"]["given"] = "yes" if action == "complete" else "no"
