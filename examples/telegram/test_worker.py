import base64
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest
from unittest.mock import Mock
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from worker import Worker, callback_data, decode


BOT = "123456789:mock"
USER = 987654321


def click(data, actor=USER):
    return {"id": "click", "from": {"id": actor}, "data": data,
            "message": {"message_id": 5, "from": {"id": 123456789},
                        "chat": {"type": "private", "id": actor}}}


class Unit(unittest.TestCase):
    def test_transport(self):
        for address in ["http://public.example", "https://user@host", "https://host/path"]:
            with self.assertRaises(ValueError):
                Worker(address, "token", BOT)

    def test_webhook(self):
        w = Worker("https://engine", "token", BOT)
        w.telegram = Mock(side_effect=[{"id": 123456789}, {"url": "https://host"}])
        with self.assertRaises(ValueError):
            w.connect()
        self.assertEqual(w.telegram.call_count, 2)

    def test_callback(self):
        for _ in range(100):
            task = os.urandom(16).hex()
            receipt = base64.urlsafe_b64encode(os.urandom(32)).decode().rstrip("=")
            data = callback_data("R", task, receipt)
            self.assertLessEqual(len(data.encode()), 64)
            self.assertEqual(decode(data), dict(task=task, receipt=receipt, decision="rejected"))
        w = Worker("https://engine", "token", BOT)
        with self.assertRaises(ValueError):
            w.vote(click("bad"))
        q = click(data)
        q["message"]["chat"]["type"] = "group"
        with self.assertRaises(ValueError):
            w.vote(q)
        with self.assertRaises(ValueError):
            w.send({"secrets": {"TELEGRAM_BOT_TOKEN": "other"}}, "123", "test")


@unittest.skipUnless(os.getenv("BATUTA_TEST_ENGINE"), "set BATUTA_TEST_ENGINE")
class Integration(unittest.TestCase):
    def api(self, path, body=None, method=None):
        data = json.dumps(body).encode() if body is not None else None
        req = Request(self.url + "/api/" + path, data=data, method=method,
                      headers={"Authorization": "Bearer " + "a"*32, "Content-Type": "application/json"})
        with urlopen(req, timeout=3) as r:
            return json.loads(r.read() or b"{}")

    def setUp(self):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            addr = "127.0.0.1:" + str(sock.getsockname()[1])
        self.url = "http://" + addr
        db = tempfile.TemporaryDirectory()
        self.addCleanup(db.cleanup)
        proc = subprocess.Popen([os.environ["BATUTA_TEST_ENGINE"]], env={
            "BATUTA_ADMIN_TOKEN": "a"*32, "BATUTA_WORKER_TOKEN": "w"*32,
            "BATUTA_ADDR": addr, "BATUTA_DB": db.name + "/test.json",
            "BATUTA_SETTINGS_KEY": base64.b64encode(os.urandom(32)).decode()})
        self.addCleanup(proc.wait, 5)
        self.addCleanup(proc.terminate)
        for _ in range(100):
            try:
                self.api("health")
                break
            except OSError:
                time.sleep(.05)
        cred = self.api("worker-credentials", {"name": "telegram", "grants": [{"queue": "telegram-send"}]})
        self.messages = []
        self.w = Worker(self.url, cred["token"], BOT)
        self.w.telegram = self.fake
        self.w.connect()
        for step in ["notify", "approve"]:
            scope = dict(workflow="chat", step=step, credential=cred["id"])
            self.api("settings/TELEGRAM_BOT_TOKEN", dict(scope, kind="secret", value=BOT), "PUT")
            if step == "notify":
                self.api("settings/TELEGRAM_CHAT_ID", dict(scope, kind="env", value="-321"), "PUT")
        wf = Path(__file__).with_name("workflow.json").read_text().replace("WORKER_CREDENTIAL_ID", cred["id"])
        self.api("workflows/chat/1", json.loads(wf), "PUT")

    def fake(self, method, **params):
        if method == "getMe":
            return {"id": 123456789}
        if method == "getWebhookInfo":
            return {"url": ""}
        if method == "sendMessage":
            self.messages.append(params)
            return {"message_id": len(self.messages)}
        if method == "getUpdates":
            return [{"callback_query": self.query, "update_id": 9}]
        if method == "editMessageReplyMarkup":
            self.assertEqual(params["reply_markup"]["inline_keyboard"], [])
        else:
            self.assertEqual(method, "answerCallbackQuery")
        return True

    def test_roundtrip(self):
        for index, status in enumerate(["COMPLETED", "FAILED"]):
            self.messages.clear()
            run = self.api("workflows/chat/1/start", {"input": {"text": "Test"}})
            path = "runs/" + run["id"]
            self.w.notify()
            self.w.dispatch()
            self.assertEqual([m["chat_id"] for m in self.messages], [-321, USER])
            self.assertIn(run["id"], self.messages[1]["text"])
            self.assertIn("chat v1", self.messages[1]["text"])
            data = self.messages[1]["reply_markup"]["inline_keyboard"][0][index]["callback_data"]
            with self.assertRaises(HTTPError) as error:
                self.w.vote(click(data, actor=45))
            error.exception.close()
            self.assertEqual(self.api(path)["status"], "RUNNING")
            self.query = click(data)
            self.w.updates()
            self.assertEqual(self.w.offset, 10)
            result = self.api(path)
            self.assertEqual(result["status"], status)
            if index == 0:
                self.assertEqual(result["output"]["decision"], "approved")
            with self.assertRaises(HTTPError) as error:
                self.w.vote(click(data))
            error.exception.close()


if __name__ == "__main__":
    unittest.main()
