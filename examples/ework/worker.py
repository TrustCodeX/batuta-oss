"""Batuta worker for the e-work REST gateway. One organization per installation."""
from datetime import datetime
from hashlib import sha256
import json
import logging
import os
import re
import sqlite3
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

QUEUE = "ework-send"
MANIFEST = {
    "id": "ework", "name": "e-work", "version": "1.0.0",
    "actions": [
        {"id": action, "label": label, "type": kind, "queue": QUEUE,
         "fields": [{"key": "text", "label": "Mensagem", "required": True}]}
        for action, label, kind in [
            ("send", "Enviar tarefa", "WORKER"),
            ("approve", "Solicitar aprovação", "HUMAN"),
        ]
    ],
}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def origin(value):
    u = urlsplit(value)
    local = u.scheme == "http" and u.hostname in ("127.0.0.1", "localhost", "::1")
    if (not u.hostname or u.username is not None or u.query or u.fragment
            or u.path not in ("", "/") or not (local or u.scheme == "https")):
        raise ValueError("expected HTTPS origin")
    return value.rstrip("/")


def request(url, token, body=None):
    if not token:
        raise ValueError("missing credential")
    data = json.dumps(body).encode() if body is not None else None
    req = Request(url, data=data, headers={
        "Content-Type": "application/json", "Authorization": "Bearer " + token,
        "User-Agent": "Batuta-EWork/1.0 (+https://github.com/TrustCodeX/batuta-oss)"})
    with build_opener(NoRedirect).open(req, timeout=6) as res:
        return json.loads(res.read(2 << 20) or b"{}")


def digest(value):
    return sha256(value.encode()).hexdigest()


def decision(status):
    # Transport acceptance and accepting work are not votes.
    if status.get("progress") == "completed":
        return "approved"
    if status.get("progress") == "cancelled" and "declined" in status.get("negotiation", {}).values():
        return "rejected"
    return None


class Worker:
    def __init__(self, url, token, gateway, key, workspace, db):
        self.url, self.token = origin(url), token
        self.gateway, self.key = origin(gateway) + "/gateway/v1/offers", key
        if not workspace or not token or not key:
            raise ValueError("missing worker configuration")
        self.workspace = workspace
        self.db = db
        db.row_factory = sqlite3.Row
        db.execute("""CREATE TABLE IF NOT EXISTS pending (
            task TEXT, recipient TEXT, offer TEXT, destination TEXT, receipt TEXT,
            expires REAL, checked REAL DEFAULT 0, PRIMARY KEY(task,recipient))""")

    def api(self, path, **body):
        return request(self.url + "/api/worker/" + path, self.token, body)

    def exchange(self, op, **data):
        return self.api("extension", op=op, **data)

    def offer(self, address, task, text, approval=None):
        if not isinstance(text, str) or not text.strip() or not re.fullmatch(r"[^@\s]+@[^@\s]+", address):
            raise ValueError("invalid text or relationship address")
        body = dict(to=address, dedupKey="batuta-" + digest(task + "/" + address),
                    title="Batuta · " + text[:100], description=text)
        if approval:
            c = approval
            body.update(title=f"Aprovação · {c['workflow']} v{c['version']} · {c['step']}",
                        due=c["deadline"].removesuffix("Z"), timeZone="UTC",
                        description=f"{text}\n\nConclua para aprovar ou recuse para rejeitar. "
                                    "Aceitar a tarefa não registra voto.\n"
                                    f"Política {c['policy']} · {c['participants']} participante(s)\n"
                                    f"{self.url}/#/runs/{c['run']}")
        reply = request(self.gateway, self.key, body)
        if (reply.get("accepted") is not True or reply.get("to") != address
                or not re.fullmatch("[a-zA-Z0-9_-]+", reply.get("id", ""))):
            raise ValueError("unconfirmed delivery")
        return reply["id"]

    def notify(self):
        job = self.api("poll/" + QUEUE, workerId="ework", waitMs=750).get("task")
        if not job:
            return
        path = "tasks/" + job["id"] + "/"
        lease = job["lease"]
        try:
            cfg = self.api(path + "settings", lease=lease)
            offer = self.offer(cfg["secrets"]["EWORK_TO"], job["id"], job["input"]["text"])
        except Exception:
            self.api(path + "fail", lease=lease, message="Check e-work consent, gateway and settings")
            return
        self.api(path + "complete", lease=lease, output={"offer": offer})

    def dispatch(self):
        c = self.exchange("claim")
        if not c.get("task"):
            return
        if c["workspace"] != self.workspace or c["action"] != "approve":
            raise ValueError("unexpected approval scope")
        addresses = json.loads(c["settings"]["secrets"]["EWORK_RECIPIENTS"])
        if len(set(addresses.values())) != len(addresses):
            raise ValueError("duplicate relationship address")
        user, task = c["recipient"], c["task"]
        address = addresses[user]
        expiry = datetime.fromisoformat(c["deadline"].replace("Z", "+00:00")).timestamp()
        previous = self.db.execute("SELECT * FROM pending WHERE task=? AND recipient=?", (task, user)).fetchone()
        if previous and previous["destination"] != digest(address):
            raise ValueError("recipient changed during delivery")
        offer = previous["offer"] if previous else self.offer(address, task, c["input"]["text"], c)
        # Commit before acknowledging delivery, including on lease renewal.
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO pending VALUES (?,?,?,?,?,?,0)",
                            (task, user, offer, digest(address), c["receipt"], expiry))
        self.exchange("delivered", task=task, recipient=user, workspace=self.workspace, receipt=c["receipt"])

    def check(self):
        now = time.time()
        with self.db:
            self.db.execute("DELETE FROM pending WHERE expires<=?", (now,))
            row = self.db.execute("SELECT * FROM pending WHERE checked<=? ORDER BY checked LIMIT 1",
                                  (now - 5,)).fetchone()
            if not row:
                return
            pair = row["task"], row["recipient"]
            self.db.execute("UPDATE pending SET checked=? WHERE task=? AND recipient=?", (now, *pair))
        status = request(self.gateway + "/" + row["offer"], self.key)
        vote = decision(status)
        if not vote:
            return
        if status.get("id") != row["offer"] or digest(status.get("to", "")) != row["destination"]:
            raise ValueError("offer or recipient mismatch")
        try:
            self.exchange("vote", task=pair[0], recipient=pair[1], receipt=row["receipt"],
                          workspace=self.workspace, decision=vote)
        except HTTPError as e:
            e.close()
            if e.code != 409:  # Already voted or closed.
                raise
        with self.db:
            self.db.execute("DELETE FROM pending WHERE task=? AND recipient=?", pair)

    def serve(self):
        heartbeat = 0
        while True:
            if time.monotonic() >= heartbeat:
                self.exchange("register", manifest=MANIFEST)
                heartbeat = time.monotonic() + 30
            for operation in (self.check, self.dispatch, self.notify):
                try:
                    operation()
                except Exception as exc:
                    logging.warning("%s failed (%s)", operation.__name__, type(exc).__name__)
                    time.sleep(1)


if __name__ == "__main__":
    os.umask(0o077)
    try:
        Worker(os.environ["BATUTA_URL"], os.environ["BATUTA_EXTENSION_TOKEN"],
               os.environ["EWORK_URL"], os.environ["EWORK_GATEWAY_KEY"],
               os.environ["EWORK_WORKSPACE"], sqlite3.connect(os.getenv("EWORK_DB", "/data/ework.db"))).serve()
    except Exception as error:
        raise SystemExit("Check e-work and Batuta configuration (" + type(error).__name__ + ")") from None
