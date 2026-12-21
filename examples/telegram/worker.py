"""Standalone Telegram extension for Batuta's HTTP worker API."""
import base64
import json
import logging
import os
import re
import time
import sys
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


QUEUE = "telegram-send"
MANIFEST = {
    "id": "telegram", "name": "Telegram", "version": "1.0.0",
    "actions": [
        {"id": action, "label": label, "type": kind, "queue": QUEUE,
         "fields": [{"key": "text", "label": "Mensagem", "required": True}]}
        for action, label, kind in [
            ("send", "Enviar mensagem", "WORKER"),
            ("approve", "Solicitar aprovação", "HUMAN"),
        ]
    ],
}
DECISIONS = {"A": "approved", "R": "rejected"}


def mark_progress():
    path = os.getenv("BATUTA_HEALTH_FILE")
    if path:
        try:
            with open(path, "w") as progress:
                progress.write("ok")
        except OSError:
            logging.warning("Cannot update worker progress")


def healthy():
    try:
        info = os.stat(os.environ["BATUTA_HEALTH_FILE"])
    except (OSError, KeyError):
        return False
    return info.st_size == 2 and 0 <= time.time() - info.st_mtime < 120


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


# One client for the whole process. Building it loads every CA certificate, and an
# unused one waits for the garbage collector, which does not see OpenSSL's memory.
HTTP = build_opener(NoRedirect)


def post(url, body, token=None):
    headers = {"Content-Type": "application/json",
               "User-Agent": "Batuta-Telegram/1.0 (+https://github.com/TrustCodeX/batuta-oss)"}
    if token:
        headers["Authorization"] = "Bearer " + token
    req = Request(url, data=json.dumps(body).encode(), headers=headers)
    with HTTP.open(req, timeout=8) as res:
        return json.loads(res.read(16 << 20) or b"{}")


def callback_data(code, task, receipt):
    # 16 bytes of task ID and 32 bytes of receipt fit in 60 ASCII bytes.
    raw = bytes.fromhex(task) + base64.urlsafe_b64decode(receipt + "=")
    if len(task) != 32 or len(raw) != 48 or code not in DECISIONS:
        raise ValueError("unexpected invitation format")
    return code + base64.b85encode(raw).decode()


def decode(data):
    if len(data) != 61 or data[0] not in DECISIONS:
        raise ValueError("invalid callback")
    raw = base64.b85decode(data[1:])
    receipt = base64.urlsafe_b64encode(raw[16:]).decode().rstrip("=")
    return dict(task=raw[:16].hex(), receipt=receipt, decision=DECISIONS[data[0]])


class Worker:
    def __init__(self, url, token, bot):
        u = urlsplit(url)
        local = u.scheme == "http" and u.hostname in ("localhost", "127.0.0.1", "::1")
        if (not token or not u.hostname or u.username is not None or u.query or
                u.fragment or u.path not in ("", "/") or not (local or u.scheme == "https")
                or not re.fullmatch(r"[1-9][0-9]*:[A-Za-z0-9_-]+", bot)):
            raise ValueError("check BATUTA_URL, BATUTA_EXTENSION_TOKEN and TELEGRAM_BOT_TOKEN")
        self.base = url.rstrip("/") + "/api/worker/"
        self.token = token
        self.bot = bot
        self.workspace = bot.split(":")[0]
        self.offset = 0

    def api(self, path, **data):
        return post(self.base + path, data, self.token)

    def exchange(self, op, **data):
        return self.api("extension", op=op, **data)

    def telegram(self, method, **body):
        res = post("https://api.telegram.org/bot" + self.bot + "/" + method, body)
        if not res.get("ok"):
            raise ValueError("Telegram rejected request")
        return res["result"]

    def connect(self):
        if str(self.telegram("getMe")["id"]) != self.workspace:
            raise ValueError("unexpected bot ID")
        if self.telegram("getWebhookInfo").get("url"):
            raise ValueError("use a dedicated bot without a webhook")
        self.exchange("register", manifest=MANIFEST)
        mark_progress()

    def send(self, settings, chat, text, **extra):
        if settings.get("secrets", {}).get("TELEGRAM_BOT_TOKEN") != self.bot:
            raise ValueError("step is not bound to this bot")
        if not re.fullmatch(r"-?[1-9][0-9]*", chat) or not isinstance(text, str) or not 1 <= len(text) <= 4096:
            raise ValueError("invalid chat or text")
        return self.telegram("sendMessage", chat_id=int(chat), text=text,
                             link_preview_options={"is_disabled": True}, **extra)["message_id"]

    def notify(self):
        job = self.api("poll/" + QUEUE, workerId="telegram", waitMs=500).get("task")
        if not job:
            return
        path = "tasks/" + job["id"] + "/"
        lease = job["lease"]
        try:
            cfg = self.api(path + "settings", lease=lease)
            mid = self.send(cfg, cfg["env"]["TELEGRAM_CHAT_ID"], job["input"]["text"])
        except Exception:
            self.api(path + "fail", lease=lease, message="Check Telegram settings, chat and permissions")
            return
        self.api(path + "complete", lease=lease, output={"message_id": mid})

    def dispatch(self):
        c = self.exchange("claim")
        if not c.get("task"):
            return
        if (c["workspace"] != self.workspace or c["action"] != "approve"
                or not re.fullmatch("[1-9][0-9]*", c["recipient"])):
            raise ValueError("invalid approval target")
        buttons = [{"text": label, "callback_data": callback_data(code, c["task"], c["receipt"])}
                   for code, label in [("A", "Aprovar"), ("R", "Rejeitar")]]
        text = c["input"]["text"]
        rows = [buttons]
        if c.get("run"):
            details = (f"\n\n{c['workflow']} v{c['version']} · {c['step']} · tentativa {c['attempt']}"
                       f"\nPolítica {c['policy']} ({c['participants']}) · prazo {c.get('deadline', '—')}"
                       f"\nExecução {c['run']}")
            if not isinstance(text, str) or not text or len(text + details) > 4096:
                raise ValueError("invalid approval text")
            text += details
            if self.base.startswith("https://"):
                link = self.base.removesuffix("api/worker/") + "#/runs/" + c["run"]
                rows.append([{"text": "Abrir execução no Batuta", "url": link}])
        self.send(c["settings"], c["recipient"], text,
                  protect_content=True, reply_markup={"inline_keyboard": rows})
        self.exchange("delivered", **{k: c[k] for k in ("task", "receipt", "workspace", "recipient")})

    def vote(self, query):
        actor = query["from"]
        message = query["message"]
        chat = message["chat"]
        if (actor.get("is_bot") or chat["type"] != "private" or chat["id"] != actor["id"]
                or str(message["from"]["id"]) != self.workspace):
            raise ValueError("unexpected sender")
        result = self.exchange("vote", workspace=self.workspace, recipient=str(actor["id"]),
                               **decode(query["data"]))
        return result["outcome"]

    def updates(self):
        for item in self.telegram("getUpdates", offset=self.offset, timeout=1,
                                  allowed_updates=["callback_query"], limit=10):
            self.offset = item["update_id"] + 1
            q = item.get("callback_query")
            if not q:
                continue
            try:
                outcome = self.vote(q)
            except Exception:
                self.telegram("answerCallbackQuery", callback_query_id=q["id"],
                              text="Voto não confirmado. Confira a execução antes de tentar de novo.")
                continue
            self.telegram("answerCallbackQuery", callback_query_id=q["id"], text="Voto registrado.")
            m = q["message"]
            rows = m.get("reply_markup", {}).get("inline_keyboard", [])
            links = [row for row in rows if row and all("url" in button for button in row)]
            self.telegram("editMessageReplyMarkup", chat_id=m["chat"]["id"],
                          message_id=m["message_id"], reply_markup={"inline_keyboard": links})
            logging.info("Vote processed (%s)", outcome)

    def serve(self):
        self.connect()
        heartbeat = time.monotonic() + 30
        while True:
            if time.monotonic() >= heartbeat:
                self.exchange("register", manifest=MANIFEST)
                mark_progress()
                heartbeat = time.monotonic() + 30
            for operation in (self.updates, self.dispatch, self.notify):
                try:
                    operation()
                except Exception as err:
                    # Telegram URLs contain the token. Never log exception text.
                    logging.warning("%s failed (%s)", operation.__name__, type(err).__name__)
                    time.sleep(1)


if __name__ == "__main__":
    if sys.argv[1:] == ["healthcheck"]:
        raise SystemExit(0 if healthy() else 1)
    try:
        Worker(os.environ["BATUTA_URL"], os.environ["BATUTA_EXTENSION_TOKEN"],
               os.environ["TELEGRAM_BOT_TOKEN"]).serve()
    except HTTPError as error:
        # Avoid printing the Telegram bot token embedded in the request URL.
        service = "Telegram" if urlsplit(error.url).hostname == "api.telegram.org" else "Batuta"
        raise SystemExit(f"{service} returned HTTP {error.code} during startup") from None
    except Exception as error:
        raise SystemExit("Check bot, webhook and Batuta configuration (" + type(error).__name__ + ")") from None
