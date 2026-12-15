"""Standalone regression with two local engines and disposable PG + JetStream.

Run python3 tests/jetstream-recovery.py from the repository root with Go and
Docker. No existing databases, streams or production credentials are used.
"""
import contextlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


def command(*args):
    return subprocess.check_output(args, text=True).strip()


def wait(probe, seconds=12):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        try:
            value = probe()
            if value:
                return value
        except (urllib.error.URLError, OSError, subprocess.CalledProcessError):
            pass
        time.sleep(.1)
    raise TimeoutError(probe)


@contextlib.contextmanager
def container(port, *args):
    cid = command("docker", "run", "--rm", "-d", "-p", f"127.0.0.1::{port}", *args)
    try:
        yield cid, command("docker", "port", cid, str(port)).split(":")[-1]
    finally:
        command("docker", "rm", "-f", cid)


def addr():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(sock.getsockname()[1])


@contextlib.contextmanager
def process(binary, **env):
    with subprocess.Popen([binary], env=env) as proc:
        try:
            yield proc
        finally:
            proc.terminate()
            try:
                proc.wait(8)
            except subprocess.TimeoutExpired:
                proc.kill()


def main(tmp, pg, port, broker, nats_port):
    admin, worker = secrets.token_hex(24), secrets.token_hex(24)
    target = "nats://127.0.0.1:" + nats_port
    url = f"postgres://postgres@127.0.0.1:{port}/postgres?sslmode=disable"
    wait(lambda: command("docker", "exec", pg, "pg_isready", "-U", "postgres", "-h", "127.0.0.1"))
    subprocess.run(["go", "-C", "examples/jetstream", "run", "./setup"],
                   env={**os.environ, "BATUTA_TEST_NATS_URL": target}, check=True)

    def api(host, path, data=None, token=admin, method=None):
        req = urllib.request.Request("http://" + host + "/api/" + path,
            None if data is None else json.dumps(data).encode(),
            {"Authorization": "Bearer " + token, "Content-Type": "application/json"}, method=method)
        with urllib.request.urlopen(req, timeout=4) as response:
            return json.loads(response.read() or "null")

    def engine(host, enabled=True, binary=None):
        settings = dict(BATUTA_ADDR=host, BATUTA_ADMIN_TOKEN=admin,
                        BATUTA_WORKER_TOKEN=worker, BATUTA_DATABASE_URL=url)
        if enabled:
            settings.update(BATUTA_WORKER_NATS_URL=target, BATUTA_WORKER_NATS_STREAM="BATUTA_WORK",
                            BATUTA_WORKER_NATS_QUEUES="stock")
        return process(binary or tmp / "engine", **settings)

    def consumer(host):
        return process(tmp / "worker", BATUTA_URL="http://" + host,
                       BATUTA_WORKER_TOKEN=worker, NATS_URL=target)

    def settle(host, task, op, **extra):
        return api(host, "worker/tasks/" + task["id"] + "/" + op, dict(lease=task["lease"], **extra), worker)

    a, b = addr(), addr()
    workflow = "workflows/stock-demo/1"
    if os.environ.get("BATUTA_TEST_TRANSPORT_UI") == "true":
        with process(tmp / "engine", BATUTA_ADDR=a, BATUTA_ADMIN_TOKEN=admin, BATUTA_WORKER_TOKEN=worker,
                     BATUTA_DATABASE_URL=url, BATUTA_WORKER_NATS_URL=target):
            wait(lambda: api(a, "health"))
            subprocess.run(["node", "tests/transport-smoke.mjs"], check=True,
                           env={**os.environ, "BATUTA_URL": "http://" + a, "BATUTA_ADMIN_TOKEN": admin})

    command("docker", "pause", broker)
    with engine(a), engine(b):
        wait(lambda: api(a, "health"))
        wait(lambda: api(b, "health"))
        api(a, workflow, {"steps": [{"id": "check", "type": "WORKER", "queue": "stock",
                                     "responseTimeoutSeconds": 3, "retries": 1}]}, method="PUT")
        first = api(a, workflow + "/start", {})["id"]
        assert api(b, "runs/" + first)["status"] == "RUNNING"
        command("docker", "unpause", broker)
        with consumer(b):
            wait(lambda: api(a, "runs/" + first)["status"] == "COMPLETED", 35)
        assert api(b, "runs/" + first)["tasks"]["check"][0]["logs"][0]["message"] == "Stock checked"
        print("PASS broker outage at startup and recovery with Go SDK")

        second = api(b, workflow + "/start", {})["id"]
        def poll(host, notified):
            return api(host, "worker/poll/stock", {"workerId":"test","notified":notified}, worker)
        task = poll(a, True)["task"]
        settle(b, task, "heartbeat")
        settle(b, task, "logs", message="before disconnect")
        assert not poll(b, True)
        # Simulate an abandoned reservation by sending no further heartbeats.
        with consumer(b):
            wait(lambda: api(a, "runs/" + second)["status"] == "COMPLETED", 25)
        attempts = api(b, "runs/" + second)["tasks"]["check"]
        assert len(attempts) == 2 and attempts[1]["attempt"] == 2, attempts
        assert attempts[0]["logs"][0]["message"] == "before disconnect"
        try:
            settle(a, task, "complete", output={})
        except urllib.error.HTTPError as exc:
            assert exc.code == 409
        else:
            raise AssertionError("expired lease accepted")
        print("PASS cross-replica heartbeat, logs, stale hint, lease expiry and retry")

        third = api(a, workflow + "/start", {})["id"]
        live = poll(b, True)["task"]
        settle(a, live, "heartbeat")
        settle(a, live, "complete", output={"ok": True})
        assert api(b, "runs/" + third)["status"] == "COMPLETED"
        print("PASS cross-replica completion")

    # Optional previous release to verify the rolling upgrade boundary.
    old = os.environ.get("BATUTA_TEST_PREVIOUS_ENGINE")
    if old:
        with engine(a, False, old), engine(b):
            wait(lambda: api(a, "health"))
            wait(lambda: api(b, "health"))
            legacy = api(a, workflow + "/start", {})["id"]
            with consumer(b):
                wait(lambda: api(a, "runs/" + legacy)["status"] == "COMPLETED", 25)
            mixed = api(b, workflow + "/start", {})["id"]
            old_task = api(a, "worker/poll/stock", {"workerId":"legacy"}, worker)["task"]
            settle(b, old_task, "complete", output={})
            assert api(a, "runs/" + mixed)["status"] == "COMPLETED"
            print("PASS mixed release in both directions")

    with engine(a, False):
        wait(lambda: api(a, "health"))
        fourth = api(a, workflow + "/start", {})["id"]
        settle(a, poll(a, False)["task"], "complete", output={})
        assert api(a, "runs/" + fourth)["status"] == "COMPLETED"
        print("PASS HTTP rollback")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        for module, name in [("engine", "engine"), ("examples/jetstream", "worker")]:
            command("go", "-C", module, "build", "-o", str(tmp / name), ".")
        with container(5432, "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "postgres:17-alpine") as db, \
             container(4222, "nats:2.11-alpine", "-js") as js:
            main(tmp, *db, *js)
