"""Worker de demonstração para a fila estoque. Requer BATUTA_URL e BATUTA_WORKER_TOKEN."""

import argparse
import json
import os
import socket
import ssl
import time
from urllib.parse import quote
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener

BASE = os.environ["BATUTA_URL"].rstrip("/")
TOKEN = os.environ["BATUTA_WORKER_TOKEN"]
QUEUE = quote(os.getenv("BATUTA_QUEUE", "estoque"), safe="")
WORKER = os.getenv("BATUTA_WORKER_ID", f"estoque-{socket.gethostname().split('.')[0]}")
USER_AGENT = "Batuta-Python-Worker/1.0"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def opener():
    tls = ssl.create_default_context()
    if not tls.cert_store_stats()["x509_ca"] and os.path.isfile("/etc/ssl/cert.pem"):
        tls.load_verify_locations("/etc/ssl/cert.pem")
    return build_opener(NoRedirect(), HTTPSHandler(context=tls))


HTTP = opener()


def post(path, payload):
    request = Request(
        BASE + path,
        data=json.dumps(payload).encode(),
        headers={
            "Authorization": f"Bearer {TOKEN}",
            "Content-Type": "application/json",
            "User-Agent": USER_AGENT,
        },
        method="POST",
    )
    with HTTP.open(request, timeout=10) as response:
        return None if response.status == 204 else json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="encerra após processar uma tarefa")
    args = parser.parse_args()
    while True:
        claim = post(f"/api/worker/poll/{QUEUE}", {"workerId": WORKER})
        if claim is None:
            time.sleep(2)
            continue
        task = claim["task"]
        path = f"/api/worker/tasks/{task['id']}"
        lease = {"lease": task["lease"]}
        post(path + "/logs", {**lease, "message": "Reserva demonstrativa processada"})
        post(path + "/complete", {**lease, "output": {"reservado": True}})
        if args.once:
            return


if __name__ == "__main__":
    main()
