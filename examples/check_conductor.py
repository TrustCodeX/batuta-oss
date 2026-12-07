"""Check a Conductor workflow export against Batuta without publishing it."""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import sys
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def task_types(tasks):
    if not isinstance(tasks, list):
        return
    for task in tasks:
        if not isinstance(task, dict):
            continue
        kind = task.get("type", "SIMPLE")
        yield kind if isinstance(kind, str) else "<inválido>"
        yield from task_types(task.get("loopOver"))
        yield from task_types(task.get("defaultCase"))
        forks = task.get("forkTasks")
        if isinstance(forks, list):
            for branch in forks:
                yield from task_types(branch)
        cases = task.get("decisionCases")
        if isinstance(cases, dict):
            for branch in cases.values():
                yield from task_types(branch)


def check(definition, endpoint, token, opener):
    name = definition.get("name", "<sem nome>")
    identity = f"{name} v{definition.get('version', 1)}"
    request = Request(
        endpoint,
        data=json.dumps(definition).encode(),
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        method="POST",
    )
    try:
        with opener.open(request, timeout=15) as response:
            result = json.load(response)
            return identity, len(result["steps"]), None
    except HTTPError as error:
        if error.code == 401:
            raise ValueError("token administrativo recusado pelo Batuta") from error
        try:
            reason = json.loads(error.read(8192)).get("error", f"HTTP {error.code}")
        except (json.JSONDecodeError, AttributeError):
            reason = f"HTTP {error.code}"
        return identity, None, reason


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path, help="arquivo JSON com uma definição ou uma lista")
    parser.add_argument("--url", default=os.getenv("BATUTA_URL", "http://127.0.0.1:14914"))
    args = parser.parse_args()
    token = os.getenv("BATUTA_ADMIN_TOKEN")
    if not token:
        parser.error("configure BATUTA_ADMIN_TOKEN")
    url = urlsplit(args.url)
    if url.scheme not in {"http", "https"} or not url.netloc or url.username or url.query or url.fragment:
        parser.error("use uma URL HTTP ou HTTPS de uma instalação Batuta")
    try:
        exported = json.loads(args.export.read_text(encoding="utf-8"))
        definitions = exported if isinstance(exported, list) else [exported]
        if not definitions or any(not isinstance(item, dict) for item in definitions):
            raise ValueError("o arquivo precisa conter uma ou mais definições JSON")
        endpoint = args.url.rstrip("/") + "/api/meta/import?preview=true"
        opener = build_opener(NoRedirect)
        passed = 0
        types = Counter()
        for definition in definitions:
            types.update(task_types(definition.get("tasks")))
            identity, steps, error = check(definition, endpoint, token, opener)
            if error:
                print(f"FALHOU {identity} — {error}")
            else:
                print(f"OK     {identity} — {steps} etapas")
                passed += 1
    except (OSError, URLError, ValueError, TypeError, KeyError) as error:
        print(f"Falha na verificação: {error}", file=sys.stderr)
        return 2
    print(f"{passed}/{len(definitions)} definições convertidas.")
    if types:
        print("Tipos encontrados: " + ", ".join(f"{name} ({count})" for name, count in sorted(types.items())))
    return int(passed != len(definitions))


if __name__ == "__main__":
    sys.exit(main())
