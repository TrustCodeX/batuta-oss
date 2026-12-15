"""Fault injection and resource sampling for the isolated sustained run."""

import json
import subprocess
import sys
import threading
import time
from pathlib import Path

net, directory = sys.argv[1:]
if not net.startswith("transport-") or not net[10:].isdigit():
    raise ValueError("expected the disposable transport network created by run.sh")
names = [net + "-" + s for s in ("batuta-bench-a", "batuta-bench-b", "batuta-celery-pg", "broker")]
stop = threading.Event()


def sample(start):
    with (Path(directory) / "stats.jsonl").open("w") as f:
        while not stop.is_set():
            result = subprocess.run(
                [
                    "docker",
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.Name}} {{.CPUPerc}} {{.MemUsage}}",
                    *names,
                ],
                capture_output=True,
                text=True,
            )
            for line in result.stdout.splitlines():
                name, cpu, mem, *_ = line.split()
                print(
                    json.dumps(
                        dict(t=round(time.time() - start, 2), name=name[len(net) + 1 :], cpu=cpu, mem=mem)
                    ),
                    file=f,
                    flush=True,
                )
            stop.wait(0.25)


def inject(start):
    with (Path(directory) / "faults.jsonl").open("w") as f:
        for sec, idx in [(30, 3), (55, 0), (80, 1)]:
            if stop.wait(max(0, start + sec - time.time())):
                return
            for command in ("kill", "start"):
                result = subprocess.run(["docker", command, names[idx]], capture_output=True, text=True)
                print(
                    json.dumps(
                        dict(
                            t=round(time.time() - start, 3),
                            target=names[idx][len(net) + 1 :],
                            action=command,
                            code=result.returncode,
                        )
                    ),
                    file=f,
                    flush=True,
                )
                if command == "kill":
                    time.sleep(5)


threads = []
with subprocess.Popen(
    [
        "docker",
        "run",
        "--rm",
        "--network",
        net,
        "--cpus",
        "4",
        "--memory",
        "2g",
        "-e",
        "INFLIGHT",
        "-v",
        str(Path.cwd()) + ":/bench:ro",
        "batuta-17-runner",
        "python",
        "-u",
        "sustained.py",
        "jetstream",
    ],
    stdout=subprocess.PIPE,
    text=True,
) as proc:
    try:
        for line in proc.stdout:
            print(line, end="", flush=True)
            row = json.loads(line)
            if "begin" in row:
                for fn in (sample, inject):
                    t = threading.Thread(target=fn, args=(row["begin"],))
                    t.start()
                    threads.append(t)
        result = proc.wait()
    finally:
        stop.set()
        for t in threads:
            t.join()


if result:
    sys.exit(result)
faults = [json.loads(line) for line in (Path(directory) / "faults.jsonl").read_text().splitlines()]
if len(threads) != 2 or len(faults) != 6 or any(f["code"] for f in faults):
    sys.exit("fault injection incomplete, inspect faults.jsonl")
