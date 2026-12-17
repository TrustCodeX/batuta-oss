"""Inject faults only into containers created by p8.sh."""

import json
import pathlib
import subprocess as sp
import sys

net = sys.argv[2]
cluster = len(sys.argv) == 4
if (
    not net.startswith("batuta-p9-" if cluster else "batuta-p8-")
    or not net[10:].isdigit()
    or not __debug__
):
    raise ValueError("expected p8.sh network and Python assertions enabled")
assert (
    sp.check_output(
        ["docker", "network", "inspect", net, "-f", "{{.Internal}}"]
    ).strip()
    == b"true"
)
ids = {}
targets = (
    [("js" + str(i), "js" + str(i)) for i in range(1, 4)]
    if cluster
    else [("a", "engine-a"), ("js", "js")]
)
for key, suffix in targets:
    cid = pathlib.Path(("broker" if key == "js" else key) + ".id").read_text().strip()
    d = json.loads(sp.check_output(["docker", "inspect", cid]))[0]
    assert (
        d["Name"] == "/" + net + "-" + suffix
        and d["Id"] == cid
        and list(d["NetworkSettings"]["Networks"]) == [net]
        and d["State"]["Running"]
    )
    ids[key] = cid
p = sp.Popen(
    [
        "docker",
        "run",
        "-i",
        "--rm",
        "--name",
        net + "-runner",
        "--platform",
        "linux/arm64",
        "--network",
        net,
        "--cpus",
        "4",
        "-m",
        "3g",
        "--ulimit",
        "nofile=8192:8192",
        "--env-file",
        "engine.env",
        "-e",
        "P8_REPLAY",
        "-e",
        "P9_BURST",
        "-e",
        "P10_SUSTAINED",
        "-e",
        "P10_SECONDS",
        "-e",
        "P11_SCENARIO",
        "-v",
        str(pathlib.Path(__file__).resolve().parent) + ":/bench:ro",
        *(["-v", sys.argv[3] + ":/p9workers:ro"] if cluster else []),
        "batuta-17-runner",
        "python",
        "-u",
        "p9.py" if cluster else "p8.py",
        sys.argv[1],
    ],
    text=True,
    stdin=sp.PIPE,
    stdout=sp.PIPE,
)
down = set()
try:
    for line in p.stdout:
        print(line.strip(), flush=True)
        if line.startswith("@"):
            cmd, key = line.strip()[1:].split("-")
            if cmd not in ("kill", "start") or key not in ids:
                raise ValueError(line)
            if cmd == "kill":
                down.add(key)
            sp.run(["docker", cmd, ids[key]], check=True, stdout=sp.DEVNULL)
            if cmd == "start":
                down.remove(key)
            p.stdin.write("ok\n")
            p.stdin.flush()
    sys.exit(p.wait())
finally:
    for key in down:
        sp.run(["docker", "start", ids[key]], check=True)
