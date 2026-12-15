"""Rebuild the sustained test table from both checked-in samples."""

from pathlib import Path
from statistics import mean
import json
import argparse


def read(folder, name):
    return [json.loads(line) for line in (folder / (name + ".jsonl")).read_text().splitlines()]


def summarize(folder, seed=20001):
    history = read(folder, "sustained")
    samples = [r for r in read(folder, "stats") if 0 <= r["t"] < 120]
    faults = read(folder, "faults")
    assert [(r["target"], r["action"], r["code"]) for r in faults] == [
        (name, op, 0) for name in ["broker", "batuta-bench-a", "batuta-bench-b"] for op in ["kill", "start"]
    ]
    assert history[0]["seed"]["audit"] == 5000 and history[0]["seed"]["runs"] == seed
    phases = [r for r in history if r.get("phase") in ("steady", "broker", "replica-a", "replica-b", "tail")]
    assert sum(p["seconds"] for p in phases) == 120
    total = next(r for r in history if r.get("phase") == "total")
    last = next(r for r in history if r.get("t") == 120)
    end = history[-1]["reconciliation"]
    attempts = sum(sum(p["http"].values()) for p in phases)
    successes = sum(
        sum(v for k, v in p["http"].items() if k.endswith(("_200", "_201", "_204"))) for p in phases
    )

    def cpu(name):
        return mean(float(m["cpu"].strip("%")) for m in samples if m["name"] == name) / 100

    api = cpu("batuta-bench-a") + cpu("batuta-bench-b")
    pg = cpu("batuta-celery-pg")
    extra = {}
    if seed == 100001:
        assert history[1]["inflight"] == int(folder.name)
        assert len([r for r in history if "t" in r]) == 24
        assert all(r["active_workers"] == 100 for r in history if "t" in r)
        extra = {
            "Start acknowledgments at 120 s": last["accepted"],
            "Last completion acknowledgment (s)": end["last_completion_seconds"],
            "Empty claims": total["http"].get("poll_204", 0),
            "Before faults, dispatch p95 (ms)": phases[0]["dispatch"]["p95"],
            "Transport or HTTP errors in first 120 s": attempts - successes,
        }
    return {
        **extra,
        "Completion acknowledgments at 120 s": last["done"],
        "Client HTTP attempts/s (first 120 s)": round(attempts / 120, 1),
        "Successful HTTP responses/s (first 120 s)": round(successes / 120, 1),
        "SQL calls/s (first 120 s)": round(sum(p["sql"]["calls"] for p in phases) / 120, 1),
        "Engine CPU cores, mean (first 120 s)": round(api, 3),
        "PostgreSQL CPU cores, mean (first 120 s)": round(pg, 3),
        "Time including drain (s)": total["seconds"],
        "Dispatch p95 (ms)": total["dispatch"]["p95"],
        "Scheduled to receipt p95 (s)": round(total["scheduled"]["p95"] / 1000, 3),
        "Ready to receipt p95 (ms)": total["ready"]["p95"],
        **{k + " HTTP p95 (ms)": v["p95"] for k, v in total["api_ms"].items()},
        "Never submitted": end["planned"] - end["submitted"],
        "Submitted logical IDs": end["submitted"],
        "Submitted without a persisted run": end["submitted"] - end["persisted"] + end["duplicate_runs"],
        "Acknowledged starts": end["acknowledged"],
        "Persisted without acknowledgment": end["unacknowledged"],
        "Persisted runs": end["persisted"],
        "Completed IDs": end["completed"],
        "Acknowledged but unfinished or missing": end["missing_accepted"],
        "Duplicate runs": end["duplicate_runs"],
        "Extra deliveries": end["extra_deliveries"],
        "Extra simulated effects": end["extra_effects"],
        "Extra task attempts": end["extra_attempts"],
        "Queued at snapshot": end["queued"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--history", type=int, choices=(20000, 100000), default=20000)
    args = parser.parse_args()
    folder = "sustained" if args.history == 20000 else "sustained-100k"
    a, b = [summarize(Path(__file__).parent / folder / n, args.history + 1) for n in ("64", "8")]
    print("| Measure | 64 in flight | 8 in flight |")
    print("|---|---:|---:|")
    for k in a:
        print(f"| {k} | {a[k]} | {b[k]} |")
