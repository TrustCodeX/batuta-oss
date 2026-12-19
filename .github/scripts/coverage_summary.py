#!/usr/bin/env python3
"""Reduce a Go coverage profile to a small JSON summary.

    coverage_summary.py <profile> <name> <output>

Go counts statements per block, and a block repeats when several packages
exercise it: each one counts once, covered if any run reached it. Generated
protobuf code is left out.
"""
import json
import os
import sys
from pathlib import Path


def count(profile: str) -> tuple[int, int]:
    blocks: dict[str, tuple[int, bool]] = {}
    for line in profile.splitlines()[1:]:
        block, statements, hits = line.rsplit(" ", 2)
        if block.split(":", 1)[0].endswith(".pb.go"):
            continue
        seen = blocks.get(block, (0, False))[1]
        blocks[block] = (int(statements), seen or int(hits) > 0)
    return sum(n for n, hit in blocks.values() if hit), sum(n for n, _ in blocks.values())


def main() -> None:
    profile, name, output = sys.argv[1:]
    covered, total = count(Path(profile).read_text(encoding="utf-8"))
    if not total:
        sys.exit(f"{profile}: no statements measured")
    pct = round(100 * covered / total, 2)
    summary = {
        "schema": "platform-coverage/1",
        "name": name,
        "tool": "go",
        "sha": os.environ.get("GITHUB_SHA", ""),
        "ref": os.environ.get("GITHUB_REF", ""),
        "lines": {"covered": covered, "total": total, "pct": pct},
        "branches": None,
        "fail_under": 71.95,
    }
    Path(output).write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"{name}: {pct}% of statements covered ({covered}/{total})")


if __name__ == "__main__":
    main()
