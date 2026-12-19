"""Read the exact report that was uploaded and fail closed on missing data."""
import json
import math
import sys
from pathlib import Path


def enforce(report):
    actual, floor = report["lines"]["pct"], report["fail_under"]
    for value in (actual, floor):
        if type(value) not in (int, float) or not math.isfinite(value) or not 0 <= value <= 100:
            raise ValueError("invalid percentage in coverage report")
    if actual < floor:
        raise SystemExit(f"{report['name']} coverage {actual}% below {floor}%")
    print(f"{report['name']} coverage {actual}% meets {floor}%")


if __name__ == "__main__":
    enforce(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8")))
