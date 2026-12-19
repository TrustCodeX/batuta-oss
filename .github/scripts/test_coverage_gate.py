import unittest
from coverage_gate import enforce


class CoverageGate(unittest.TestCase):
    def test_floor(self):
        for name, floor in (("engine", 71.95), ("console", 85.81)):
            report = {"name": name, "lines": {"pct": floor}, "fail_under": floor}
            enforce(report)
            report["lines"]["pct"] = round(floor - .01, 2)
            with self.assertRaises(SystemExit):
                enforce(report)

    def test_invalid_report(self):
        for value in (None, "70", float("nan"), True, -1, 101):
            with self.assertRaises(ValueError):
                enforce({"name": "engine", "lines": {"pct": 99}, "fail_under": value})
