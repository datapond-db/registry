#!/usr/bin/env python3
"""FRESHNESS.md must list every registered dataset once, with the registry's
coverage and build date, and consistent dates.

  python scripts/check_freshness.py
"""
import datetime as dt
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ("Same files", "Same data", "No change listed", "Newer data available",
           "Revised data available", "Unknown", "Not monitored")
COMPARED = RESULTS[:5]          # results that need the date of a comparison


def rows(text):
    """The cells of each dataset row, with escaped pipes restored."""
    body = text.split("|---|---|---|---|---|---|\n", 1)[1]
    return [[c.strip().replace("\\|", "|") for c in re.split(r"(?<!\\)\|", line)[1:-1]]
            for line in body.splitlines() if line.startswith("|")]


def problems(text, databases):
    found = []
    m = re.match(r"# Source freshness as of (\w+ \d+, \d{4})\n", text)
    if not m:
        return ["the heading has no date"]
    as_of = dt.datetime.strptime(m[1], "%B %d, %Y").date().isoformat()
    table = rows(text)
    if [r[0] for r in table] != sorted(d["id"] for d in databases):
        found.append("rows are not exactly the registered datasets in order")
    live = {d["id"]: d for d in databases}
    for r in table:
        if len(r) != 6 or r[0] not in live:
            found.append(f"{r[0]}: malformed or unregistered row")
            continue
        i, coverage, built, compared, result, due = r
        if coverage != " ".join(live[i]["data_date_range"].split("\n")):
            found.append(f"{i}: coverage differs from the registry")
        if built != live[i]["last_rebuilt"] or built > as_of:
            found.append(f"{i}: build date differs from the registry or is in the future")
        if not result.startswith(RESULTS):
            found.append(f"{i}: unknown result {result!r}")
        dated = bool(re.fullmatch(r"\d{4}-\d\d-\d\d", compared))
        if dated != result.startswith(COMPARED) or (dated and compared > as_of):
            found.append(f"{i}: result and comparison date disagree")
        if compared < built and dated:
            found.append(f"{i}: compared before this release was built")
        if due != "none" and not re.fullmatch(r"\d{4}-\d\d-\d\d", due):
            found.append(f"{i}: bad next check {due!r}")
    return found


if __name__ == "__main__":
    bad = problems((ROOT / "FRESHNESS.md").read_text(encoding="utf-8"),
                   json.loads((ROOT / "registry.json").read_text(encoding="utf-8"))["databases"])
    print("\n".join(bad) or "FRESHNESS.md matches registry.json")
    sys.exit(bool(bad))
