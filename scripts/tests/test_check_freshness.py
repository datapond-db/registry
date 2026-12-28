import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from check_freshness import problems  # noqa: E402

DB = [{"id": "a", "data_date_range": "x|y", "last_rebuilt": "2026-12-01"}]
HEAD = "# Source freshness as of December 27, 2026\n\n|---|---|---|---|---|---|\n"
ROW = "| a | x\\|y | 2026-12-01 | 2026-12-26 | Same files | 2027-01-03 |\n"


def test_matching_page_passes():
    assert problems(HEAD + ROW, DB) == []
    assert problems(HEAD + ROW.replace("Same files", "Revised data available"), DB) == []
    assert problems(HEAD + ROW.replace("2026-12-26 | Same files", "no record | Unknown. Release "
                                       "published, awaiting source comparison"), DB) == []
    assert problems(HEAD + ROW.replace("2026-12-26 | Same files | 2027-01-03",
                                       "no record | Not monitored | none"), DB) == []


@pytest.mark.parametrize("old,new,word", [
    ("| a |", "| b |", "exactly"),
    ("x\\|y", "x", "coverage"),
    ("2026-12-01", "2026-12-02", "build date"),
    ("Same files", "Current", "unknown result"),
    ("2026-12-26", "no record", "disagree"),
    ("2026-12-26", "2026-12-28", "disagree"),
    ("Same files", "Unknown", "disagree"),
    ("Same files", "Release published", "unknown result"),
    ("2026-12-26", "2026-11-30", "before this release"),
    ("2027-01-03", "soon", "next check"),
])
def test_mismatch_is_reported(old, new, word):
    assert any(word in p for p in problems(HEAD + ROW.replace(old, new), DB))


def test_missing_row_and_heading():
    assert problems(HEAD, DB) and problems(ROW, DB)
