"""download_url contract: OPTIONAL, clients fall back to attach_url.

Evidence in the released clients (verified 2026-12-20):
- datapond-python src/datapond/download.py line 50 and line 175:
      download_url = db.get("download_url") or db.get("attach_url")
      url = db.get("download_url") or db.get("attach_url")
- datapond-r R/download.R lines 283 and 295:
      url <- db$download_url %||% db$attach_url
- Remote attach never uses download_url at all:
  datapond-python src/datapond/connection.py line 62 reads db["attach_url"];
  datapond-r R/connect.R line 62 reads db$attach_url.

So the registry contract is: attach_url REQUIRED; download_url OPTIONAL and,
when present, it controls which exact artifact a local download fetches.
The validator enforces exactly that. The tests below pin the contract; the
source-grep tests run when the client checkouts are present next to this
repo and are skipped elsewhere (e.g. registry CI), so CI stays hermetic.
"""
import re
from pathlib import Path

import pytest

from registry_validation import validate_entry
from test_update_registry import make_entry

CLIENTS = Path(__file__).resolve().parents[3]
PY_DOWNLOAD = CLIENTS / "datapond-python" / "src" / "datapond" / "download.py"
R_DOWNLOAD = CLIENTS / "datapond-r" / "R" / "download.R"


def test_entry_without_download_url_is_valid():
    e = make_entry()
    del e["download_url"]
    assert validate_entry(e) == []


def test_entry_without_attach_url_is_invalid():
    e = make_entry()
    del e["attach_url"]
    assert validate_entry(e) != []


@pytest.mark.skipif(not PY_DOWNLOAD.exists(), reason="datapond-python checkout not present")
def test_python_client_falls_back_to_attach_url():
    src = PY_DOWNLOAD.read_text()
    assert len(re.findall(
        r"db\.get\(\s*[\"']download_url[\"']\s*\)\s*or\s*db\.get\(\s*[\"']attach_url[\"']\s*\)",
        src)) >= 2, "python client no longer falls back download_url -> attach_url"


@pytest.mark.skipif(not R_DOWNLOAD.exists(), reason="datapond-r checkout not present")
def test_r_client_falls_back_to_attach_url():
    src = R_DOWNLOAD.read_text()
    assert len(re.findall(
        r"db\$download_url\s*%\|\|%\s*db\$attach_url", src)) >= 2, \
        "R client no longer falls back download_url -> attach_url"
