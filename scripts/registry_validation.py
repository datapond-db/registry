"""Shared validation rules for registry.json entries.

Used by scripts/validate_registry.py (standalone CI validator) and
scripts/update_registry.py (manifest-driven updater). Deterministic, no
network access.

URL contract (see CONTRIBUTING.md):
- attach_url is required and must be an immutable Hugging Face release URL
  of the form https://huggingface.co/datasets/<org>/<repo>/resolve/<40-hex>/<file>.
- download_url is OPTIONAL. Both released clients fall back to attach_url when
  it is absent (datapond-python src/datapond/download.py lines 50 and 175:
  `db.get("download_url") or db.get("attach_url")`; datapond-r R/download.R
  lines 283 and 295: `db$download_url %||% db$attach_url`). When present it
  follows the same immutable-URL rules as attach_url.
- dictionary_url must live on huggingface.co or github.com; HF dictionary
  URLs must also be revision-pinned.
"""
from __future__ import annotations

import datetime
import re
from urllib.parse import urlparse

# Entries allowed to keep a mutable /resolve/main/ HF URL while they are being
# migrated to pinned releases. All ten legacy entries were pinned on
# 2026-12-20 (see evidence/pinning-20261220.json), so this is now EMPTY and
# must stay empty: new entries must ship pinned URLs from the start.
RESOLVE_MAIN_ALLOWLIST: set[str] = set()

# source_url should be https. Exception: hosts that do not serve TLS at all.
# scdb.wustl.edu has no working https endpoint (checked 2026-12-20:
# https://scdb.wustl.edu/data.php fails to connect; http returns 200).
SOURCE_URL_HTTP_ALLOWLIST: set[str] = {"scdb"}

REQUIRED_FIELDS = [
    "id", "name", "category", "description", "rows", "tables", "size_gb",
    "source", "source_url", "github", "huggingface", "attach_url",
    "dictionary_url", "data_date_range", "last_rebuilt", "update_frequency",
    "maintainer", "license", "updated",
]
# download_url is deliberately not required; see module docstring.
OPTIONAL_FIELDS = ["download_url"]

STRING_FIELDS = [
    "id", "name", "category", "description", "source", "source_url", "github",
    "huggingface", "attach_url", "dictionary_url", "data_date_range",
    "last_rebuilt", "update_frequency", "maintainer", "license", "updated",
]

HF_RESOLVE_RE = re.compile(
    r"^https://huggingface\.co/datasets/[^/]+/[^/]+/resolve/([^/]+)/.+$"
)
REV_RE = re.compile(r"^[0-9a-f]{40}$")
ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$")
YEAR_RE = re.compile(r"(19|20)\d{2}")

# Technical relations carried inside the databases (the datapond dictionary
# convention prefixes them with "_", e.g. _metadata/_columns). Registry
# `tables`/`rows` count substantive tables only.
TECHNICAL_TABLE_PREFIX = "_"


def effective_today(now: datetime.datetime | None = None) -> datetime.date:
    """The latest of today's calendar date in UTC and in the local zone.

    Builds record UTC instants, so a build finishing after UTC midnight
    carries a UTC calendar date one day ahead of a UTC- zone's local date
    (and in a UTC+ zone the local date can be ahead of UTC). A date is only
    "in the future" when it is beyond today in BOTH clocks; comparing against
    max(utc, local) accepts dates <= today in either, and no release needs to
    be backdated to pass validation.
    """
    # ``now`` is an aware instant whose tzinfo IS the local clock (tests pass
    # fixed offsets); default: the current instant in the system local zone.
    now = now if now is not None else datetime.datetime.now().astimezone()
    return max(now.date(), now.astimezone(datetime.timezone.utc).date())


def _is_https(url: str) -> bool:
    try:
        p = urlparse(url)
    except ValueError:
        return False
    return p.scheme == "https" and bool(p.netloc)


def _host(url: str) -> str:
    try:
        return urlparse(url).netloc.lower()
    except ValueError:
        return ""


def _check_hf_release_url(entry_id: str, field: str, url: str, errors: list[str]) -> None:
    """attach_url/download_url: https, on huggingface.co, revision-pinned."""
    if not isinstance(url, str) or not _is_https(url):
        errors.append(f"{entry_id}: {field} must be an https URL, got {url!r}")
        return
    if _host(url) != "huggingface.co":
        errors.append(f"{entry_id}: {field} must be hosted on huggingface.co, got {url!r}")
        return
    m = HF_RESOLVE_RE.match(url)
    if not m:
        errors.append(f"{entry_id}: {field} must be a /resolve/<revision>/ HF URL, got {url!r}")
        return
    rev = m.group(1)
    if rev == "main":
        if entry_id not in RESOLVE_MAIN_ALLOWLIST:
            errors.append(
                f"{entry_id}: {field} uses mutable /resolve/main/ and is not in "
                f"RESOLVE_MAIN_ALLOWLIST; pin it to an immutable revision"
            )
    elif not REV_RE.match(rev):
        errors.append(
            f"{entry_id}: {field} revision must be a 40-hex commit, got {rev!r}"
        )


def _check_date(entry_id: str, field: str, value, today: datetime.date, errors: list[str]) -> None:
    if not isinstance(value, str):
        errors.append(f"{entry_id}: {field} must be an ISO date string, got {value!r}")
        return
    try:
        d = datetime.date.fromisoformat(value)
    except ValueError:
        errors.append(f"{entry_id}: {field} is not an ISO date: {value!r}")
        return
    if d > today:
        errors.append(f"{entry_id}: {field} is in the future: {value}")


def validate_entry(entry: dict, today: datetime.date | None = None) -> list[str]:
    """Return a list of error strings for one registry entry (empty = valid).

    ``today`` defaults to :func:`effective_today` (max of UTC and local), so a
    UTC-dated build finishing after local midnight is not a "future" date.
    """
    today = today or effective_today()
    errors: list[str] = []
    entry_id = entry.get("id", "<missing id>")

    for f in REQUIRED_FIELDS:
        if f not in entry:
            errors.append(f"{entry_id}: missing required field {f!r}")
    for f in STRING_FIELDS:
        v = entry.get(f)
        if f in entry and (not isinstance(v, str) or not v.strip()):
            errors.append(f"{entry_id}: {f} must be a non-empty string, got {v!r}")
    if errors:
        # Missing/mistyped basics make the detailed checks noisy; stop here.
        return errors

    if not ID_RE.match(entry["id"]):
        errors.append(f"{entry_id}: id must match {ID_RE.pattern}")

    for f in ("rows", "tables"):
        v = entry[f]
        if not isinstance(v, int) or isinstance(v, bool) or v <= 0:
            errors.append(f"{entry_id}: {f} must be a positive integer, got {v!r}")
    sg = entry["size_gb"]
    if not isinstance(sg, (int, float)) or isinstance(sg, bool) or sg <= 0:
        errors.append(f"{entry_id}: size_gb must be a number > 0, got {sg!r}")

    # source_url: any https host; http only via documented allowlist.
    su = entry["source_url"]
    if _is_https(su):
        pass
    elif urlparse(su).scheme == "http" and entry["id"] in SOURCE_URL_HTTP_ALLOWLIST:
        pass
    else:
        errors.append(f"{entry_id}: source_url must be https (http only via allowlist), got {su!r}")

    gh = entry["github"]
    if not _is_https(gh) or _host(gh) != "github.com":
        errors.append(f"{entry_id}: github must be an https github.com URL, got {gh!r}")
    hf = entry["huggingface"]
    if not _is_https(hf) or _host(hf) != "huggingface.co":
        errors.append(f"{entry_id}: huggingface must be an https huggingface.co URL, got {hf!r}")

    _check_hf_release_url(entry["id"], "attach_url", entry["attach_url"], errors)
    if "download_url" in entry:
        _check_hf_release_url(entry["id"], "download_url", entry["download_url"], errors)

    du = entry["dictionary_url"]
    if not _is_https(du) or _host(du) not in ("huggingface.co", "github.com"):
        errors.append(
            f"{entry_id}: dictionary_url must be https on huggingface.co or github.com, got {du!r}"
        )
    elif _host(du) == "huggingface.co":
        _check_hf_release_url(entry["id"], "dictionary_url", du, errors)

    ddr = entry["data_date_range"]
    if not YEAR_RE.search(ddr):
        errors.append(f"{entry_id}: data_date_range should mention a 4-digit year, got {ddr!r}")

    _check_date(entry["id"], "last_rebuilt", entry["last_rebuilt"], today, errors)
    _check_date(entry["id"], "updated", entry["updated"], today, errors)
    return errors


def validate_registry(reg: dict, today: datetime.date | None = None) -> list[str]:
    """Return a list of error strings for the whole registry (empty = valid)."""
    errors: list[str] = []
    if not isinstance(reg, dict) or not isinstance(reg.get("databases"), list):
        return ["registry must be an object with a 'databases' list"]
    seen: set[str] = set()
    for entry in reg["databases"]:
        if not isinstance(entry, dict):
            errors.append(f"non-object entry: {entry!r}")
            continue
        eid = entry.get("id")
        if isinstance(eid, str):
            if eid in seen:
                errors.append(f"duplicate id: {eid}")
            seen.add(eid)
        errors.extend(validate_entry(entry, today=today))
    return errors
