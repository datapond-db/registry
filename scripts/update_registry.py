#!/usr/bin/env python3
"""Update one registry.json entry atomically from a verified release manifest.

Usage:
    python scripts/update_registry.py --manifest release-manifest.json [--dry-run]
        [--registry path/to/registry.json] [--date YYYY-MM-DD]

The manifest is produced by datapond-build at release time (schema: JSON with
manifest_version, dataset_id, repo, revision = immutable HF commit oid, files
{<name>: {sha256, bytes, url}}, attach_file, dictionary_file, source, build,
schema {tables, rows, size_bytes}, coverage {data_date_range, last_rebuilt},
rights). Extra keys are tolerated; only the fields named below are required.

Registry rows/tables must come from the physical base-table inventory: the
manifest schema has to carry both ``table_rows`` and a separate ``views`` list
(datapond-build >= 0.1.7, manifest_version 2), the two must be disjoint, and
rows/tables must equal the sum/count of ``table_rows``. A pre-0.1.7 manifest
without the separate inventories is admitted only with
``--allow-legacy-manifest``.

The whole entry moves together: rows, tables, size_gb, attach_url,
download_url and dictionary_url (all pinned to the manifest's immutable
revision), data_date_range, last_rebuilt and updated are written in one
replacement, so metadata can never advance while the release URLs stay pinned
to an older file. The proposed entry and the whole resulting registry are
validated (scripts/registry_validation.py); nothing is written on any
validation failure. Key order and the file's newline convention (LF or CRLF)
are preserved; JSON is written ascii-escaped with 2-space indent, matching the
existing file.

--dry-run prints a unified diff of the entry and writes nothing.

The legacy --db mode (recomputing counts from a local .duckdb) was removed on
2026-12-20: it updated counts/size/dates without moving the release URLs,
which is exactly the drift this script now prevents. Build a release manifest
with datapond-build and pass --manifest instead.
"""
from __future__ import annotations

import argparse
import datetime
import difflib
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from registry_validation import (  # noqa: E402
    REV_RE,
    TECHNICAL_TABLE_PREFIX,
    validate_entry,
    validate_registry,
)

DEFAULT_REGISTRY = Path(__file__).resolve().parent.parent / "registry.json"


class ManifestError(ValueError):
    pass


def _require(obj: dict, key: str, where: str):
    if key not in obj:
        raise ManifestError(f"manifest {where} is missing required key {key!r}")
    return obj[key]


def _repo_id(repo: str) -> str:
    """Accept 'org/name' or a full HF dataset URL; return 'org/name'."""
    m = re.match(r"^https://huggingface\.co/datasets/([^/]+/[^/]+?)/?$", repo)
    if m:
        return m.group(1)
    if re.match(r"^[^/\s]+/[^/\s]+$", repo):
        return repo
    raise ManifestError(f"manifest repo must be 'org/name' or an HF dataset URL, got {repo!r}")


def _pinned_url(repo_id: str, revision: str, name: str, declared: str | None) -> str:
    """Return the immutable URL for a manifest file, checking any declared url."""
    url = f"https://huggingface.co/datasets/{repo_id}/resolve/{revision}/{name}"
    if declared is not None and declared != url:
        raise ManifestError(
            f"manifest url for {name!r} ({declared!r}) does not match the pinned "
            f"construction {url!r}"
        )
    return url


def normalize_manifest(manifest: dict) -> dict:
    """Accept a datapond-build >=0.1.5 verified release manifest as-is.

    datapond-build writes ``hf_repo``, a ``files`` LIST of
    ``{name, role, sha256, bytes}``, ``schema.total_rows`` and a ``verified``
    block (``revision``, ``urls``) added after remote verification. This maps
    that shape onto the canonical one build_entry consumes (``repo``,
    top-level ``revision``, ``files`` dict, ``schema.rows``/``size_bytes``,
    ``coverage.last_rebuilt``). A manifest already in canonical shape passes
    through unchanged; an UNVERIFIED datapond-build manifest (no revision)
    fails with a clear error, so a release can never be promoted before its
    remote identity check.
    """
    m = dict(manifest)
    if "repo" not in m and "hf_repo" in m:
        m["repo"] = m["hf_repo"]
    verified = m.get("verified") or {}
    if "revision" in m and "revision" in verified and m["revision"] != verified["revision"]:
        raise ManifestError("manifest revision conflicts with verified.revision")
    if "revision" not in m:
        if "revision" in verified:
            m["revision"] = verified["revision"]
        else:
            raise ManifestError(
                "manifest has no revision: run the datapond-build publication "
                "(publish_release), which verifies the release and records "
                "verified.revision, before updating the registry"
            )
    files = m.get("files")
    if isinstance(files, list):
        urls = verified.get("urls") or {}
        as_dict = {}
        for f in files:
            name = _require(f, "name", "files[]")
            if name in as_dict:
                raise ManifestError(f"duplicate manifest file {name!r}")
            as_dict[name] = {
                "sha256": f.get("sha256"),
                "bytes": f.get("bytes"),
                **({"url": urls[name]} if name in urls else {}),
            }
        m["files"] = as_dict
    schema = dict(m.get("schema") or {})
    if "rows" not in schema and "total_rows" in schema:
        schema["rows"] = schema["total_rows"]
    if "size_bytes" not in schema:
        attach = m.get("attach_file")
        if isinstance(m.get("files"), dict) and attach in m["files"]:
            b = m["files"][attach].get("bytes")
            if isinstance(b, int):
                schema["size_bytes"] = b
    m["schema"] = schema
    coverage = dict(m.get("coverage") or {})
    if "last_rebuilt" not in coverage:
        built_at = (m.get("build") or {}).get("built_at")
        if isinstance(built_at, str) and len(built_at) >= 10:
            coverage["last_rebuilt"] = built_at[:10]
    m["coverage"] = coverage
    return m


def check_base_table_inventory(schema: dict, *, allow_legacy: bool = False) -> None:
    """Registry rows/tables must come from the base-table inventory, never views.

    Requires the manifest schema to carry BOTH ``table_rows`` (the physical
    base tables of the main schema, underscore-prefixed technical relations
    excluded, an ordinary ``sources`` table included) and ``views`` (the
    separate view inventory, possibly empty) — datapond-build >= 0.1.7
    (manifest_version 2) writes both from the physical inventory. Rejects when
    the two overlap or when ``rows``/``tables`` are not exactly the sum/count
    of ``table_rows``: a self-consistent list that mixes views into the counts
    (the census-cbp/nces-ccd manifests of 2026-12-21/22) must not pass.

    ``allow_legacy`` admits a pre-0.1.7 manifest that lacks the separate
    inventories, for the rare promotion of a historical release whose counts
    are independently known to cover base tables only; the arithmetic checks
    still run on whatever is present.
    """
    table_rows = schema.get("table_rows")
    views = schema.get("views")
    if table_rows is not None:
        if not isinstance(table_rows, dict) or not all(
                isinstance(k, str) and isinstance(v, int) and not isinstance(v, bool)
                for k, v in table_rows.items()):
            raise ManifestError("schema.table_rows must map table names to integer row counts")
        technical = sorted(n for n in table_rows if n.startswith(TECHNICAL_TABLE_PREFIX))
        if technical:
            raise ManifestError(
                f"manifest schema.table_rows includes technical relations {technical}; "
                "tables/rows must count substantive base tables only — rebuild the "
                "manifest with datapond-build >= 0.1.7"
            )
    if views is not None:
        if not isinstance(views, list) or not all(isinstance(v, str) for v in views):
            raise ManifestError("schema.views must be a list of view names")
        overlap = sorted(set(views) & set(table_rows or {}))
        if overlap:
            raise ManifestError(
                f"schema.views and schema.table_rows overlap ({', '.join(overlap)}): "
                "a relation is either a base table or a view, never both"
            )
    if table_rows is None or views is None:
        if not allow_legacy:
            raise ManifestError(
                "manifest schema must carry separate base-table and view inventories "
                "(schema.table_rows and schema.views; datapond-build >= 0.1.7 writes both "
                "from the physical inventory). Republish with a current datapond-build, or "
                "pass --allow-legacy-manifest only for a historical release whose counts "
                "are independently known to cover base tables only"
            )
    if table_rows is not None:
        rows, tables = schema.get("rows"), schema.get("tables")
        if tables != len(table_rows):
            raise ManifestError(
                f"schema.tables ({tables!r}) is not the number of base tables "
                f"({len(table_rows)}): registry tables count base tables only"
            )
        if rows != sum(table_rows.values()):
            raise ManifestError(
                f"schema.rows ({rows!r}) is not the sum of the base-table row counts "
                f"({sum(table_rows.values())}): registry rows sum base tables only"
            )


def build_entry(entry: dict, manifest: dict, updated: str, *, allow_legacy: bool = False) -> dict:
    """Return a new entry dict: `entry` with all release fields moved together.

    Preserves existing key order; a download_url key that did not exist before
    is inserted immediately after attach_url.
    """
    manifest = normalize_manifest(manifest)
    dataset_id = _require(manifest, "dataset_id", "")
    if dataset_id != entry["id"]:
        raise ManifestError(
            f"manifest dataset_id {dataset_id!r} does not match entry id {entry['id']!r}"
        )
    revision = _require(manifest, "revision", "")
    if not isinstance(revision, str) or not REV_RE.match(revision):
        raise ManifestError(f"manifest revision must be a 40-hex commit oid, got {revision!r}")
    repo_id = _repo_id(_require(manifest, "repo", ""))
    files = _require(manifest, "files", "")
    if not isinstance(files, dict) or not files:
        raise ManifestError("manifest files must be a non-empty object")

    attach_file = _require(manifest, "attach_file", "")
    if attach_file not in files:
        raise ManifestError(f"attach_file {attach_file!r} not present in manifest files")
    def validate_file(name):
        record = files[name]
        if not isinstance(record, dict):
            raise ManifestError(f"files[{name!r}] must be an object")
        digest = _require(record, "sha256", f"files[{name!r}]")
        if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise ManifestError(f"files[{name!r}].sha256 must be 64 lowercase hex characters")
        size = _require(record, "bytes", f"files[{name!r}]")
        if type(size) is not int or size <= 0:
            raise ManifestError(f"files[{name!r}].bytes must be a positive int")
        return record

    att = validate_file(attach_file)
    attach_url = _pinned_url(repo_id, revision, attach_file, att.get("url"))

    dictionary_url = None
    dictionary_file = manifest.get("dictionary_file")
    if dictionary_file is None and entry.get("dictionary_url"):
        raise ManifestError("dictionary_file is required to advance an entry with a dictionary")
    if dictionary_file is not None:
        if dictionary_file not in files:
            raise ManifestError(f"dictionary_file {dictionary_file!r} not present in manifest files")
        dictionary = validate_file(dictionary_file)
        dictionary_url = _pinned_url(repo_id, revision, dictionary_file, dictionary.get("url"))

    schema = _require(manifest, "schema", "")
    rows = _require(schema, "rows", "schema")
    tables = _require(schema, "tables", "schema")
    check_base_table_inventory(schema, allow_legacy=allow_legacy)
    size_bytes = _require(schema, "size_bytes", "schema")
    if type(size_bytes) is not int or size_bytes <= 0:
        raise ManifestError(f"schema.size_bytes must be a positive int, got {size_bytes!r}")
    if size_bytes != att["bytes"]:
        raise ManifestError("schema.size_bytes must equal the attach file's byte size")

    coverage = _require(manifest, "coverage", "")
    data_date_range = _require(coverage, "data_date_range", "coverage")
    last_rebuilt = _require(coverage, "last_rebuilt", "coverage")

    new = dict(entry)  # preserves insertion order of existing keys
    new["rows"] = rows
    new["tables"] = tables
    size_gb = size_bytes / 1024**3
    # one decimal for normal files; small files keep enough precision not to
    # display as 0.0 GB (same convention as the historical updater)
    new["size_gb"] = round(size_gb, 1) if size_gb >= 0.1 else round(size_gb, 3)
    new["attach_url"] = attach_url
    if "download_url" in new:
        new["download_url"] = attach_url
    else:  # insert right after attach_url to keep the entry readable
        rebuilt = {}
        for k, v in new.items():
            rebuilt[k] = v
            if k == "attach_url":
                rebuilt["download_url"] = attach_url
        new = rebuilt
    if dictionary_url is not None:
        new["dictionary_url"] = dictionary_url
    new["data_date_range"] = data_date_range
    new["last_rebuilt"] = last_rebuilt
    new["updated"] = updated
    return new


def serialize(reg: dict, crlf: bool) -> bytes:
    text = json.dumps(reg, indent=2, ensure_ascii=True) + "\n"
    return text.replace("\n", "\r\n").encode() if crlf else text.encode()


def entry_diff(old: dict, new: dict, entry_id: str) -> str:
    a = json.dumps(old, indent=2, ensure_ascii=True).splitlines(keepends=True)
    b = json.dumps(new, indent=2, ensure_ascii=True).splitlines(keepends=True)
    diff = "".join(
        difflib.unified_diff(a, b, fromfile=f"{entry_id} (current)", tofile=f"{entry_id} (proposed)")
    )
    if diff and not diff.endswith("\n"):
        diff += "\n"
    return diff


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--manifest", type=Path, help="datapond-build release manifest JSON")
    ap.add_argument("--db", help=argparse.SUPPRESS)
    ap.add_argument("--id", help=argparse.SUPPRESS)
    ap.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY)
    ap.add_argument("--date", default=None, help="value for 'updated' (default: today)")
    ap.add_argument("--dry-run", action="store_true",
                    help="print a unified diff of the entry; write nothing")
    ap.add_argument("--allow-legacy-manifest", action="store_true",
                    help="admit a pre-0.1.7 manifest without separate schema.table_rows/"
                         "schema.views inventories (only for a historical release whose "
                         "counts are independently known to cover base tables only)")
    a = ap.parse_args(argv)

    if a.db:
        ap.error(
            "--db was removed: it updated counts/size/dates without moving the "
            "release URLs. Build a release manifest with datapond-build and pass "
            "--manifest release-manifest.json instead."
        )
    if not a.manifest:
        ap.error("--manifest is required")

    try:
        manifest = json.loads(a.manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        print(f"error: cannot read manifest {a.manifest}: {e}", file=sys.stderr)
        return 2

    raw = a.registry.read_bytes()
    crlf = b"\r\n" in raw
    reg = json.loads(raw.decode("utf-8"))

    updated = a.date or datetime.date.today().isoformat()
    try:
        manifest = normalize_manifest(manifest)
        dataset_id = _require(manifest, "dataset_id", "")
        if a.id and a.id != dataset_id:
            raise ManifestError(f"--id {a.id!r} does not match manifest dataset_id {dataset_id!r}")
        matches = [d for d in reg.get("databases", []) if d.get("id") == dataset_id]
        if len(matches) != 1:
            raise ManifestError(
                f"registry has {len(matches)} entries with id {dataset_id!r} (need exactly 1)"
            )
        old = matches[0]
        new = build_entry(old, manifest, updated, allow_legacy=a.allow_legacy_manifest)
    except ManifestError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1

    errors = validate_entry(new)
    if not errors:
        proposed = {**reg, "databases": [new if d is old else d for d in reg["databases"]]}
        errors = validate_registry(proposed)
    if errors:
        for e in errors:
            print(f"error: validation failed: {e}", file=sys.stderr)
        print("refusing to write registry.json", file=sys.stderr)
        return 1

    diff = entry_diff(old, new, dataset_id)
    if a.dry_run:
        sys.stdout.write(diff or f"no changes for {dataset_id}\n")
        print(f"dry run: {a.registry} not modified")
        return 0

    a.registry.write_bytes(serialize(proposed, crlf))
    sys.stdout.write(diff or f"no changes for {dataset_id}\n")
    print(f"updated registry entry for {dataset_id} (revision {manifest['revision']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
