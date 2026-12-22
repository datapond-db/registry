"""Unit tests for the manifest-driven updater and the shared validation rules.

Deterministic, no network: everything runs against fixture registries and
fixture manifests in tmp_path.
"""
import copy
import datetime
import json

import pytest

import registry_validation as rv
import update_registry as up
from registry_validation import effective_today, validate_entry, validate_registry

REV = "a" * 40
REPO = "Nason/example-database"
HF = f"https://huggingface.co/datasets/{REPO}"


def make_entry(**over):
    e = {
        "id": "example",
        "name": "Example Database",
        "category": "Testing",
        "description": "Fixture entry.",
        "rows": 100,
        "tables": 2,
        "size_gb": 0.5,
        "source": "Example Agency",
        "source_url": "https://example.gov/data",
        "github": "https://github.com/ian-nason/example-database",
        "huggingface": HF,
        "attach_url": f"{HF}/resolve/{REV}/example.duckdb",
        "dictionary_url": f"{HF}/resolve/{REV}/DICTIONARY.md",
        "data_date_range": "2000-2026",
        "last_rebuilt": "2026-01-01",
        "update_frequency": "Annual",
        "maintainer": "Ian Nason",
        "license": "Public domain",
        "updated": "2026-01-01",
        "download_url": f"{HF}/resolve/{REV}/example.duckdb",
    }
    e.update(over)
    return e


def make_second_entry():
    return make_entry(
        id="other",
        github="https://github.com/ian-nason/other-database",
        huggingface="https://huggingface.co/datasets/Nason/other-database",
        attach_url=f"https://huggingface.co/datasets/Nason/other-database/resolve/{REV}/other.duckdb",
        dictionary_url=f"https://huggingface.co/datasets/Nason/other-database/resolve/{REV}/DICTIONARY.md",
        download_url=f"https://huggingface.co/datasets/Nason/other-database/resolve/{REV}/other.duckdb",
    )


NEW_REV = "b" * 40


def make_manifest(**over):
    m = {
        "manifest_version": 1,
        "dataset_id": "example",
        "repo": REPO,
        "revision": NEW_REV,
        "files": {
            "example.duckdb": {
                "sha256": "c" * 64,
                "bytes": 2 * 1024**3,
                "url": f"{HF}/resolve/{NEW_REV}/example.duckdb",
            },
            "DICTIONARY.md": {
                "sha256": "d" * 64,
                "bytes": 1234,
                "url": f"{HF}/resolve/{NEW_REV}/DICTIONARY.md",
            },
        },
        "attach_file": "example.duckdb",
        "dictionary_file": "DICTIONARY.md",
        "source": {"note": "extra keys are tolerated"},
        "build": {"commit": "e" * 40, "command": "make", "environment": "ci",
                  "built_at": "2026-12-01T00:00:00Z"},
        "schema": {"tables": 3, "rows": 250, "size_bytes": 2 * 1024**3,
                   "table_rows": {"a": 100, "b": 100, "c": 50}, "views": []},
        "coverage": {"data_date_range": "2000-2026", "last_rebuilt": "2026-12-01"},
        "rights": {"license": "Public domain"},
    }
    m.update(over)
    return m


@pytest.fixture
def fixture_registry(tmp_path):
    reg_path = tmp_path / "registry.json"
    reg = {"databases": [make_entry(), make_second_entry()]}
    reg_path.write_text(json.dumps(reg, indent=2, ensure_ascii=True) + "\n")
    return reg_path


def write_manifest(tmp_path, manifest):
    p = tmp_path / "release-manifest.json"
    p.write_text(json.dumps(manifest))
    return p


def run(reg_path, manifest_path, *extra):
    return up.main(["--manifest", str(manifest_path), "--registry", str(reg_path),
                    "--date", "2026-12-20", *extra])


# ---------------------------------------------------------------- happy path

def test_manifest_update_happy_path(tmp_path, fixture_registry, capsys):
    mpath = write_manifest(tmp_path, make_manifest())
    assert run(fixture_registry, mpath) == 0
    reg = json.loads(fixture_registry.read_text())
    e = next(d for d in reg["databases"] if d["id"] == "example")
    assert e["rows"] == 250
    assert e["tables"] == 3
    assert e["size_gb"] == 2.0
    assert e["attach_url"] == f"{HF}/resolve/{NEW_REV}/example.duckdb"
    assert e["download_url"] == e["attach_url"]
    assert e["dictionary_url"] == f"{HF}/resolve/{NEW_REV}/DICTIONARY.md"
    assert e["data_date_range"] == "2000-2026"
    assert e["last_rebuilt"] == "2026-12-01"
    assert e["updated"] == "2026-12-20"
    # untouched fields and the other entry are preserved
    assert e["name"] == "Example Database"
    other = next(d for d in reg["databases"] if d["id"] == "other")
    assert other == make_second_entry()
    assert validate_registry(reg) == []


def test_urls_move_together(tmp_path, fixture_registry):
    """No write may advance counts while any release URL stays on the old rev."""
    mpath = write_manifest(tmp_path, make_manifest())
    assert run(fixture_registry, mpath) == 0
    e = next(d for d in json.loads(fixture_registry.read_text())["databases"]
             if d["id"] == "example")
    for field in ("attach_url", "download_url", "dictionary_url"):
        assert f"/resolve/{NEW_REV}/" in e[field], field
        assert REV not in e[field], field


def test_key_order_preserved_and_download_url_inserted(tmp_path, fixture_registry):
    reg = json.loads(fixture_registry.read_text())
    # drop download_url from the fixture entry to exercise insertion
    reg["databases"][0].pop("download_url")
    keys_before = list(reg["databases"][0].keys())
    fixture_registry.write_text(json.dumps(reg, indent=2) + "\n")
    mpath = write_manifest(tmp_path, make_manifest())
    assert run(fixture_registry, mpath) == 0
    e = json.loads(fixture_registry.read_text())["databases"][0]
    keys_after = list(e.keys())
    i = keys_after.index("attach_url")
    assert keys_after[i + 1] == "download_url"
    assert [k for k in keys_after if k != "download_url"] == keys_before


def test_dry_run_prints_diff_and_writes_nothing(tmp_path, fixture_registry, capsys):
    before = fixture_registry.read_bytes()
    mpath = write_manifest(tmp_path, make_manifest())
    assert run(fixture_registry, mpath, "--dry-run") == 0
    out = capsys.readouterr().out
    assert "--- example (current)" in out and "+++ example (proposed)" in out
    assert '"rows": 250' in out
    assert fixture_registry.read_bytes() == before


# ------------------------------------------------------- newline conventions

def test_lf_registry_stays_lf(tmp_path, fixture_registry):
    mpath = write_manifest(tmp_path, make_manifest())
    assert run(fixture_registry, mpath) == 0
    raw = fixture_registry.read_bytes()
    assert b"\r\n" not in raw and raw.endswith(b"\n")


def test_crlf_registry_stays_crlf(tmp_path, fixture_registry):
    lf = fixture_registry.read_bytes()
    fixture_registry.write_bytes(lf.replace(b"\n", b"\r\n"))
    mpath = write_manifest(tmp_path, make_manifest())
    assert run(fixture_registry, mpath) == 0
    raw = fixture_registry.read_bytes()
    assert b"\n" not in raw.replace(b"\r\n", b"")  # every newline is CRLF
    assert b"\r\n" in raw


# ------------------------------------------------------------ refusal paths

def refused(tmp_path, fixture_registry, manifest):
    before = fixture_registry.read_bytes()
    mpath = write_manifest(tmp_path, manifest)
    rc = run(fixture_registry, mpath)
    assert fixture_registry.read_bytes() == before, "registry must not change on failure"
    return rc


def test_rejects_main_revision(tmp_path, fixture_registry):
    assert refused(tmp_path, fixture_registry, make_manifest(revision="main")) != 0


def test_rejects_short_revision(tmp_path, fixture_registry):
    assert refused(tmp_path, fixture_registry, make_manifest(revision="abc123")) != 0


def test_rejects_unknown_dataset_id(tmp_path, fixture_registry):
    assert refused(tmp_path, fixture_registry, make_manifest(dataset_id="nope")) != 0


def test_rejects_attach_file_missing_from_files(tmp_path, fixture_registry):
    assert refused(tmp_path, fixture_registry, make_manifest(attach_file="missing.duckdb")) != 0


def test_rejects_url_mismatching_revision(tmp_path, fixture_registry):
    m = make_manifest()
    m["files"]["example.duckdb"]["url"] = f"{HF}/resolve/main/example.duckdb"
    assert refused(tmp_path, fixture_registry, m) != 0


def test_rejects_nonpositive_rows(tmp_path, fixture_registry):
    m = make_manifest()
    m["schema"]["rows"] = 0
    assert refused(tmp_path, fixture_registry, m) != 0


def test_rejects_future_last_rebuilt(tmp_path, fixture_registry):
    m = make_manifest()
    m["coverage"]["last_rebuilt"] = "2099-01-01"
    assert refused(tmp_path, fixture_registry, m) != 0


def test_rejects_missing_coverage(tmp_path, fixture_registry):
    m = make_manifest()
    del m["coverage"]
    assert refused(tmp_path, fixture_registry, m) != 0


@pytest.mark.parametrize("name", ["example.duckdb", "DICTIONARY.md"])
@pytest.mark.parametrize("key,value", [("sha256", None), ("sha256", "bad"),
                                       ("bytes", True), ("bytes", 0)])
def test_rejects_invalid_file_identity(tmp_path, fixture_registry, name, key, value):
    m = make_manifest()
    m["files"][name][key] = value
    assert refused(tmp_path, fixture_registry, m) != 0


def test_missing_dictionary_cannot_keep_previous_release(tmp_path, fixture_registry):
    assert refused(tmp_path, fixture_registry, make_manifest(dictionary_file=None)) != 0


def test_rejects_inconsistent_artifact_size(tmp_path, fixture_registry):
    m = make_manifest()
    m["schema"]["size_bytes"] += 1
    assert refused(tmp_path, fixture_registry, m) != 0


def test_rejects_duplicate_file_records(tmp_path, fixture_registry):
    m = make_manifest()
    m["files"] = [dict(name=name, **record) for name, record in m["files"].items()]
    m["files"].append(dict(m["files"][0]))
    assert refused(tmp_path, fixture_registry, m) != 0


def test_rejects_conflicting_verified_revision(tmp_path, fixture_registry):
    assert refused(tmp_path, fixture_registry,
                   make_manifest(verified={"revision": REV})) != 0


def test_db_mode_removed_with_pointer_to_manifest(tmp_path, fixture_registry, capsys):
    with pytest.raises(SystemExit) as exc:
        up.main(["--db", "x.duckdb", "--registry", str(fixture_registry)])
    assert exc.value.code == 2
    assert "--manifest" in capsys.readouterr().err


# ------------------------------------------------- validation rules directly

@pytest.mark.parametrize("field,value", [
    ("attach_url", f"http://huggingface.co/datasets/{REPO}/resolve/{REV}/x.duckdb"),
    ("attach_url", f"https://example.com/datasets/{REPO}/resolve/{REV}/x.duckdb"),
    ("attach_url", f"{HF}/resolve/main/example.duckdb"),
    ("attach_url", f"{HF}/resolve/v1.2/example.duckdb"),
    ("download_url", f"{HF}/resolve/main/example.duckdb"),
    ("dictionary_url", f"{HF}/resolve/main/DICTIONARY.md"),
    ("dictionary_url", "https://example.com/DICTIONARY.md"),
    ("github", "https://gitlab.com/x/y"),
    ("huggingface", "https://github.com/x/y"),
    ("source_url", "http://example.gov/data"),  # http allowed only via allowlist
    ("rows", 0),
    ("rows", -5),
    ("rows", 10.5),
    ("rows", True),
    ("tables", 0),
    ("size_gb", 0),
    ("size_gb", -1.0),
    ("last_rebuilt", "not-a-date"),
    ("last_rebuilt", "2099-01-01"),
    ("updated", "2099-01-01"),
    ("data_date_range", "recent-ish"),
    ("name", ""),
    ("id", "Bad_ID"),
])
def test_validate_entry_rejects(field, value):
    assert validate_entry(make_entry(**{field: value})) != []


def test_validate_entry_rejects_missing_required_field():
    e = make_entry()
    del e["attach_url"]
    assert any("attach_url" in msg for msg in validate_entry(e))


def test_validate_entry_accepts_fixture():
    assert validate_entry(make_entry()) == []


def test_validate_registry_rejects_duplicate_ids():
    reg = {"databases": [make_entry(), copy.deepcopy(make_entry())]}
    assert any("duplicate id" in msg for msg in validate_registry(reg))


def test_validate_registry_rejects_non_list():
    assert validate_registry({"databases": {}}) != []


def test_scdb_http_source_url_allowlisted():
    """scdb.wustl.edu serves no https endpoint; the documented allowlist
    admits exactly that one http source_url."""
    e = make_entry(id="scdb", source_url="http://scdb.wustl.edu/data.php")
    assert validate_entry(e) == []


# ---------------------------------------------------------------------------
# interop: the exact shape datapond-build >=0.1.5 writes (hf_repo, files list,
# schema.total_rows, verified block) must drive an update unmodified.


def make_build_manifest(verified=True):
    m = {
        "manifest_version": 1,
        "dataset_id": "example",
        "hf_repo": REPO,
        "attach_file": "example.duckdb",
        "dictionary_file": "DICTIONARY.md",
        "files": [
            {"name": "example.duckdb", "role": "database", "sha256": "c" * 64, "bytes": 2_000_000},
            {"name": "DICTIONARY.md", "role": "dictionary", "sha256": "d" * 64, "bytes": 4_321},
        ],
        "sources": {"edition": "2026-12"},
        "build": {"git_commit": "e" * 40, "command": "python build.py",
                  "environment": "py3.12", "built_at": "2026-12-20T18:00:00Z"},
        "schema": {"tables": 3, "total_rows": 250, "table_rows": {"a": 100, "b": 100, "c": 50},
                   "views": []},
        "coverage": {"data_date_range": "2001-2026"},
        "rights": {"license": "other", "license_name": "public-domain", "license_link": None},
    }
    if verified:
        m["verified"] = {
            "revision": NEW_REV,
            "data_revision": "f" * 40,
            "verified_at": "2026-12-20T18:05:00Z",
            "methods": {"example.duckdb": "lfs-sha256", "DICTIONARY.md": "git-blob-sha1"},
            "urls": {
                "example.duckdb": f"{HF}/resolve/{NEW_REV}/example.duckdb",
                "DICTIONARY.md": f"{HF}/resolve/{NEW_REV}/DICTIONARY.md",
            },
        }
    return m


def test_datapond_build_verified_manifest_drives_update(tmp_path, fixture_registry):
    mpath = write_manifest(tmp_path, make_build_manifest())
    assert run(fixture_registry, mpath, "--date", "2026-12-20") == 0
    e = next(d for d in json.loads(fixture_registry.read_text())["databases"]
             if d["id"] == "example")
    assert e["rows"] == 250 and e["tables"] == 3
    assert e["attach_url"] == f"{HF}/resolve/{NEW_REV}/example.duckdb"
    assert e["download_url"] == e["attach_url"]
    assert e["dictionary_url"] == f"{HF}/resolve/{NEW_REV}/DICTIONARY.md"
    assert e["data_date_range"] == "2001-2026"
    assert e["last_rebuilt"] == "2026-12-20"  # from build.built_at
    assert e["updated"] == "2026-12-20"
    assert e["size_gb"] == round(2_000_000 / 1024**3, 3)  # from attach file bytes
    errs = validate_registry(json.loads(fixture_registry.read_text()))
    assert errs == []


def test_unverified_build_manifest_is_refused(tmp_path, fixture_registry):
    before = fixture_registry.read_bytes()
    mpath = write_manifest(tmp_path, make_build_manifest(verified=False))
    assert run(fixture_registry, mpath) != 0
    assert fixture_registry.read_bytes() == before


def test_null_build_dictionary_cannot_keep_previous_release(tmp_path, fixture_registry):
    m = make_build_manifest()
    m["dictionary_file"] = None
    m["files"] = [m["files"][0]]
    m["verified"]["urls"].pop("DICTIONARY.md")
    assert refused(tmp_path, fixture_registry, m) != 0


# ---------------------------------------------------------------------------
# UTC/local midnight boundary: a build finishing after UTC midnight must not
# read as a "future" date, and no release gets backdated to pass validation.


def test_effective_today_takes_utc_when_utc_is_ahead_of_local():
    # 23:30 in UTC-5 on Dec 20: in UTC it is already Dec 21.
    now = datetime.datetime(2026, 12, 20, 23, 30,
                            tzinfo=datetime.timezone(datetime.timedelta(hours=-5)))
    assert effective_today(now) == datetime.date(2026, 12, 21)


def test_effective_today_takes_local_when_local_is_ahead_of_utc():
    # 00:30 in UTC+13 on Dec 21: in UTC it is still Dec 20.
    now = datetime.datetime(2026, 12, 21, 0, 30,
                            tzinfo=datetime.timezone(datetime.timedelta(hours=13)))
    assert effective_today(now) == datetime.date(2026, 12, 21)


def test_utc_dated_build_validates_at_the_midnight_boundary():
    """The repaired defect: a UTC last_rebuilt one day ahead of the local
    calendar was rejected as "future" by the local-date clock. The effective
    clock accepts it; a date beyond today in BOTH clocks still fails."""
    now = datetime.datetime(2026, 12, 20, 23, 30,
                            tzinfo=datetime.timezone(datetime.timedelta(hours=-5)))
    entry = make_entry(last_rebuilt="2026-12-21", updated="2026-12-21")
    assert validate_entry(entry, today=now.date()) != []          # old local-only clock
    assert validate_entry(entry, today=effective_today(now)) == []
    beyond = make_entry(last_rebuilt="2026-12-22")
    assert validate_entry(beyond, today=effective_today(now)) != []


def test_validate_entry_default_clock_is_effective_today(monkeypatch):
    monkeypatch.setattr(rv, "effective_today", lambda: datetime.date(2026, 12, 21))
    assert rv.validate_entry(make_entry(last_rebuilt="2026-12-21",
                                        updated="2026-12-21")) == []
    assert rv.validate_entry(make_entry(last_rebuilt="2026-12-22")) != []


# ---------------------------------------------------------------------------
# substantive vs technical table counting (the dol-h2b 7-vs-5 defect)


def test_rejects_table_counts_that_include_technical_relations(tmp_path, fixture_registry, capsys):
    m = make_build_manifest()
    m["schema"] = {"tables": 5, "total_rows": 317,
                   "table_rows": {"a": 100, "b": 100, "c": 50,
                                  "_metadata": 7, "_columns": 60}}
    assert refused(tmp_path, fixture_registry, m) != 0
    err = capsys.readouterr().err
    assert "technical relations" in err and "_metadata" in err


def test_rejects_tables_count_disagreeing_with_enumeration(tmp_path, fixture_registry):
    m = make_build_manifest()
    m["schema"]["tables"] = 7  # enumeration lists 3 substantive tables
    assert refused(tmp_path, fixture_registry, m) != 0


def test_rejects_rows_disagreeing_with_enumeration(tmp_path, fixture_registry):
    m = make_build_manifest()
    m["schema"]["total_rows"] = 999  # a+b+c = 250
    assert refused(tmp_path, fixture_registry, m) != 0


def test_manifest_without_table_enumeration_is_refused(tmp_path, fixture_registry, capsys):
    """Counts the updater cannot trace to a base-table inventory are refused:
    a self-consistent tables/rows pair that silently mixed in views is exactly
    what let the census-cbp and nces-ccd counts into the registry."""
    m = make_build_manifest()
    del m["schema"]["table_rows"]
    assert refused(tmp_path, fixture_registry, m) != 0
    assert "base-table and view inventories" in capsys.readouterr().err


def test_manifest_without_view_inventory_is_refused(tmp_path, fixture_registry, capsys):
    m = make_build_manifest()
    del m["schema"]["views"]
    assert refused(tmp_path, fixture_registry, m) != 0
    assert "base-table and view inventories" in capsys.readouterr().err


def test_allow_legacy_manifest_admits_pre_017_shape(tmp_path, fixture_registry):
    """Backward compatibility is explicit, never silent: the historical shape
    passes only with --allow-legacy-manifest."""
    m = make_build_manifest()
    del m["schema"]["table_rows"]
    del m["schema"]["views"]
    mpath = write_manifest(tmp_path, m)
    assert run(fixture_registry, mpath, "--allow-legacy-manifest") == 0
    e = next(d for d in json.loads(fixture_registry.read_text())["databases"]
             if d["id"] == "example")
    assert e["rows"] == 250 and e["tables"] == 3


def test_rejects_view_counted_as_base_table(tmp_path, fixture_registry, capsys):
    """census-cbp regression: the view must not appear in table_rows at all."""
    m = make_build_manifest()
    m["schema"]["table_rows"]["county_all_industries"] = 23090
    m["schema"]["views"] = ["county_all_industries"]
    m["schema"]["tables"] = 4
    m["schema"]["total_rows"] = 250 + 23090
    assert refused(tmp_path, fixture_registry, m) != 0
    err = capsys.readouterr().err
    assert "overlap" in err and "county_all_industries" in err


def test_views_present_and_disjoint_pass(tmp_path, fixture_registry):
    m = make_build_manifest()
    m["schema"]["views"] = ["summary_view", "by_year"]
    mpath = write_manifest(tmp_path, m)
    assert run(fixture_registry, mpath) == 0
    e = next(d for d in json.loads(fixture_registry.read_text())["databases"]
             if d["id"] == "example")
    assert e["rows"] == 250 and e["tables"] == 3  # views never summed


def test_rejects_non_list_views(tmp_path, fixture_registry):
    m = make_build_manifest()
    m["schema"]["views"] = {"v": 1}
    assert refused(tmp_path, fixture_registry, m) != 0
