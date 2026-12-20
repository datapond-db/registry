#!/usr/bin/env python3
"""Validate registry.json. Exits nonzero on any failure.

Usage: python scripts/validate_registry.py [path/to/registry.json]

Rules (shared with update_registry.py via registry_validation.py):
- object with a "databases" list; unique ids
- required fields present with correct types; rows/tables positive ints;
  size_gb > 0; ISO last_rebuilt/updated not in the future; data_date_range
  mentions a 4-digit year
- all URLs https (source_url may be http only via the documented
  SOURCE_URL_HTTP_ALLOWLIST); github on github.com; huggingface/attach_url/
  download_url on huggingface.co; dictionary_url on huggingface.co or
  github.com
- HF attach_url/download_url/dictionary_url must be immutable
  /resolve/<40-hex-revision>/ URLs. /resolve/main/ is allowed only for ids in
  registry_validation.RESOLVE_MAIN_ALLOWLIST, which is empty (all legacy
  entries were pinned 2026-12-20, evidence/pinning-20261220.json) and must
  stay empty.
- download_url is optional: both released clients fall back to attach_url
  (see registry_validation module docstring for file/line citations).

Deterministic; no network access. Run in CI on every push/PR.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from registry_validation import validate_registry  # noqa: E402

DEFAULT = Path(__file__).resolve().parent.parent / "registry.json"


def main(argv: list[str]) -> int:
    path = Path(argv[1]) if len(argv) > 1 else DEFAULT
    try:
        reg = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        print(f"FAIL: cannot read {path}: {e}", file=sys.stderr)
        return 2
    errors = validate_registry(reg)
    if errors:
        for e in errors:
            print(f"FAIL: {e}", file=sys.stderr)
        print(f"{len(errors)} error(s) in {path}", file=sys.stderr)
        return 1
    n = len(reg["databases"])
    print(f"OK: {path} valid ({n} entries)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
