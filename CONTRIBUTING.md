# Contributing to datapond

Thank you for your interest in adding a database to the datapond registry. This guide explains what makes a good datapond database, the technical requirements, and the submission process.

## What makes a good datapond database

datapond databases share a few properties:

- **Public data** -- the source data is freely available from a government agency, research institution, or FOIA release
- **Messy source files** -- the raw data is distributed as bulk downloads, fixed-width text, nested CSVs, XML dumps, or other formats that require significant cleaning to be useful
- **Broad research value** -- the data is useful to journalists, researchers, analysts, or the public
- **Large enough to benefit from DuckDB** -- typically millions of rows across multiple related tables

The goal is to take data that is technically public but practically inaccessible and make it instantly queryable.

## Requirements

Every datapond database must meet these requirements:

### 1. Reproducible build

Your GitHub repository must contain a build script (Python, R, shell, or similar) that:

- Downloads the raw source data
- Cleans, transforms, and loads it into DuckDB
- Produces a single `.duckdb` file as output
- Can be re-run to incorporate updates

We recommend [uv](https://docs.astral.sh/uv/) for managing Python dependencies
(`uv pip install`, `uv run`, `uv venv`) instead of `pip`.

### 2. DuckDB output

The final artifact is a single `.duckdb` file containing:

- All data tables with appropriate types and constraints
- A `_metadata` table with **one row per data table** (this is what
  `datapond.describe()` and the website read):
  - `table_name` -- the table this row describes
  - `description` -- one-line description of the table
  - `row_count` -- rows in that table
  - `column_count` -- columns in that table
  - `source_url` -- URL of the source data (optional but recommended)
  - `license` -- data license (optional but recommended)
  - `built_at` -- timestamp of the build (optional but recommended)

  Database-level facts (id, name, source, build date, totals, license) live in
  your `registry.json` entry, not in `_metadata`. `scripts/add_metadata.py`
  (below) creates a conforming `_metadata` table for you if one is missing.
- Clear, descriptive table and column names
- A `_columns` data dictionary table (see below)

#### Adding `_columns` and `DICTIONARY.md`

We provide a reusable script that adds a `_columns` table and generates a
`DICTIONARY.md` for any DuckDB database:

```bash
# From the registry repo
python scripts/add_metadata.py path/to/your-db.duckdb \
    --source-url https://source-agency.gov \
    --license "Public domain"
```

This auto-detects join columns, computes null percentages and example values,
and exports a readable Markdown data dictionary. See
[`scripts/add_metadata.py`](scripts/add_metadata.py) for details.

### 3. Hosted on Hugging Face

Upload the `.duckdb` file to a Hugging Face dataset repository. This enables remote attach via DuckDB's httpfs extension, local download via `huggingface_hub`, and version tracking.

**Step-by-step upload instructions:**

First, install the Hugging Face CLI and log in:

```bash
# recommended
curl -LsSf https://hf.co/cli/install.sh | bash

# or via Homebrew
brew install huggingface-cli
```

Create a Hugging Face token with **write** access at
[huggingface.co/settings/tokens](https://huggingface.co/settings/tokens), then
log in:

```bash
huggingface-cli login
```

Create a new dataset repository on Hugging Face:

```bash
huggingface-cli repo create your-dataset-name --type dataset
```

Clone the empty repo, copy your `.duckdb` file into it, and push:

```bash
git clone https://huggingface.co/datasets/YOUR_USER/your-dataset-name
cd your-dataset-name
cp /path/to/your-db.duckdb .
git lfs install
git lfs track "*.duckdb"
git add .gitattributes your-db.duckdb
git commit -m "Add database file"
git push
```

Alternatively, upload directly without cloning:

```bash
huggingface-cli upload YOUR_USER/your-dataset-name ./your-db.duckdb your-db.duckdb --repo-type dataset
```

After uploading, verify the file is accessible by constructing the direct URL:

```
https://huggingface.co/datasets/YOUR_USER/your-dataset-name/resolve/main/your-db.duckdb
```

That `/resolve/main/` URL is fine for your own smoke tests, but it is **not**
what goes in the registry.

#### Release URLs are immutable

Registry `attach_url`, `download_url` and Hugging Face `dictionary_url` values
must pin the exact release commit:

```
https://huggingface.co/datasets/YOUR_USER/your-dataset-name/resolve/<40-hex-revision>/your-db.duckdb
```

Get the revision after uploading with
`huggingface_hub.HfApi().dataset_info("YOUR_USER/your-dataset-name").sha`.
`/resolve/main/` is mutable -- the file it serves changes whenever the repo
does, so documented row counts and coverage silently stop matching the bytes
users fetch. CI (`scripts/validate_registry.py`) rejects `/resolve/main/`
URLs; its `RESOLVE_MAIN_ALLOWLIST` is empty and stays empty. GitHub
`dictionary_url` links should likewise pin a commit
(`.../blob/<commit>/DICTIONARY.md`) when the dictionary must match a release.

### 4. Documentation

Your GitHub repository must include a README with:

- Description of the data and its source
- Table schema documentation (table names, column descriptions)
- Example queries
- Build instructions
- Data license and citation information

## Submission process

1. **Build your database** following the requirements above
2. **Upload to Hugging Face** using the instructions in the "Hosted on Hugging Face" section above
3. **Verify remote attach works** by running these commands in DuckDB:
   ```sql
   INSTALL httpfs;
   LOAD httpfs;
   ATTACH 'https://huggingface.co/datasets/YOUR_USER/YOUR_DB/resolve/main/YOUR_DB.duckdb' AS db (READ_ONLY);
   SELECT * FROM db.information_schema.tables;
   SELECT * FROM db._metadata;
   ```
   Or verify with the Python client:
   ```python
   import duckdb
   con = duckdb.connect()
   con.install_extension("httpfs")
   con.load_extension("httpfs")
   con.execute("ATTACH 'https://huggingface.co/datasets/YOUR_USER/YOUR_DB/resolve/main/YOUR_DB.duckdb' AS db (READ_ONLY)")
   con.sql("SELECT * FROM db.information_schema.tables").show()
   ```
4. **Open a pull request** on this repository adding an entry to `registry.json`
5. **Fill out the validation checklist** in your PR description (see below)

### Registry entry format

Add your database to the `databases` array in `registry.json`:

```json
{
  "id": "your-db-id",
  "name": "Your Database Name",
  "category": "Health & Medicine",
  "description": "Brief description of what the database contains",
  "rows": 50000000,
  "tables": 12,
  "size_gb": 3.5,
  "source": "Source Agency or Organization",
  "source_url": "https://source-agency.gov/data",
  "github": "https://github.com/your-user/your-repo",
  "huggingface": "https://huggingface.co/datasets/your-user/your-dataset",
  "attach_url": "https://huggingface.co/datasets/your-user/your-dataset/resolve/<40-hex-revision>/your-db.duckdb",
  "download_url": "https://huggingface.co/datasets/your-user/your-dataset/resolve/<40-hex-revision>/your-db.duckdb",
  "dictionary_url": "https://huggingface.co/datasets/your-user/your-dataset/resolve/<40-hex-revision>/DICTIONARY.md",
  "data_date_range": "2009-2026",
  "last_rebuilt": "2026-01-15",
  "update_frequency": "Quarterly",
  "maintainer": "Your Name",
  "license": "Public domain",
  "updated": "2026-01-15"
}
```

### Metadata conventions

- `id` is what users type into `datapond.connect("...")`. Keep it short and lowercase (`[a-z0-9-]`). If it contains a hyphen, SQL that references the database must double-quote it (`"your-db-id".table`).
- `category` groups the entry on the website; reuse an existing category where one fits.
- `rows` is the sum over data tables only; `tables` counts data tables only (exclude `_metadata` and `_columns`).
- `attach_url` is **required**: the revision-pinned `.duckdb` URL that remote attach uses.
- `download_url` is **optional**: both released clients fall back to `attach_url` when it is absent (datapond-python `src/datapond/download.py` lines 50 and 175, `db.get("download_url") or db.get("attach_url")`; datapond-r `R/download.R` lines 283 and 295, `db$download_url %||% db$attach_url`). Set it only when the local-download artifact should differ from the attach artifact; otherwise it may simply repeat `attach_url` or be omitted.
- `data_date_range`, `last_rebuilt` and `updated` are honest freshness labels: `data_date_range` reflects the data actually in the file, not the source's nominal coverage; `last_rebuilt` is when the published artifact was built; `updated` is when the registry entry last changed. Dates are ISO (`YYYY-MM-DD`) and never in the future. If a source is stale or a series is closed, say so in `update_frequency`/`description` rather than implying freshness.
- All counts, sizes, dates and URLs in an entry must describe the **same release**. Never hand-edit counts for one release while URLs still point at another; update the whole entry from a release manifest (below).

### Product types

Registry entries are **native DuckDB catalog products**: a single attachable
`.duckdb` file with `_metadata` and `_columns` tables, served by the clients
via `attach_url`. That is the only product type `registry.json` lists.
Standalone CSV/SQLite packages (flat-file releases that are not attachable
DuckDB catalogs) are not registry entries; they live in their own Hugging Face
repositories with their own documentation and must not be added here unless a
conforming `.duckdb` catalog product is built for them.

### Provenance and release manifests

Every release should be reproducible from two records kept in the database's
GitHub repo:

- a **source manifest**: the exact source files used (URLs, retrieval dates,
  sizes/checksums where the source provides them), so the build consumes a
  frozen, named source edition rather than "whatever the agency serves today";
- a **build/release manifest** (produced by `datapond-build`): the built
  artifact's HF repo, immutable `revision`, per-file `sha256`/size/URL, build
  commit/command/environment, schema totals (`tables`, `rows`, `size_bytes`)
  and coverage (`data_date_range`, `last_rebuilt`).

Registry maintainers update an entry from that manifest in one atomic step:

```bash
python scripts/update_registry.py --manifest release-manifest.json --dry-run  # inspect the diff
python scripts/update_registry.py --manifest release-manifest.json           # write
python scripts/validate_registry.py                                          # same checks CI runs
```

The updater validates the proposed entry and the whole registry and refuses to
write on any failure, so counts, dates and release URLs always move together.

### Source rights evidence

"Public data" is a requirement, not an assumption. Record source-specific
rights evidence in the database's GitHub repo: the license or terms page URL,
what it permits (copying/redistribution), the date you checked it, and any
third-party content caveats (e.g. AMA CPT descriptions inside CMS files,
non-commercial terms like SCDB's CC BY-NC). The registry `license` field must
match that evidence, including caveats.

### Non-US datasets

Non-US public datasets are welcome. Admission turns on rights and
reproducibility, not geography — the acceptance gates below apply unchanged.
Because most non-US statistical agencies publish under a license rather than
as public domain, the rights evidence matters more, not less:

- **Explicit redistribution evidence.** Record the license or terms page URL,
  what it permits (copying, redistribution, derivative databases), the date
  checked, and the exact attribution the license requires. "Open data" badges
  are not evidence; the terms text is.
- **Attribution carried through.** Required attribution (e.g. Eurostat's
  reuse policy, UN CC BY 3.0 IGO, World Bank CC BY 4.0) must appear in the
  Hugging Face dataset card, the repo README, and the registry `license`
  field — scoped to the dataset actually redistributed, not the agency as a
  whole. A permission for one product is not a permission for the publisher's
  whole catalog.
- **Sources that do not permit mirroring stay link-only.** Where terms
  restrict bulk redistribution (for example, OECD's terms for some products),
  the registry can reference the source but must not mirror rows until those
  specific restrictions are resolved in writing.
- **Geography and units documented.** Non-US identifiers (NUTS regions, ISO3
  codes, supranational aggregates) must be documented in `_columns` and the
  dictionary, aggregates must be distinguishable from member geographies, and
  units/currencies must be explicit.
- **English documentation.** Table and column descriptions, the dictionary
  and the README must be in English, whatever the source language; keep
  original-language field names where they are the stable source identifiers,
  with translations in the descriptions.

Both product types (native DuckDB catalog entries and standalone CSV/SQLite
packages) are open to non-US data under the same rules.

### Acceptance gates

A registry change for a new or refreshed release is accepted when all of these
hold (link evidence in the PR):

1. **Exact source manifest** -- the build consumed named, frozen source files.
2. **Reproducible build** -- the build script in the GitHub repo runs end to
   end and produces the released artifact.
3. **Schema/row checks** -- `_metadata` row counts sum to the registry `rows`;
   `tables` matches; coverage dates match the data.
4. **Released client checks** -- the entry works through the released Python
   and R clients (connect/attach, describe, download), not just raw DuckDB.
5. **Anonymous access verification** -- the pinned `attach_url` (and
   `download_url`/HF `dictionary_url`) answer an unauthenticated ranged
   request with HTTP 206 (e.g. `curl -s -o /dev/null -w '%{http_code}' -r 0-15 <url>`).
6. **Honest freshness labels** -- `data_date_range`, `last_rebuilt`,
   `updated` and `update_frequency` describe the actual release.
7. **CI green** -- `scripts/validate_registry.py` and the unit tests pass.

## Validation checklist

Include this checklist in your PR description:

- [ ] `.duckdb` file loads without errors
- [ ] Remote attach via httpfs works from the `attach_url`
- [ ] `_metadata` table exists with one row per data table (`table_name`, `description`, `row_count`, `column_count`)
- [ ] `_columns` table exists (run `scripts/add_metadata.py`)
- [ ] `datapond.describe("your-db-id")` prints your tables (test with a local registry override if the PR is not merged yet)
- [ ] All tables have descriptive column names (no `col1`, `field_a`)
- [ ] Row count in registry matches actual data (sum of data tables; `tables` excludes `_metadata`/`_columns`)
- [ ] `data_date_range` matches the min/max dates actually in the file
- [ ] README's quick-start example uses the exact registry `id`
- [ ] Known data-quality caveats (dirty dates, suppression, double counting) are documented in the README
- [ ] Build script is included in the GitHub repo and runs end-to-end
- [ ] README includes table documentation and example queries
- [ ] License is specified and accurate
- [ ] Data is sourced from a public, freely available source

## Suggested datasets

The following public datasets would make great additions to the registry. If you're looking for a project, consider building one of these:

- **SEC EDGAR** -- corporate filings, financial statements, insider trading
- **Census ACS** -- American Community Survey microdata and summary tables
- **BLS** -- Bureau of Labor Statistics employment, wages, prices
- **EPA** -- emissions, water quality, facility compliance, Superfund sites
- **USDA** -- crop production, food safety, agricultural census
- **DOT** -- aviation, highway safety, pipeline incidents, railroad data
- **NOAA** -- weather observations, climate data, severe storm events
- **USPTO** -- patent grants, trademark registrations, assignment records
- **FDIC** -- bank financial data, branch locations, failures
- **HUD** -- housing, fair market rents, public housing authorities
- **NHTSA** -- vehicle recalls, complaints, crash data
- **FBI UCR** -- Uniform Crime Reporting data

## Questions?

Open an issue on this repository or start a discussion. We're happy to help you scope and build a new database.
