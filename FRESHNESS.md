# Independent source freshness review — December 20, 2026

Evidence: [remote SQL and released-client receipts](docs/audit-2026-12-20/verification.json), [independent browser source checks](docs/audit-2026-12-20/browser-source-checks.md).

Codex independently audited Claude's December 20 handoff. All 37 catalog artifacts were anonymously reachable, and remote SQL returned exactly the registry's substantive row and table counts. All dictionaries were reachable at immutable URLs. For the 11 new/refreshed releases, manifest file sizes and available content hashes matched the public objects. These are release-integrity checks, not certification that every upstream dataset is current or substantively error-free.

Eight native datasets were refreshed and three added by Claude. The independent audit additionally published Python 0.1.8, recovered and published the standalone ACO package, corrected FJC's manifest dataset ID without changing database bytes, tightened registry admission, and corrected stale O*NET/DME catalog descriptions. Python 0.1.8 with DuckDB 2.0.1 and official CRAN datapond 0.1.1 with DuckDB 1.5.5 passed remote queries for all 11 new/refreshed native releases.

Source evidence is labeled by strength below. Claude's 32 bounded source receipts were reviewed; Codex separately used a real browser for Open Payments, IPEDS, ICE and CBP. A page timestamp, unchanged edition label, equal file size or sign-in redirect is not a full payload-identity check. QCEW was excluded from source checks.

| ID | Disposition | Evidence and remaining work |
|---|---|---|
| eoir | REFRESHED / PUBLISHED | New source edition or payload published by Claude; independent remote counts and object identities verified. See the original promotion receipt for source reconciliation. |
| ice | EDITION CONFIRMED; PAYLOAD COMPARISON OPEN | Independent browser check reached the original-data page: latest raw release still early August 2026. New processed GitHub commits do not alone prove changed raw inputs. Compare the nine observed Box archives with the build source lock. |
| fec | REFRESH NEEDED | Claude established changed source rows in 16 files. November 9 remains the published snapshot, not the latest source. A resource-admitted rebuild remains actionable; no blanket 2 GiB cap or new push approval was imposed by the user. |
| clinicaltrials | ACCESS BLOCKED | AACT sign-in redirects do not establish source equality. Retained archive is a historical snapshot; new source credentials/access remain necessary. |
| cms-medicare | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. data.cms.gov DCAT-US 3 catalog (3,582 records, catalog modified 2026-12-18) parsed from a single gzip GET of data.json. Latest edition(s): CY2024 (record ...2024-12-01, modified 2026-05-21) for all three views. Latest ye |
| cms-stars | ADDED / PUBLISHED | New native product published by Claude; independent remote counts and object identities verified. Preserve edition-specific coverage. |
| openpayments | EDITION CONFIRMED; PAYLOAD COMPARISON OPEN | Independent browser check: PY2025 latest; next scheduled update January 2027. Active PY2019–2025 ZIP names carry P06302026_06032026. API 403 is no longer a blanket source-access blocker. Payload equality across all years has not been re-proved. |
| dol-visas | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. HEADs of the five pinned FY2026 files plus FY2027 Q1 probes and the performance page scanned for FY2027 announcements. |
| ipeds-db | INVENTORY ACCESS RESTORED; RECONCILIATION OPEN | Independent browser session reached Complete Data Files via Main menu. Latest year is 2025; 13 unique visible file IDs across 15 rows. Historical 496-partition identity reconciliation remains unfinished; session access is not an external blocker here. |
| fjc | REFRESHED / PUBLISHED | New source edition or payload published by Claude; independent remote counts and object identities verified. See the original promotion receipt for source reconciliation. |
| cbp | REFRESH NEEDED; INVENTORY ACCESS RESTORED | Independent browser check lists September 2026 apprehensions, October 2026 inadmissibles, and FY2025 encounters. Raw links are available. Reconcile overlapping FY2025 sources; do not substitute processed parquets for the existing raw-source product. |
| ussc | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. FY2025 file headers recorded; FY2026 file probed by URL pattern and page scanned. |
| cook-sao | CLOSED SERIES; METADATA CHECK | Closed through December 30, 2024. Portal rowsUpdatedAt is April 2, 2026. No full payload equality claim. |
| fjc-judges | REFRESHED / PUBLISHED | New source edition or payload published by Claude; independent remote counts and object identities verified. See the original promotion receipt for source reconciliation. |
| scdb | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. Release ids scraped from data.php; 2026_01 citation-unit zips HEADed; 2026_02 probed. |
| open-policing | PARTIAL REVISION CHECK | Listing and three representative archive headers were checked. This is not a complete per-jurisdiction byte comparison. |
| courtlistener | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. S3 list-type=2 sampled by prefix. sep30_present=True, newer_dates=False, filepath_xml_scan/opinion-contents objects present=False. Help page confirms the announcement: filepath_xml_scan column and the Opinion Contents fi |
| onet | REFRESHED / PUBLISHED | New source edition or payload published by Claude; independent remote counts and object identities verified. See the original promotion receipt for source reconciliation. |
| qcew | HOLD | No BLS source requests or automation. Only the existing public DuckDB artifact was queried. |
| fars | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. 2024 ARF zip ETag/length compared to source-lock; Final-naming probed; nhtsa.gov file-browser folder page scanned for file names. |
| sahie | PAYLOAD IDENTITY REPORTED | Claude receipt reports the 2024 source byte-identical; independent audit verified published artifact SQL counts, not a second source download. |
| ice-287g | PROCESSED INPUTS UNCHANGED | Claude compared all 12 processed data/cache Git blobs. New agreement PDFs are separate from the current processed product. |
| ice-reference | REFRESHED / PUBLISHED | New source edition or payload published by Claude; independent remote counts and object identities verified. See the original promotion receipt for source reconciliation. |
| ice-detention-management | PROCESSED INPUTS UNCHANGED | Claude compared upstream commits: workflow and renv.lock only. Source data ZIP unchanged. |
| uscis | SOURCE REVISION UNCHANGED | Claude source HEAD equals the pinned source commit. |
| medicaid-enrollment | REFRESHED / PUBLISHED | New source edition or payload published by Claude; independent remote counts and object identities verified. See the original promotion receipt for source reconciliation. |
| cms-dmepos-geography | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. data.cms.gov DCAT-US 3 catalog (3,582 records, catalog modified 2026-12-18) parsed from a single gzip GET of data.json. Latest edition(s): CY2024 (modified 2026-07-23). No CY2025 record; RY26 P05 dy24 file HEAD 200 (Last |
| cms-dmepos-suppliers | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. data.cms.gov DCAT-US 3 catalog (3,582 records, catalog modified 2026-12-18) parsed from a single gzip GET of data.json. Latest edition(s): CY2024 (modified 2026-07-23). No CY2025 record. Per-record modified dates and dis |
| cms-dmepos-referrers | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. data.cms.gov DCAT-US 3 catalog (3,582 records, catalog modified 2026-12-18) parsed from a single gzip GET of data.json. Latest edition(s): CY2024 (modified 2026-07-23). No CY2025 record. Per-record modified dates and dis |
| cms-dmepos-supplier-services | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. data.cms.gov DCAT-US 3 catalog (3,582 records, catalog modified 2026-12-18) parsed from a single gzip GET of data.json. Latest edition(s): CY2024 (modified 2026-07-23). No CY2025 record. Per-record modified dates and dis |
| cms-dmepos-directory | REFRESHED / PUBLISHED | New source edition or payload published by Claude; independent remote counts and object identities verified. See the original promotion receipt for source reconciliation. |
| cms-dmepos-market | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. data.cms.gov DCAT-US 3 catalog (3,582 records, catalog modified 2026-12-18) parsed from a single gzip GET of data.json. Latest edition(s): 2025-12-01 edition, modified 2026-06-10 (both CBSA and State-County). Matches the |
| cms-dmepos-fees-2026 | EDITION/HEADER CHECK | 2026 quarterly release headers unchanged in Claude receipts; 2027 is a separate published product. |
| cms-dmepos-fees-2027 | ADDED / PUBLISHED | New native product published by Claude; independent remote counts and object identities verified. Preserve edition-specific coverage. |
| cms-dmepos-jurisdiction | REFRESHED / PUBLISHED | New source edition or payload published by Claude; independent remote counts and object identities verified. See the original promotion receipt for source reconciliation. |
| cms-dmepos-program | EDITION / METADATA CHECK ONLY | Claude reports no newer listed edition or changed metadata. This does not prove every source byte unchanged. Health-status-monitoring page scanned for newer-than-June-2024 zips; two pinned zips HEADed. |
| fda-orangebook | ADDED / PUBLISHED | New native product published by Claude; independent remote counts and object identities verified. Preserve edition-specific coverage. |

## Additional releases and unfinished work

| Item | Independent audit disposition |
|---|---|
| ACO PY2024 revised / PY2025 | Recovered exact source bytes and sealed code from retained Pages; reproduced the original 3,105,193-byte ZIP, SHA-256 `875810793da3384753e70db15d603a702ac51cd3bb561e7363b0b3d865442f9c`. Official CSVs still match their pins. Python/SQLite and R checks passed. Public standalone package at [Hugging Face](https://huggingface.co/datasets/Nason/cms-aco-py2024-revised-py2025), artifact revision `7a892229d003cca0ce5740add4af3100a9af6ce8`. It is not a native catalog entry. |
| MA / Part D enrollment | Public RC2 artifact survives; original R checks pass. Exact R3 documentation corrections have not been recovered by the bounded searches performed. Complete the corrections/review before admission; renewed publication permission is already in force. |
| WDI, PEP, H-2B, WPP | Retained Page handoffs ARE accessible to Codex and exported for the implementation agent. This disproves a blanket claim that all recovery material is unavailable. These exports are historical source/code/review evidence, not automatically validated dataset releases. Reconstruct and rerun the outstanding substantive gates. |
| Eurostat EU27 example | Exact validated package not recovered by this audit. Recover or explicitly rebuild the narrow example; no blanket Eurostat redistribution assumption. |
| ACS 2020–2024 | Reproducible new build remains actionable and unfinished. Recover authoritative exact source/provenance or select a new edition explicitly; do not claim reproduction of discarded inputs. |
| DME referring-provider/service history and historical fees | Former local packages are missing. Existing catalog products remain intact. Source reconstruction and historical format/distinctness reconciliation remain work, not completed releases. |
| PECOS names-free projection | Claude reported a lane-launch automatic permission denial. That denial was not bypassed or retried in this audit. Prepare compliant source access and retain the names-free scope before continuation. |
| CMS geographic variation and provider families | Inventory/scoping is not materialization. Complete product-specific rights, source identities, grain/coverage, size admission and production checks before publication. |
| Part D national drug slice | Product-specific third-party drug-name rights and release gates remain unresolved. |
| SEC EDGAR | Existing contributor review and artifact provenance/coverage issues remain; do not silently substitute a separately controlled product. |
| CMS/Medicaid atlas | Claude's inventory receipt reports 3,582 CMS records and 567 Medicaid items. The old “159 series” definition remains unrecovered; do not equate different metrics. |
| ATUS / OECD / QCEW | ATUS canceled; OECD link-only; QCEW source hold. No new recurring automation activated. |

## Storage and reproducibility

At the independent audit's measurement, C: had about 189 GiB free and WSL used about 82 GiB internally. Keep the user-approved 75 GiB host reserve, 80 GiB incremental run budget, 25% estimation margin, and one large lane at a time. WSL virtual capacity is not host headroom. Account for already allocated VHD space separately from new physical growth; do not add the same storage twice. FEC's rebuild is unfinished, not proven impossible merely by adding nominal peak working files to past VHD growth. Re-admit the lane from fresh host/VHD/filesystem measurements and stream or partition inputs where needed.

Publication/push approval is already granted. Genuine access, rights, source-identity and required-review gates still apply. Do not delete unique retained artifacts. Remove disposable build/cache copies only after verifying the exact public replacement and restoration path. No WSL shutdown or compaction was performed during this audit.

## Limits and follow-through

The audit is complete with findings; the entire original remediation backlog is not complete. FEC, CBP and ACS have actionable remaining implementation. IPEDS and several metadata-only checks need deeper reconciliation. Builder-generated manifests often record the publication command under `build.command`; distinguish actual construction provenance from publishing in the next builder change, and do not fabricate historical build times. The corrected FJC manifest uses registry ID `fjc`; its data and dictionary bytes are unchanged.
