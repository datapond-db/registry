# Source freshness audit — December 20–21, 2026

A full remediation-and-refresh pass over the catalog, followed on December 21 by an evidence-correction pass over source-freshness claims. Every mutable attach URL in the registry is pinned to an immutable 40-hex Hugging Face revision, every release this run was published with datapond-build 0.1.5 exact-identity verification (LFS SHA-256 for data files, git blob OIDs for documents), and every promotion was verified against the live registry with signed-out released clients (Python datapond 0.1.7 with duckdb 1.5.5; R datapond 0.1.1 from CRAN, fresh registry caches). A bounded source-revision sweep covered all catalog IDs; per-ID receipts live with the run's audit packet, and the December 21 corrections distinguish hash-verified facts from listed-edition metadata. The catalog grew from 34 to 37 entries on December 20, then to 42 in the same run's continuation (cms-pecos, wpp, wdi-slice, census-pep, dol-h2b added; fec and cbp rebuilt from December 20 sources).

Refreshed this run (new verified revisions): eoir (November 1 DOJ archive; 175,777,707 rows / 97 tables; revision 3bbd550e), fjc-judges (November 26 bundle superseded by the current CSVs; 4,098 judges; 97884de7), ice-reference (881 facilities, +3 matching the upstream parquet diff exactly; ec3c83e2), fjc (FY2026-close IDB re-post under new filenames; 21,264,437 rows; fd068520), medicaid-enrollment (November PI release, coverage derived from rows through 2026-08; 9e76e6bb), onet (31.1; release notes reconciled exactly to the file-inventory diff; 59b76cfb), cms-dmepos-jurisdiction (October edition; prior tables bit-identical; a70bd21d), cms-dmepos-directory (December 20 payload; 56,628 suppliers; 9ec44595).

Added this run: cms-stars (2027 Star Ratings, October 8 2026 official ZIP; 55c39fc6), cms-dmepos-fees-2027 (DME27-A January 2027 archive; 42b98e81; the 2026 artifact is untouched), fda-orangebook (2026_11 edition, fresh implementation; 62f29dfb).

| Dataset | Current evidence and disposition |
|---|---|
| eoir | Refreshed from the DOJ archive dated November 1 (ZIP SHA-256 e43dd93f…; also archived on the dataset repo as source-archive-2026-11-01.zip): 96/97 tables reconcile exactly against raw record counts (cases −157 invalid-UTF-8 records). Promoted; clients pass. |
| fjc-judges | Current official CSVs rebuilt and reconciled (4,098 vs 4,080; +18 explained); promoted; clients pass. |
| fjc | FJC re-posted all cumulative files 2026-11-24 under new filenames (old pins 404). Rebuilt through the FY2026 close; historical-year deltas ≤0.009%/year (upstream corrections); criminal NULL-fiscal-year regression check holds. Promoted; clients pass. |
| ice-reference | facilities-latest.parquet consumed at upstream 73471df3: +3 facilities, stored delta equals the source diff exactly; offices proven unchanged at three layers. Promoted; clients pass. |
| medicaid-enrollment | November release CSV (SHA-256 620a0699…): 11,322 rows (+102), August preliminary totals reconcile exactly to the CMS report highlights; 114 upstream revisions quantified. Promoted; clients pass. |
| onet | 31.1 (December re-touch of the ZIP): official release notes match the observed inventory diff exactly; 10 of 12 loaded files byte-identical. Promoted; clients pass. |
| cms-dmepos-jurisdiction | October archive added; all 16 earlier tables bit-identical to the prior release. Promoted; clients pass. |
| cms-dmepos-directory | New December 20 locator; payload genuinely changed (+228/−355/1,202 modified of 56,755). Independent datastore count matches. Promoted; clients pass. |
| cms-dmepos-fees-2026 | Unchanged and untouched (head b30ee2b2 verified); 2027 is a separate product. |
| cms-stars | New: three aggregate 2027 Star Ratings CSVs, member SHA-256s pinned, exact reconciliation to the retained baseline audit. Clients pass. |
| cms-dmepos-fees-2027 | New: DME27-A (listed December 2026, effective January 1 2027); DME27-B/C/D not yet published by CMS. Clients pass. |
| fda-orangebook | New: current 2026_11 edition, lossless byte-for-byte source reconstruction verified; a prior private 2026-10 build is not reproduced (its source bytes were discarded). Clients pass. |
| fec | Rebuilt December 20 from sources retrieved that day (verified revision 3d8b746f; 364,357,436 rows / 10 tables, +4,196,975 over the November 9 lock; reconciliation zero hard failures; a strict-CSV loader defect was found and fixed before publication). The December 20 inventory evidence lives in fec-database audit/2026-12/ and releases/2026-12-20/. |
| cms-medicare | CY2024 remains the listed edition (verified unchanged this run); payload bytes not recompared. |
| openpayments | Same listed publication tag P06302026_06032026 across all 74 metastore datasets (re-queried December 21 by plain request; all records modified 2026-06-30; next scheduled update January 2027). Byte-level revisions unverified — no per-file hash baseline exists for the consumed bytes; a durable per-file identity baseline (sizes, Last-Modified) was recorded December 21 for the next build. |
| dol-visas | FY2026 Q4 remains the listed edition (files posted November 12, 2026). December 21: the five pinned FY2026 files' HTTP identities (ETag and length) are unchanged, and the official performance-page listing contains no FY2027 file (FY2027 probes also 404). Payload bytes unverified. |
| ussc | FY2025 remains the listed edition; no FY2026 individual-offender datafile in the official page listing (opafy26 also 404). December 21: 22/24 consumed archives size-verified unchanged; FY2016/FY2017 were relocated upstream to renamed URLs (opafy16-nid.zip / opafy17-nid.zip) whose archive members are SHA-256-identical to the consumed copies (container repackaging only). Builder download locators for those two files need updating. |
| scdb | 2026_01 remains the only listed release (data.php re-scraped December 21); all 10 consumed archives size-identical to the retained raws; bytes unverified (no hash lock). |
| sahie | 2024 edition byte-identical. |
| fars | 2024 ARF ETag matches the lock; no Final posted. |
| courtlistener | S3 latest 2026-09-30; December 31 additions announced but no objects yet. |
| ice-287g | 12 data/cache blobs identical at publisher HEAD; only MOA PDFs and tooling advanced. |
| ice-detention-management | Publisher advanced workflow/renv only; data unchanged. |
| uscis | Publisher HEAD equals the pin. |
| ice | Raw inputs unchanged by hash: all 21 upstream raw files' SHA-256s equal the consumed copies (verified December 20, re-verified at upstream HEAD December 21); the last raw release remains the August 2026 cumulative (posted 2026-08-21). Upstream's later September/December commits changed processed outputs and code only. Live asset and clients pass. |
| cbp | Refreshed December 20 (verified revision 43571430; 51,691,489 rows; apprehensions through September 2026, encounters through FY2025; new raws fetched without a browser and hash-verified). Inadmissibles still end January 2026: the September/October 2026 source files are listed upstream with Box file IDs and their ingestion is in progress. Live asset and clients pass. |
| clinicaltrials | AACT snapshot listing requires sign-in (re-confirmed December 21): an access gate, not evidence of unchanged data. The retained aact_export.zip is a hash-verified historical snapshot. |
| ipeds-db | Hash-verified unchanged: all 25 consumed-latest source files (23 newest-per-survey plus two 2024 Cost inputs) re-downloaded December 21 and SHA-256-equal to the November 16 source lock; all 436 historical partitions match the lock's exact size and ETag. The official complete-data-files inventory (reached December 21 without a browser) lists 2025 as the newest collection year, with no 2026-27 winter components yet. Historical bytes verified by size/ETag identity, not re-hashed. |
| open-policing | All 88 consumed archives size-identical at the publisher with unchanged listing vintages (February 2023 / April 2020); a six-archive sample re-downloaded December 21 is SHA-256-identical to the retained raws. The remaining 82 are unverified at byte level. |
| cms-pecos | New December 20: names-free NPI/eligibility projection of the 2026-12-11 PECOS Order and Referring snapshot (extract week 2026-11-29 to 2026-12-05); payload CSV hash-pinned. Clients pass. |
| wpp | New December 20: UN WPP 2024 Demographic Indicators compact CSV (medium variant) rebuilt fresh from source, with the UN's January 2026 interim Togo correction as its own table; next UN revision expected with WPP 2026. Clients pass. |
| wdi-slice | New December 20: two World Bank WDI series, 1960–2025, from the pinned WDI bulk edition; source-version identity recorded. Clients pass. |
| census-pep | New December 20: Vintage 2025 PEP exports, all 15 source files SHA-256-pinned; next vintage expected December 2027. Clients pass. |
| dol-h2b | New December 20 from the FY2026 Q4 disclosure workbooks (hash-pinned). A release-scope correction (selected-field projection) is in progress in the December 21 run. |
| cook-sao | Closed series through December 30, 2024 (Socrata rowsUpdatedAt 2026-04-02); no refresh expected. |
| qcew | Source refresh remains on hold at the owner's instruction; published artifact smoke-tested only. |

Client releases: datapond-python 0.1.8 is on PyPI (published December 20, 2026): it adds `connect(config=)`, cleanup-on-failure, and fixes the duckdb 2.x `connect()` crash in 0.1.7 (older installs can pin `duckdb<2`). datapond-r 0.1.1 already has config parity; its docs were corrected and the development version is 0.1.1.9000.

## CMS continuation — current coverage

Nine scoped DMEPOS artifacts are live plus the new fees-2027 and jurisdiction/directory refreshes above. Referring-provider/service history and the two validated historical fee installments were casualties of the November workspace cleanup: their packages were destroyed before upload and are not recoverable (verified against the cleanup inventory and Hugging Face); rebuilding them is future work from sources, not a pending publish. See [the coverage matrix](docs/CMS-DMEPOS-2026-11-29.md) for the pre-cleanup scope record. BLS/QCEW remains on hold; ATUS remains canceled; OECD and other non-US sources stay link-only per CONTRIBUTING.
