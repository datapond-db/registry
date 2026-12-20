# Source freshness audit — December 20, 2026

A full remediation-and-refresh pass over the catalog. Every mutable attach URL in the registry is now pinned to an immutable 40-hex Hugging Face revision, every release this run was published with datapond-build 0.1.5 exact-identity verification (LFS SHA-256 for data files, git blob OIDs for documents), and every promotion was verified against the live registry with signed-out released clients (Python datapond 0.1.7 with duckdb 1.5.5; R datapond 0.1.1 from CRAN, fresh registry caches). A bounded source-revision sweep covered all catalog IDs; per-ID receipts live with the run's audit packet. The catalog grew from 34 to 37 entries.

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
| fec | Full 127-URL bounded inventory: 7 re-hashed unchanged, 93 size-match probably-unchanged, 9 expected-absent 404, oppexp22 proven packaging-only by typed-row multiset, 16 files with row growth (all ten 2026 partitions plus small 2022/2024 corrections). The November 9 snapshot (d8a54956) remains current; a rebuild is warranted and costed (~45–50 GB peak; indiv ZIPs exceed this run's per-download cap) and is deferred to a dedicated window. Evidence in fec-database audit/2026-12/. |
| cms-medicare | CY2024 remains the listed edition (verified unchanged this run). |
| openpayments | PY2025 remains listed; source now 403s automated clients (Akamai) — needs a browser session to reverify. |
| dol-visas | FY2026 Q4 remains the listed edition (FY2027 files 404). |
| ussc | FY2025 remains the listed edition (opafy26 404). |
| scdb | 2026_01 remains the listed edition. |
| sahie | 2024 edition byte-identical. |
| fars | 2024 ARF ETag matches the lock; no Final posted. |
| courtlistener | S3 latest 2026-09-30; December 31 additions announced but no objects yet. |
| ice-287g | 12 data/cache blobs identical at publisher HEAD; only MOA PDFs and tooling advanced. |
| ice-detention-management | Publisher advanced workflow/renv only; data unchanged. |
| uscis | Publisher HEAD equals the pin. |
| ice | deportationdata processed GitHub data refreshed September 22 / December 14, but the release pages 403 automated clients; raw-file equality not verifiable without a browser session. Live asset and clients pass. |
| cbp | Processed data refreshed December 10–14 upstream; same 403 gate as ice. Live asset and clients pass. |
| clinicaltrials | Snapshot listing still redirects to sign-in; retained aact_export.zip hash-verified against the cleanup receipt. |
| ipeds-db | Source requires an ASP.NET session; live asset and clients pass. |
| open-policing | Published listing retrieved; unchanged. |
| cook-sao | Closed series through December 30, 2024 (Socrata rowsUpdatedAt 2026-04-02); no refresh expected. |
| qcew | Source refresh remains on hold at the owner's instruction; published artifact smoke-tested only. |

Client releases: datapond-python gained `connect(config=)`, cleanup-on-failure, and a fix for duckdb 2.x (released 0.1.7 crashes in `connect()` under duckdb ≥2.0; pin `duckdb<2` until 0.1.8 is on PyPI). datapond-r 0.1.1 already has config parity; its docs were corrected and the development version is 0.1.1.9000.

## CMS continuation — current coverage

Nine scoped DMEPOS artifacts are live plus the new fees-2027 and jurisdiction/directory refreshes above. Referring-provider/service history and the two validated historical fee installments were casualties of the November workspace cleanup: their packages were destroyed before upload and are not recoverable (verified against the cleanup inventory and Hugging Face); rebuilding them is future work from sources, not a pending publish. See [the coverage matrix](docs/CMS-DMEPOS-2026-11-29.md) for the pre-cleanup scope record. BLS/QCEW remains on hold; ATUS remains canceled; OECD and other non-US sources stay link-only per CONTRIBUTING.
