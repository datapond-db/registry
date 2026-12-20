# Source freshness audit — November 29, 2026

Published the already validated November 26 FJC judges bundle after all seven current official CSVs matched its source lock. The new immutable Hugging Face revision is `64fb39660fbf1795521c5fbcf86371bbe19be907`: 4,080 judges and 37,832 stored rows across six tables, 25 more stored rows than the previous release. Prior releases remain available. Both released clients independently verified every table count, the latest commission date, and the documented example query against this revision.

The published website was verified in native Chrome: 25 catalog cards and the November 26 FJC snapshot rendered correctly. Fresh default-registry Python and R connections passed after the catalog switch.

All 25 registered databases passed public HTTP range and dictionary checks, and bounded Python 0.1.7 / R 0.1.1 remote smoke tests with fresh catalog caches. Python checked declared schemas and metadata, sampled a real table, and counted tables below 100,000 rows; R checked metadata and a real row. This is public-access and interface validation, not a full scan or revalidation of every large dataset. LFS metadata identities were checked; the large database payloads were not all downloaded and rehashed.

| Dataset | Current evidence and disposition |
|---|---|
| fjc-judges | Seven current CSV hashes match the November 26 lock; published 4,080 judges / 37,832 stored rows. |
| eoir | Refreshed 2026-12-20 from the DOJ archive dated November 1 (ZIP Last-Modified November 2, SHA-256 e43dd93fe362bc60d0d357efdf533528a9594145e6a8012e7cce10e2bcb75ab3): 175,777,707 rows across 97 tables, verified HF revision 3bbd550e8fe7bb8441f9cba5b7c05763d58528a5; 96/97 tables reconcile exactly against raw record counts (cases -157 invalid-UTF-8 records). Registry promotion pending this PR. |
| fjc | Official civil, criminal and appeals pages now list FY2026 / September 30. Live catalog retains June 30. New build blocked by staging disk budget. |
| dol-visas | FY2026 Q4 remains the listed edition; input payloads were not all rehashed. |
| medicaid-enrollment | October 30 metadata remains current. Current October CSV fetched: SHA256 ff5f49d7f01b620b6ac1f3e93fff6e453266471391948cd5a4efada800cfdb06. |
| cms-medicare | CY2024 remains the listed physician/practitioner edition. DMEPOS has separately scoped live and staged artifacts; see the coverage matrix. |
| openpayments | PY2025 remains the listed annual edition; historical files not all rehashed. |
| ussc | FY2025 remains the listed edition. |
| scdb | 2026_01 remains the listed edition. |
| onet | Version 31.0 remains the listed edition. |
| sahie | 2024 remains the listed edition. |
| courtlistener | Complete public S3 listing: all 23 scoped latest object identities exactly match November 16. |
| ice-287g | Publisher HEAD remains 906601f9901555012fb49f19c66c569af1883a0b. |
| ice-detention-management | Publisher HEAD remains 5126c6e8482cb8d28d5a7704e96a9cab0df8b528. |
| uscis | Publisher HEAD remains dfe86ad18fd04ed6ed8281366d8bfb9c56716c1b. |
| ice-reference | Live asset and clients pass. Both upstream repository identities were not independently reverified this run; retain prior verified snapshot. |
| ice | Direct source HTTP request returned 403. Independently rendered publisher announcements still end with the August 24 raw release; raw-file link/payload equality was not reverified. |
| cbp | Direct source HTTP request returned 403. Live asset and clients pass; current raw-file inventory not independently reverified. |
| fars | Direct source request returned 403. Independent rendered NHTSA listing still ends at 2024. Current archive bytes not rehashed this run. |
| clinicaltrials | Snapshot listing redirects to sign-in. November 16 live asset passes; a later snapshot could not be verified. |
| ipeds-db | Live asset and clients pass; source schedule retrieved. The 496 historical partitions were not replayed this run. |
| fec | November 9 catalog snapshot passes; subsequent monthly asset identity was not independently established. |
| open-policing | Published source listing retrieved; mutable historical payloads not all rehashed. |
| cook-sao | Closed series through December 30, 2024; no ongoing refresh expected. |
| qcew | Source refresh remains on hold at the owner's instruction. Existing published artifact only was smoke-tested. |

## CMS continuation — current coverage

Nine scoped DMEPOS artifacts are live; eight were added after Geography & Service. Released Python/R and immutable asset checks passed for each addition. Referring-provider/service history is validated but not yet published because the publishing volume cannot retain its transfer plus reserve. Two historical/long-record fee installments are also validated and saved in Library: 1,408,459 grid rows in 294 tables and 7,735,668 long-record rows in 63 complete files. Neither is public. Forty-two more long files hit the disk preflight; exact pending formats and source files are recorded. All build jobs have finished. See the [current coverage matrix and backlog](docs/CMS-DMEPOS-2026-11-29.md). The original 25-database audit above was not rerun, FJC was not duplicated, and BLS/QCEW remains on hold.
