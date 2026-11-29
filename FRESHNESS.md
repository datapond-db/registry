# Source freshness audit — November 29, 2026

Published the already validated November 26 FJC judges bundle after all seven current official CSVs matched its source lock. The new immutable Hugging Face revision is `64fb39660fbf1795521c5fbcf86371bbe19be907`: 4,080 judges and 37,832 stored rows across six tables, 25 more stored rows than the previous release. Prior releases remain available. Both released clients independently verified every table count, the latest commission date, and the documented example query against this revision.

The published website was verified in native Chrome: 25 catalog cards and the November 26 FJC snapshot rendered correctly. Fresh default-registry Python and R connections passed after the catalog switch.

All 25 registered databases passed public HTTP range and dictionary checks, and bounded Python 0.1.7 / R 0.1.1 remote smoke tests with fresh catalog caches. Python checked declared schemas and metadata, sampled a real table, and counted tables below 100,000 rows; R checked metadata and a real row. This is public-access and interface validation, not a full scan or revalidation of every large dataset. LFS metadata identities were checked; the large database payloads were not all downloaded and rehashed.

| Dataset | Current evidence and disposition |
|---|---|
| fjc-judges | Seven current CSV hashes match the November 26 lock; published 4,080 judges / 37,832 stored rows. |
| eoir | Official page now lists October 2026, updated November 27. Live catalog retains September. New build blocked by staging disk budget. |
| fjc | Official civil, criminal and appeals pages now list FY2026 / September 30. Live catalog retains June 30. New build blocked by staging disk budget. |
| dol-visas | FY2026 Q4 remains the listed edition; input payloads were not all rehashed. |
| medicaid-enrollment | October 30 metadata remains current. Current October CSV fetched: SHA256 ff5f49d7f01b620b6ac1f3e93fff6e453266471391948cd5a4efada800cfdb06. |
| cms-medicare | CY2024 remains the listed physician/practitioner edition. DMEPOS expansion is staged separately; see inventory below. |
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

## Completed scoped CMS installment — November 29 continuation

Published `cms-dmepos-geography`: complete official Geography and Service CSV editions **CY2014–2024**, 453,689 stored rows in 11 annual tables plus one union view. CY2024 contains all 40,440 public source rows. This is not the full DMEPOS collection: supplier/referrer families, market data, fees and program/directory files remain in the backlog.

Every row and source cell was compared against independently parsed CSVs; all 11 source hashes, fresh CMS API counts and middle-file API samples passed. Unique geography/HCPCS/rental grain and blank preservation were verified. Released Python 0.1.7 and R 0.1.1 passed remote per-year counts, the union view and README queries against the immutable artifact before catalog publication. The 2024 source contains 4,996 suppressed/blank beneficiary cells; no blanks were changed to zero. Geography is the referring provider's state; National and State records overlap, and Original Medicare FFS does not cover Medicare Advantage.

The independent build ran on the existing cloud workspace with about 17 GiB initially available, preserving the 5 GiB reserve. Sources total 109,716,187 bytes, the database 27,799,552 bytes; the measured retained working set at completion was 137,519,231 bytes. Sources are also retained in an 18,506,752-byte immutable ZIP. These measurements are for Geography and Service, not a forecast of other families' compression or exact transient peak. The earlier 31.62 GB figure was a conservative all-five-family staging estimate, not an intrinsic per-edition requirement. Sequential complete-file/family releases can proceed subject to each measured budget and validation. The 44 other known utilization files and additional CMS families remain documented in [BACKLOG.json](evidence/2026-11-29/cms-geography/BACKLOG.json).

No source refresh hold was changed, no FJC release duplicated, no files deleted, no credentials extracted, and no capacity purchased. Publication used the established authorized HojosDojo sessions after the cloud build and a hash-verified Library transfer.

## Initial CMS preflight and operational limits

[CMS DMEPOS inventory and build status](docs/CMS-DMEPOS-2026-11-29.md) records distinct datasets, historical coverage, sizes, overlap, source terms and gaps. At the initial preflight no CMS dataset had been published; the scoped continuation above supersedes that status. The resumable importer and frozen manifest are staged, with eight focused tests passing. At preflight, 3,904,737,280 bytes were free versus 31,619,783,570 required for the five utilization families, retained source inputs, outputs/temp and the established 5 GiB reserve. Even a smaller new build could not meet that reserve on the original local volume; the scoped continuation used the existing cloud volume. No files were destructively cleaned up and no paid capacity was added.

The Monday weekly automation was checked and left unchanged; no duplicate run was started. Dirty prior R work was preserved. New work used isolated checkouts. Effective GitHub push and Hugging Face publication were verified through ordinary authorized sessions, not inferred from a login notice.

[Machine-readable evidence](evidence/2026-11-29/) includes public source observations, asset identities and bounded client results. Early full-scan attempts timed out or exceeded memory on large datasets; catalog statistics estimates are not actual counts and are not evidence of corruption. The final bounded tests supersede those diagnostics. [November 16 evidence](docs/FRESHNESS-2026-11-16.md) remains a dated historical record, not a claim of present freshness. The present audit does not guarantee that every mutable historical source has been checked for revisions.


## Additional complete utilization family: cms-dmepos-suppliers

Published CMS DMEPOS Supplier Summary: all CY2014–2024 official files, 784,738 rows in 11 annual tables. Full source-cell equality, fresh CMS API counts/samples, source grain and lossless gzip receipts passed. Released Python 0.1.7 and R 0.1.1 passed bounded pinned remote queries. Original Medicare FFS only. Other families remain separately scoped; consult the live catalog and each artifact backlog. Sequential compressed-source builds retain a 5 GiB reserve; per-edition measured disk observations are in the validation evidence. Geography & Service and the weekly schedule are unchanged.


## Additional complete utilization family: cms-dmepos-referrers

Published CMS DMEPOS Referring Provider Summary: all CY2014–2024 official files, 4,192,271 rows in 11 annual tables. Full source-cell equality, fresh CMS API counts/samples, source grain and lossless gzip receipts passed. Released Python 0.1.7 and R 0.1.1 passed bounded pinned remote queries. Original Medicare FFS only. Other families remain separately scoped; consult the live catalog and each artifact backlog. Sequential compressed-source builds retain a 5 GiB reserve; per-edition measured disk observations are in the validation evidence. Geography & Service and the weekly schedule are unchanged.


## Additional complete utilization family: cms-dmepos-supplier-services

Published CMS DMEPOS Supplier and Service Detail: all CY2014–2024 official files, 5,982,724 rows in 11 annual tables. Full source-cell equality, fresh CMS API counts/samples, source grain and lossless gzip receipts passed. Released Python 0.1.7 and R 0.1.1 passed bounded pinned remote queries. Original Medicare FFS only. Other families remain separately scoped; consult the live catalog and each artifact backlog. Sequential compressed-source builds retain a 5 GiB reserve; per-edition measured disk observations are in the validation evidence. Geography & Service and the weekly schedule are unchanged.


## CMS DMEPOS Supplier Directory

Complete current CMS Medical Equipment Suppliers CSV snapshot retrieved 2026-11-29; 56,755 public business records. No historical directory claim. Full source-cell validation and bounded released Python 0.1.7/R 0.1.1 remote tests passed. Scope and immutable source receipts are recorded per artifact; this does not imply other CMS families or vintages are complete.


## CMS DMEPOS Market Saturation and Utilization

Complete exact Durable Medical Equipment category from the current official State/County and CBSA distributions, released 2025-12-01 and revised 2026-06. 58,202 DME records in two tables. CBSA has annual periods 2015–2025; State/County has source-specific annual and overlapping rolling periods 2020–2025. Full source-cell validation and bounded released Python 0.1.7/R 0.1.1 remote tests passed. Scope and immutable source receipts are recorded per artifact; this does not imply other CMS families or vintages are complete.


## CMS DMEPOS Fee Schedules 2026

Complete recognized CSV products in all four official 2026 quarterly archives: DMEPOS rates, former CBA rates, national mail-order diabetic testing supplies, former CBA ZIP crosswalks, rural ZIP lists, and January PEN rates. 2026 only; no earlier-year completeness claim. Full source-cell validation and bounded released Python 0.1.7/R 0.1.1 remote tests passed. Scope and immutable source receipts are recorded per artifact; this does not imply other CMS families or vintages are complete.


## CMS DMEPOS Jurisdiction Lists

Complete CSV and tab-delimited products in the official DMEPOS jurisdiction-list ZIPs linked by the CMS Information Center, covering its listed editions from 2022 through July 2026. Source edition boundaries are retained; not a claim that every calendar quarter is available. Full source-cell validation and bounded released Python 0.1.7/R 0.1.1 remote tests passed. Scope and immutable source receipts are recorded per artifact; this does not imply other CMS families or vintages are complete.


## CMS DMEPOS Competitive-Bidding Monitoring and Codebooks

Complete recognized CSV monitoring products and ICD9/ICD10 access-group codebooks from all 36 inventoried official CMS downloads, including distinct nested archived editions. Byte-identical archived CSVs are recorded as aliases, not duplicate tables. This is monitoring data, not a complete competitive-bidding award/payment history. Full source-cell validation and bounded released Python 0.1.7/R 0.1.1 remote tests passed. Scope and immutable source receipts are recorded per artifact; this does not imply other CMS families or vintages are complete.
