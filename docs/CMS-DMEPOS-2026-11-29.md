# CMS DMEPOS coverage and resumable backlog — November 29, 2026

These are public CMS datasets directly about DMEPOS. Nine scoped artifacts are live. The complete referring-provider/service history and two explicitly scoped fee installments are validated and staged separately. This is not a claim that every public CMS DMEPOS family or historical vintage is now published.

## Live coverage

| Artifact | Coverage | Stored rows | Source tables |
|---|---|---:|---:|
| [`cms-dmepos-geography`](https://huggingface.co/datasets/Nason/cms-dmepos-geography-database) | CY2014–CY2024 only; frozen 2026-11-29 | 453,689 | 11 |
| [`cms-dmepos-suppliers`](https://huggingface.co/datasets/Nason/cms-dmepos-suppliers-database) | 2014–2024 | 784,738 | 11 |
| [`cms-dmepos-referrers`](https://huggingface.co/datasets/Nason/cms-dmepos-referrers-database) | 2014–2024 | 4,192,271 | 11 |
| [`cms-dmepos-supplier-services`](https://huggingface.co/datasets/Nason/cms-dmepos-supplier-services-database) | 2014–2024 | 5,982,724 | 11 |
| [`cms-dmepos-directory`](https://huggingface.co/datasets/Nason/cms-dmepos-directory-database) | Snapshot 2026-11-29 | 56,755 | 1 |
| [`cms-dmepos-market`](https://huggingface.co/datasets/Nason/cms-dmepos-market-database) | CBSA 2015–2025; State/County 2020–2025 | 58,202 | 2 |
| [`cms-dmepos-fees-2026`](https://huggingface.co/datasets/Nason/cms-dmepos-fees-2026-database) | January, April, July and October 2026 | 144,797 | 21 |
| [`cms-dmepos-jurisdiction`](https://huggingface.co/datasets/Nason/cms-dmepos-jurisdiction-database) | Listed editions 2022–July 2026 | 5,732 | 16 |
| [`cms-dmepos-program`](https://huggingface.co/datasets/Nason/cms-dmepos-program-database) | Source editions through June 2023 and June 2024; ICD9/10 codebooks | 28,798 | 493 |

The existing Geography & Service release was preserved. Three additional complete utilization families are live for all CY2014–2024 editions: supplier summary, referring-provider summary, and supplier/service detail. The independent full catalog audit of the original 25 databases was completed earlier; this continuation tested the added artifacts without repeating that audit.

Utilization and market data describe Original Medicare fee-for-service aggregates, not Medicare Advantage. Summaries precede detail suppression and need not reconcile with detail. Supplier/referrer roles, HCPCS codes, years and geography levels overlap; do not add them as unique beneficiary populations. All source precision, identifiers, blanks and suppression are preserved.

The market artifact contains only the exact Durable Medical Equipment category: 10,339 CBSA records across annual 2015–2025 periods and 47,863 State/County records across source-specific annual and overlapping rolling periods 2020–2025. CY2025 market aggregates do not establish CY2025 supplier/referrer/HCPCS detail. The geography universes and national totals differ. Suppression colors/descriptions remain in the tables.

The supplier directory is the complete November 29 snapshot, 56,755 public business records. provider_id is not assumed to be NPI. No historical directory completeness is claimed.

The 2026 fee artifact includes all 21 recognized CSV products in all four quarterly archives: DMEPOS rates, former CBA rates, national mail-order diabetic testing supplies, former CBA ZIPs, rural ZIPs, and January PEN rates. Alternative workbook/TXT formats are retained in the original ZIPs without double-counting them. Rates, modifiers, quarters and geographic variants are not additive and do not establish individual coverage.

The monitoring/codebook artifact has 493 tables and 28,798 rows from all 36 inventoried downloads, including nested archived products. The 462 monthly tables each have 48 unique source months: July 2019–June 2023 or July 2020–June 2024. Twenty-nine byte-identical archived CSVs are aliases, not duplicate tables. ICD9/ICD10 codebook repetitions within a source remain intact. Rates keep their original values and source units; no rescaling or causal interpretation is imposed. This is not a complete competitive-bidding award/payment history.

Jurisdiction lists cover all 16 ZIP editions currently linked by the CMS Information Center, 2022 through July 2026. CSV and legacy tab-delimited records retain code ranges and continuation rows. A blank HCPCS on a continuation row must be read with its predecessor. No range expansion or implicit coverage/payment conclusion is made. Companion workbook styling remains available in source ZIPs.

## Validation and publishing

Every ingested source cell was compared against independently parsed official CSV/tab-delimited records. Product archives pass ZIP CRC and SHA256 checks; source records including preambles/notes are reconstructible from technical audit tables. Utilization, market and directory counts and middle-file samples were independently checked against current CMS APIs. Only explicitly recorded API-format comparisons normalize fixed-width identifiers or trailing decimal zeros; original database values remain unchanged. The CBSA source uses CP1252 and State/County uses UTF-8, checked separately.

All newly live database/source assets were streamed back from immutable Hugging Face revisions and hashed before catalog publication. Released Python 0.1.7 and R 0.1.1 passed bounded pinned and fresh default-catalog queries, source-table counts and documented examples. Queries use one thread, 128 MiB DuckDB buffers and no temporary spill; these settings do not bound all process memory. Standalone builder path/import repairs were separately compiled, helper-import checked, published and retested against corrected immutable revisions. Database bytes and prior good releases were retained.

The four new utilization builds retain 1,976,644,215 compressed source bytes and 2,196,815,872 database bytes combined. Per-edition sampled disk observations are preserved in [sequential-build-evidence.json](../evidence/2026-11-29/cms-continuation/sequential-build-evidence.json). These are sampled filesystem observations, not exact attributable high-water marks, especially while other independent builds run. All cloud builds enforce a 5 GiB reserve. The earlier 31.62 GB all-at-once preflight estimate is historical, not an intrinsic requirement for sequential history.

## Staged, pending and excluded

| Family or vintage | Current disposition / next step |
|---|---|
| Referring provider/service CY2014–2024 | All 11 complete editions validated: 17,615,201 rows; 1,074,278,400-byte database. Portable 1,563,828,487-byte bundle and source manifests saved. Not in the live catalog. Publishing and public R/Python checks wait for a volume able to retain bundle plus 5 GiB reserve, or an authorized publishing session in the cloud. Reuse the validated bundle. |
| Historical fee grids before 2026 | All 103 listed pre-2026 edition pages and 121 source archives processed; 294 complete selected product tables / 1,408,459 rows, covering listed files from 1998-2025. Four workbook format aliases excluded from product counts. Portable 394,986,081-byte bundle validated and saved in Library; not published. This does not claim every quarter or every legacy format. |
| Fee long-record files | 63 complete selected DMEPOS/PEN files / 7,735,668 rows; six byte-identical aliases recorded. These retain distinct base-year, status, region and pricing-change fields. Portable 244,763,055-byte bundle validated and saved in Library; not published. Forty-two further files stopped at disk preflight; 202 other TXT entries require format/distinctness review and include grid alternatives and documents. Exact editions and member names are in the [resumable backlog](../evidence/2026-11-29/cms-fee-staging/fee-text/release/BACKLOG.json). |
| Utilization CY2013 | Historical CMS publication is documented, but a currently usable download was not resolved. Do not label it nonexistent. |
| Utilization CY2025 detail | No supplier/referrer detailed edition established in the official catalog. Do not infer it from broad market aggregates. |
| Historical directories | Not yet established as a complete usable public archive. Current snapshot only is live. |
| Competitive-bidding awards/payment history | Monitoring, codebooks, former CBA schedules and ZIP crosswalks are covered as above. A complete distinct historical award/payment download has not been established. |
| Coverage/payment-condition documents | [CMS master and required lists](https://www.cms.gov/data-research/monitoring-programs/medicare-fee-service-compliance-programs/medical-review-and-education/master-list-dmepos-items-potentially-subject-conditions-payment), manuals and program PDFs are relevant linked documents, not invented data tables. General HCPCS, broad spending/program summaries and general Coverage Database content are context unless a distinct DME-only extract is established. |

Official source inventories: [utilization catalog](https://data.cms.gov/data.json), [fee schedules](https://www.cms.gov/medicare/payment/fee-schedules/dmepos/dmepos-fee-schedule), [monitoring](https://www.cms.gov/medicare/payment/fee-schedules/dmepos-competitive-bidding/health-status-monitoring), [jurisdiction lists](https://www.cms.gov/medicare/enrollment-renewal/providers-suppliers/information-centers/dmepos), and [directory](https://data.cms.gov/provider-data/dataset/ct36-nrcq). CMS government-work attribution and third-party code-description notices are retained; no blanket CC0 claim is made. Restricted/patient-level claims, employer/internal data and unrelated general CMS datasets are excluded.

The local publishing checkout has 1,805,004,800 bytes free; the large staged bundle needs 6,966,092,039 bytes including reserve and a small metadata allowance. WSL's virtual-disk logical capacity is not physical backing-drive capacity; the existing tmpfs is also smaller than the reserve. No deletion, new spend, credential extraction or permission bypass was used. The BLS/QCEW source-refresh hold remains. FJC was not rebuilt or republished in this continuation. The Monday schedule is unchanged; check active runs and these checkpoints before starting overlapping maintenance.

## Final staged fee checkpoint

The corrected official fee index contains 107 edition pages and 125 downloads, including the four published 2026 editions. Sixteen pages with joined CMS URL paths were recovered and processed; these were an inventory omission, not a CMS availability gap. Original archive bytes, immutable hashes and selected-member validation remain available. Legacy ZIP compression is handled with per-selected-member CRC/size/SHA checks; unselected alternative formats are retained without claiming they were all decoded.

Grid source cells and audit rows were checked in full. Long records reproduce exact uncompressed source bytes, including line endings and recorded terminal DOS EOF markers. The current DME26-D A4216/AK non-rural updated fee was independently reconciled to the official CSV grid. Original fee strings are unchanged. Grid and long formats overlap, and rates are not additive or evidence of individual coverage. Local bounded SQL counts and samples passed; public released R/Python access for these staged artifacts remains unverified until publication.

The 42 remaining long-file preflights required 6,036,427,487 to 6,107,079,455 bytes free (5 GiB reserve plus measured source-based working allowance). Available space at their checks was 6,035,582,976 to 6,063,423,488 bytes. After both portable bundles and the final metadata checkpoint, cloud free space was 5,789,679,616 bytes. The sampled late-stage minimum was 5,790,085,120 bytes; this is not an exact process-only peak. The reserve was preserved. No build remains active.

The cloud workspace has no authenticated publishing session, and the native publishing drive is already below the 5 GiB reserve. Resume by providing sufficient capacity on an authorized publishing volume, reusing the saved validated bundles and source locks. Do not rebuild or transfer credentials. See [final staging summary](../evidence/2026-11-29/cms-fee-staging/FINAL-STAGED.json), [grid provenance and exclusions](../evidence/2026-11-29/cms-fee-staging/fees-history/release/BACKLOG.json), and [exact long-record backlog](../evidence/2026-11-29/cms-fee-staging/fee-text/release/BACKLOG.json). Earlier checkpoint counts remain historical evidence and are superseded by this final checkpoint.
