# CMS DMEPOS inventory and staged ingestion — November 29, 2026

Scope: public CMS data directly about durable medical equipment, prosthetics, orthotics and supplies, including usable older vintages. Existing `cms-medicare` is the physician/practitioner family; it does not supply the five DMEPOS-specific series below. The complete Geography and Service CY2014–2024 installment is now released as `cms-dmepos-geography`; the other families remain staged.

## Completed scoped CMS installment — November 29 continuation

Published `cms-dmepos-geography`: complete official Geography and Service CSV editions **CY2014–2024**, 453,689 stored rows in 11 annual tables plus one union view. CY2024 contains all 40,440 public source rows. This is not the full DMEPOS collection: supplier/referrer families, market data, fees and program/directory files remain in the backlog.

Every row and source cell was compared against independently parsed CSVs; all 11 source hashes, fresh CMS API counts and middle-file API samples passed. Unique geography/HCPCS/rental grain and blank preservation were verified. Released Python 0.1.7 and R 0.1.1 passed remote per-year counts, the union view and README queries against the immutable artifact before catalog publication. The 2024 source contains 4,996 suppressed/blank beneficiary cells; no blanks were changed to zero. Geography is the referring provider's state; National and State records overlap, and Original Medicare FFS does not cover Medicare Advantage.

The independent build ran on the existing cloud workspace with about 17 GiB initially available, preserving the 5 GiB reserve. Sources total 109,716,187 bytes, the database 27,799,552 bytes; the measured retained working set at completion was 137,519,231 bytes. Sources are also retained in an 18,506,752-byte immutable ZIP. These measurements are for Geography and Service, not a forecast of other families' compression or exact transient peak. The earlier 31.62 GB figure was a conservative all-five-family staging estimate, not an intrinsic per-edition requirement. Sequential complete-file/family releases can proceed subject to each measured budget and validation. The 44 other known utilization files and additional CMS families remain documented in [BACKLOG.json](../evidence/2026-11-29/cms-geography/BACKLOG.json).

No source refresh hold was changed, no FJC release duplicated, no files deleted, no credentials extracted, and no capacity purchased. Publication used the established authorized HojosDojo sessions after the cloud build and a hash-verified Library transfer.

## Verified utilization inventory

The [official CMS data catalog](https://data.cms.gov/data.json) supplied 55 CSVs: 2014–2024 inclusive for each of five series, 29,028,623 source rows and 12,123,981,645 source bytes. API counts were independently queried for each vintage. CMS resource metadata supplies file sizes where HTTP range or Content-Length is unreliable. The immutable captured plan records URL, API ID, year, exact expected bytes/count, samples and distribution terms; download-time hashes are required before ingestion.

| Series | Grain | CY2024 rows | Latest detailed API ID |
|---|---|---:|---|
| By Supplier summary | Supplier/year | 60,060 | See source lock |
| By Supplier and Service | Supplier/HCPCS/service attributes/year | 440,670 | 1dc6718a-e44b-403a-a735-ce01a6233822 |
| By Referring Provider summary | Referrer/year | 381,228 | See source lock |
| By Referring Provider and Service | Referrer/HCPCS/service attributes/year | 1,347,255 | dac96878-a0ee-4cca-8082-a8e11f6ac7ed |
| By Geography and Service | Published geography/HCPCS/service attributes/year | 40,440 | eb336619-c076-4d78-8aee-1a752e206bfa |

These are Original Medicare fee-for-service public aggregates, not Medicare Advantage or patient-level claims. Summary and detail are distinct products, not additive tables. Suppression and repeated beneficiaries/providers prevent treating summed rows or counts as unique people. Supplier/referrer NPIs identify different roles. Geography and source service attributes are part of the grain; preserve them. Supplemental HCC distribution workbook and methodology/data dictionaries are linked in CMS resource metadata. The 2014–2016 supplier/referrer summary dictionary endpoint returned 404, but the resource API exposes dictionary PDFs; that does not mean the data vintages are absent.

CMS previously released 2013 DME data, corroborated by its 2015 announcement and historical methodology. A currently usable 2013 download was not resolved here. Do not label 2013 nonexistent or pretend it has been ingested. No CY2025 supplier/referrer detailed release was found in the current official catalog.

## Other distinct direct datasets

| Source | Verified coverage / grain | Size and ingestion disposition |
|---|---|---|
| [Market Saturation & Utilization](https://data.cms.gov/summary-statistics-on-use-and-payments/program-integrity-market-saturation-by-type-of-service/market-saturation-utilization-state-county) | Exact category `Durable Medical Equipment`; separate state/county and CBSA products. Current release contains historical 2015–2025 periods. CY2025 filter returns 3,192 state/county records and 933 CBSA records. | Broad files have 1,030,290 and 228,484 rows respectively; bounded category/period API probes verified actual DME records. Preserve period, aggregation level, suppression descriptions and flags. Not ingested. |
| [DMEPOS fee schedules](https://www.cms.gov/medicare/payment/fee-schedules/dmepos/dmepos-fee-schedule) | Official index covers 1998–2026; 91 linked edition pages and 109 download links enumerated. Quarterly revisions and retroactive corrections must retain publication/effective dates. | January 2026 ZIP 5,136,538 bytes; October ZIP 4,586,361 bytes, fully downloaded and hashed. Historical archive contents not all downloaded/validated. |
| Fee schedule variants | DMEPOS code/modifier/geographic rates; rural/nonrural and noncontinental variants; Former CBA rates, national mail-order diabetic testing supplies, CBA ZIP crosswalk and rural ZIP list. January also includes separate parenteral/enteral nutrition (PEN) rates. | CSV/TXT/XLSX are overlapping representations, not three additive datasets. TXT long state-rate layout and CSV wide layout require explicit equivalence validation. Current archive member inventories preserved. |
| [Competitive-bidding monitoring](https://www.cms.gov/medicare/payment/fee-schedules/dmepos-competitive-bidding/health-status-monitoring) | 36 public ZIP links checked. Product-specific access-group and utilizer utilization/health outcome tables, with archived series and diagnosis crosswalks. Latest brace supporting-data links run through June 2024. | Access-group back-brace ZIP and ICD10 codebook ZIP downloaded/inspected. Codebook has 16 CSV mappings plus duplicate workbook. Product/period/denominator must remain explicit. Historical rates are not current awards; the program has a temporary gap from January 2024. |
| [Medical Equipment Suppliers directory](https://data.cms.gov/provider-data/topics/supplier-directory) | Current CMS metadata modified/released November 29, 2026. Provider-location/contact, assignment, specialty/supplies, coordinates and contract flags; 17 source columns seen in CSV prefix. | URL and prefix verified; full size/count not independently established. `provider_id` is not assumed to be NPI. Historical directory archives not yet enumerated. |

CBSA and state/county market national totals differ because their geographic universes differ. Do not add, interchange or infer one from the other. The release title `2025-12-01` does not establish 2025 detail for supplier/referrer datasets. CMS market methodology and suppression descriptions require preservation and review before presenting totals.

## Terms, overlaps and exclusions

CMS catalog distribution metadata links to [U.S. government works](https://www.usa.gov/government-works). Preserve that source attribution; null dataset-level license fields do not imply that the distribution has no terms. Fee code descriptions and third-party code sets can carry separate notices; retain source readmes/codebook notices rather than relabeling all files CC0. No redistribution terms beyond source evidence are asserted.

Public methodology, payment-condition master lists, prior-authorization/face-to-face requirement PDFs and program instructions are useful linked documents; they are not automatically converted into invented structured tables. General HCPCS/Stark code lists, broad CMS Program Statistics physician/nonphysician/supplier tables, national spending summaries and the general Medicare Coverage Database are context or potential scoped extracts, not blanket additions to a DME catalog. A complete machine-readable competitive-bidding award/payment history and DME-only coverage extract have not been established; those remain inventory gaps. Supplier directory archives and 2013 utilization are unresolved historical gaps. Restricted RIF/LDS/patient-level claims, employer/internal data and unrelated CMS datasets are excluded.

## Build and release status

The staged importer covers only the five utilization families. It retains 55 physical vintage tables and five union views, strict source columns as text (IDs, zeroes, suppression, precision, empty strings), source year/API identity, download SHA256 receipts, metadata and column records. Each source loads transactionally and can resume from verified receipts. It checks fresh API counts and exact API sample rows, keeps raw sources, refuses insufficient disk, and never publishes automatically. Eight focused tests pass, including real CMS sample ingestion, count mismatch rejection and value preservation.

Full build preflight was actually invoked and refused: 3,904,737,280 bytes free; 31,619,783,570 required (~29.45 GiB), including a 5 GiB untouched reserve. That initial all-family attempt ingested no source; it was followed by the completed scoped cloud build described above. Use a staging volume with at least that free capacity, rerun preflight, then independently validate all counts, grains, duplicate/suppression handling and source receipts. Fee/market/directory/competitive-bidding adapters and their full historical validation remain to be implemented. Add their disk budgets separately. Publish coherent completed families only after immutable artifact verification and fresh default-entry Python/R tests; retain prior good releases. No destructive cleanup or new spend is authorized by this report.

The [source evidence folder](../evidence/2026-11-29/) and frozen utilization plan preserve this work for resumption. The existing Monday job must inspect this status before starting another run.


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
