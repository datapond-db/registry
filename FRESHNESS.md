# Source freshness — status as of December 22, 2026

Current source evidence for every catalog entry, one row per ID. Every attach
URL in the registry is pinned to an immutable 40-hex Hugging Face revision.
Registry `rows`/`tables` count the physical base tables of each database
(underscore-prefixed technical relations excluded, ordinary `sources` tables
included); views are documented separately on each dataset card and are never
summed. Each status below is dated: a date names when the stated evidence was
actually gathered, and "listed edition" describes the source's own labeling,
not a byte-level verification. Earlier freshness statements survive in this
file's git history and in the per-release evidence kept with each dataset
repository.

| Dataset | Current evidence and disposition |
|---|---|
| eoir | Rebuilt 2026-12-20 from the DOJ FOIA archive dated November 1, 2026 (ZIP SHA-256 e43dd93f…, archived on the dataset repo): 96/97 tables reconcile exactly against raw record counts (cases −157 invalid-UTF-8 records). |
| ice | August 2026 cumulative release (posted 2026-08-21) remains the newest raw data: all 21 upstream raw files SHA-256-equal to the consumed copies (verified 2026-12-20, re-verified at upstream HEAD 2026-12-21); upstream's later commits changed processed outputs and code only. |
| fec | Rebuilt 2026-12-20 from bulk files retrieved that day: 364,357,436 rows / 10 tables across cycles 2004–2026. |
| clinicaltrials | 2026-11-16 AACT snapshot. The snapshot listing requires sign-in (re-confirmed 2026-12-21) — an access gate, not evidence of unchanged data; the retained aact_export.zip is hash-verified. |
| cms-medicare | CY2024 remains the listed edition (checked 2026-12-20; payload bytes not recompared). |
| cms-stars | 2027 Star Ratings (official October 8, 2026 ZIP), published 2026-12-20; member SHA-256s pinned. |
| openpayments | All 74 metastore datasets still carry publication tag P06302026_06032026 (re-queried 2026-12-21; records modified 2026-06-30; next scheduled update January 2027). No per-file hash baseline exists for the originally consumed bytes; a durable per-file identity baseline (sizes, Last-Modified) was recorded 2026-12-21 for the next build. |
| dol-visas | LCA and PERM disclosures FY2015-FY2026 Q4 (rebuilt 2026-12-25 from DOL's 2026-12-21 re-publication: country_of_citizenship, foreign_worker_birth_country and class_of_admission restored for the FY2024 new-form, FY2025 and FY2026 PERM eras; all other columns fingerprint-identical); next check 2027-01-01 (FY2027 Q1 expected late January). |
| ipeds-db | All 25 consumed-latest source files re-downloaded 2026-12-21 and SHA-256-equal to the November 16 lock; all 436 historical partitions match exact size and ETag. The official inventory lists 2025 as the newest collection year. |
| fjc | Rebuilt 2026-12-20 through the FY2026 close from the files FJC re-posted 2026-11-24 under new names; historical-year deltas ≤0.009%/year (upstream corrections). |
| cbp | Immigration-enforcement CBP (Deportation Data Project). Apprehensions through September 2026, encounters through FY2025 (rebuilt 2026-12-20 from hash-verified raws). Office of Field Operations inadmissibility events at ports of entry cover calendar year 2014 through October 2026, continuous: the February–August 2026 workbooks (294,620 records, SHA-256-verified) were added 2026-12-22. |
| ussc | FY2025 remains the listed edition (no FY2026 datafile listed; opafy26 404s). 22/24 consumed archives size-verified unchanged 2026-12-21; FY2016/FY2017 were relocated upstream to renamed ZIPs whose members are SHA-256-identical (container repackaging only). |
| cook-sao | Closed series through 2024-12-30 (Socrata rowsUpdatedAt 2026-04-02); no refresh expected. |
| fjc-judges | Rebuilt 2026-12-20 from the current official CSVs (4,098 judges; the November 26 bundle is superseded). |
| scdb | 2026_01 remains the only listed release (data.php re-checked 2026-12-21); all 10 consumed archives size-identical to the retained raws; bytes unverified (no hash lock). |
| open-policing | All 88 consumed archives size-identical at the publisher with unchanged listing vintages (February 2023 / April 2020); a six-archive sample re-downloaded 2026-12-21 is SHA-256-identical. |
| courtlistener | S3 bulk latest remains 2026-09-30 (checked 2026-12-20); December 31 additions announced but no objects posted yet. |
| onet | O*NET 31.1 (December re-touch of the ZIP), published 2026-12-20; official release notes match the file-inventory diff exactly. |
| qcew | 2025 annual snapshot (acquired 2026-10-18). Source refresh remains on hold at the owner's instruction. |
| fars | 2024 Annual Report File; source ETag matches the lock and no Final file is posted (checked 2026-12-20). |
| sahie | 2024 edition byte-identical to the consumed copy (checked 2026-12-20). |
| ice-287g | All 12 publisher data/cache blobs identical at publisher HEAD (2026-12-20); only MOA PDFs and tooling advanced. |
| ice-reference | facilities-latest.parquet consumed at upstream revision 73471df3 (2026-12-20): 881 facilities; the +3 stored delta equals the source diff exactly. |
| ice-detention-management | Publisher advanced workflow/tooling only; data files unchanged (checked 2026-12-20). |
| uscis | Publisher HEAD equals the consumed pin (checked 2026-12-20). |
| medicaid-enrollment | November 2026 Performance Indicators release (CSV SHA-256 620a0699…), published 2026-12-20; monthly coverage through 2026-08 (preliminary totals reconcile to the CMS report highlights). |
| cms-dmepos-geography | CY2014–CY2024 edition set, frozen 2026-11-29. |
| cms-dmepos-suppliers | CY2014–CY2024 edition set, frozen 2026-11-29. |
| cms-dmepos-referrers | CY2014–CY2024 edition set, frozen 2026-11-29. |
| cms-dmepos-supplier-services | CY2014–CY2024 edition set, frozen 2026-11-29. |
| cms-dmepos-directory | Supplier locator payload of 2026-12-20 (genuinely changed vs November: +228/−355/1,202 modified of 56,755); independent datastore count matches. |
| cms-dmepos-market | CBSA 2015–2025 and State/County 2020–2025 editions, frozen 2026-11-29. |
| cms-dmepos-fees-2026 | January/April/July/October 2026 schedules, unchanged (head verified 2026-12-20); 2027 is a separate product. |
| cms-dmepos-fees-2027 | DME27-A (listed December 2026, effective 2027-01-01), published 2026-12-20; CMS has not yet posted DME27-B/C/D. |
| cms-dmepos-jurisdiction | October 2026 edition added 2026-12-20; all 16 earlier tables bit-identical to the prior release. |
| cms-dmepos-program | Source editions through June 2023/June 2024 plus codebooks, frozen 2026-11-29. |
| cms-pecos | Snapshot of 2026-12-22, PECOS extract week 2026-12-13..19 (rebuilt 2026-12-23; +3,726/−625 NPIs and 1,370 eligibility changes vs the prior snapshot); next check 2026-12-30. |
| fda-orangebook | 2026_11 Orange Book edition (FDA Last-Modified 2026-12-11), published 2026-12-20; lossless byte-for-byte source reconstruction verified. |
| wpp | UN WPP 2024 Demographic Indicators (medium variant) with the UN's January 2026 interim Togo correction as its own table; compatibility view added 2026-12-21. Next UN revision expected with WPP 2026. |
| wdi-slice | Three World Bank WDI series (SP.DYN.LE00.IN, NY.GDP.PCAP.CD, NY.GDP.MKTP.KD.ZG), 1960–2025, from the pinned 2026-12-16 WDI bulk edition; current release published 2026-12-21. |
| census-pep | Vintage 2025 complete (7 exports) plus Vintage 2026 state/national totals and change (released 2026-12-17, added 2026-12-23); remaining Vintage 2026 geographies not yet published by Census — next check 2027-01-06. |
| dol-h2b | FY2026 Q4 H-2B disclosure workbooks (posted 2026-11-12, hash-pinned). The current release (2026-12-21) is the completed selected-field projection: 21 retained application fields and 9 retained worksite fields, with employer/contact names and other identifying free text excluded. |
| bea-county-economics | BEA Regional Economic Accounts county release of 2026-12-02 (CAINC1/CAGDP1/CAGDP2), built 2026-12-21; source ZIP identities pinned. |
| fema-disasters | Snapshot of 2026-12-26 (70,707 designations; four added Colorado county designations and two re-issued with revised dates on disaster 4966 vs the prior snapshot); source changes about daily — next check 2027-01-02. |
| cms-ma-partd-enrollment | November and December 2026 plan and contract reports (December added 2026-12-23); January 2027 files bring the plan-year rollover — next check 2026-12-30. |
| cdc-places | December 2025 PLACES release (BRFSS 2022–2023), built 2026-12-21 from the v3 export endpoint (the legacy Socrata bulk endpoint is sunset as of 2026-12-22). |
| nces-ccd | CCD SY 2025-26 Final 1a nonfiscal files (data as of 2026-07-29), built 2026-12-21; full parse reconciled exactly against the official companion controls. |
| epa-echo | EPA ECHO Exporter weekly snapshot built 2026-12-20, published 2026-12-21; lossless against the source files, with the FRS program-link and NAICS/SIC extracts from the same pull. |
| cms-dmepos-fees-history | Historical DMEPOS fee schedules, listed editions 1998–2025 plus long-record files through 2026, rebuilt 2026-12-21 from the pinned 2026-11-29 CMS inventory (125 archives re-downloaded with zero drift). Current revision (8ac0767a, 2026-12-22) verified readable by both released clients. |
| hud-fmr | HUD Fair Market Rents FY2023-FY2027 with Small Area FMRs, revisions and effective-dated exceptions; built 2026-12-22 from the 24-file hash-locked source packet verified that day (huduser.gov challenges plain clients; the controlling Federal Register notices supply effective dates). |
| cms-medicare-geography | CMS Medicare Geographic Variation PUF, years 2014-2024 all present in the data (built 2026-12-22; 36,994 rows equal the portal total; 7 portal-API control rows string-exact). |
| cms-medicare-enrollment | CMS Medicare Monthly Enrollment, January 2013-August 2026 (built 2026-12-22 from the 217,145,420-byte source; 590,454 rows equal the portal total; TOT=OM+MA exact on every monthly row). |
| federal-election-returns | Federal general-election returns 2016-2024 (FEC workbooks verbatim 2016-2022; Clerk of the House 2024 PDF cross-checked 472/472; built 2026-12-22); 2026 results not yet published by the sources. |
| cms-aco-performance | MSSP results PY2013-PY2025 (incl. the Jul-Dec 2019 six-month file), organizations/participants 2014-2026, county assignment 2016-2024 (latest CMS publishes); built 2026-12-22 from 52 pinned CSVs; the PY2024-revised/PY2025 files are byte-identical to the November control. |
| wdi | World Bank WDI edition 2026-12-16 (bulk CSV generated 2026-12-18, retrieved and built 2026-12-22): complete CC BY-4.0 subset, 1,491 series x 266 entities x 1960-2025; the 6 SIPRI-licensed series are excluded from data and catalog-flagged. |
| oflc-wages | All six OFLC wage-year vintages 2021-22 through 2026-27 from flag.dol.gov, verbatim (built 2026-12-23); the 2025-26 vintage is the 2025-08-01 revision — the July 2025 original is not distributed by the source. |
| cms-hospital-payments | Medicare inpatient (CY2013-2024) and outpatient (CY2015-2024) provider-level PUFs, all 22 current editions verbatim (built 2026-12-23; 25 source pins re-checked unchanged post-publish); CMS suppression preserved. |
| cms-drug-spending | CMS drug spending dashboards: Medicare Part B, Part D, and Medicaid annual files, current editions (built 2026-12-23); three programs kept as separate universes. |
| census-acs5 | ACS 2020-2024 5-year Detailed Tables (12 tables, 236 variables) at US/state/county/tract, built 2026-12-23 from the table-based Summary File; the release geography file omits 14 Suffolk County NY tracts (documented); jam values preserved, never zero. |
| cms-partd-prescribers | Medicare Part D Prescribers by Provider, all 12 official editions CY2013-2024 verbatim (built 2026-12-23; CY2024 source bytes match the audited pin); no CY2025 exists upstream; CMS suppression preserved distinct from zero/NULL. |
| cms-partd-geography-drug | Medicare Part D Prescribers by Geography and Drug, all 12 official editions CY2013-2024 verbatim (built 2026-12-23); drug-name strings are CMS-published, none invented; suppression preserved. |
| cms-partd-provider-drug | Medicare Part D Prescribers by Provider and Drug, all 12 official editions CY2013-2024 verbatim (built 2026-12-23, one year staged per admission; CY2024 source bytes match the audited pin); <11-claims redaction documented, nothing forced to reconcile. |
| cms-hospital-finance | Hospital cost reports FY2011-FY2024 (all 14 editions; report fiscal years end through 2025-10-31), Medicare inpatient provider totals CY2013-CY2024 (all 12) and Care Compare quality tables (editions published 2026-10/2026-12), built 2026-12-26; CMS refreshes cost reports each fall, inpatient PUF each spring, provider-data quarterly — next check 2027-01-02. |
| dol-pwd | FY2026 Q4 and FY2025 Q4 cumulative OFLC disclosure editions (built 2026-12-24); next quarterly files expected with the FY2027 Q1 release — next check 2026-12-30. |
| fhfa-hpi | March 31, 2026 vintage of the annual county HPI workbook (106,252 county-years, 1975-2025), built 2026-12-26; FHFA updates the annual series each spring — next check 2027-01-25. |
| nces-cip-soc | CIP 2020 x SOC 2018 crosswalk workbook (published 2020-04-30, unchanged), built 2026-12-26; NCES revises on classification updates — next check 2027-03-26. |
| college-scorecard | Most Recent Cohorts: institution file released 2026-11-02, field-of-study file released 2026-10-15, built 2026-12-26 — next check 2027-02-26. |
| hrsa-hpsa | HRSA detail files of 2026-12-26 (primary care, dental, mental health), built 2026-12-27; HRSA regenerates them daily — next check 2027-01-26. |
| medicaid-nadac | 2025 final file and the 12-23-2026 edition of the 2026 weekly file, built 2026-12-26 — next check 2027-01-04. |
| medicaid-sdud | 2025 full year (restated 2026-11-24) and 2026 Q1-Q2, built 2026-12-26; quarterly source — next check 2027-02-26. |
| census-cbp | Census County Business Patterns 2017–2023 (built 2026-12-22); 2023 is the newest source year and Census has announced no 2024 release date. Not Customs and Border Protection — see `cbp` above. |
| cms-dmepos-referrer-services | CMS DMEPOS by Referring Provider and Service, all 11 annual editions CY2014–2024, built 2026-12-22; source bytes SHA-256-identical to the November 2026 locks. |
| hmda | 2025 public national HMDA snapshot (frozen by FFIEC/CFPB 2026-06-02), built 2026-12-22; transmittal-sheet reconciliation exact. Later resubmissions accrue to the separate dynamic dataset, not this snapshot. |

Client releases: datapond-python 0.1.8 is on PyPI (published 2026-12-20; fixes
the duckdb 2.x `connect()` crash in 0.1.7 — older installs can pin
`duckdb<2`). datapond-r 0.1.1 is on CRAN. Both released clients read DuckDB
storage format v1.0.0; databases are published in that format and verified
with both clients before promotion.
