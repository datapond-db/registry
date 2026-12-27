# datapond registry

Central registry of curated DuckDB databases built from public government and research data.

## What is datapond?

datapond is a collection of clean, queryable DuckDB databases built from messy public data sources. Each database is:

- **Reproducible** -- built from public source files with a scripted pipeline
- **Queryable** -- stored as a single `.duckdb` file with documented tables
- **Accessible** -- query over HTTP without downloading the full file first, or download a local copy for repeated disk reads. Transfer volume and runtime depend on the query
- **Documented** -- includes a `_metadata` table and full README

## Quick start

```bash
uv pip install datapond
```

```python
import datapond

# See what's available
datapond.list()

# Connect and query over HTTP (no full download required first)
con = datapond.connect('eoir')
con.sql("SELECT * FROM proceedings LIMIT 5").show()

con.close()

# Optional: download the complete file for local use
datapond.download('eoir')
```

Or from R ([CRAN package](https://CRAN.R-project.org/package=datapond)):

```r
install.packages("datapond")
library(datapond)
dp_list()
con <- dp_connect("eoir")
DBI::dbGetQuery(con, "SELECT * FROM proceedings LIMIT 5")
dp_disconnect(con)
```

## Available databases

Row totals sum stored data tables, which may have different units and overlapping records; they are not counts of unique people or events. File size is disk storage, not required RAM. Source cadence and a build date do not promise an automatic future refresh. See each dataset's README for keys, coverage and query limits.

| Database | Rows | Tables | Size | Coverage | Last rebuilt | Source |
|----------|------|--------|------|----------|--------------|--------|
| [eoir](https://github.com/ian-nason/eoir-database) | 175,777,707 | 97 | 4.746 GiB | 1990-2026 | 2026-12-20 | DOJ Executive Office for Immigration Review |
| [ice](https://github.com/ian-nason/ice-database) | 23,568,538 | 6 | 1.821 GiB | 2003-2026 | 2026-09-14 | Deportation Data Project (FOIA litigation) |
| [fec](https://github.com/ian-nason/fec-database) | 364,357,436 | 10 | 20.163 GiB | 2004-2026 | 2026-12-20 | Federal Election Commission |
| [clinicaltrials](https://github.com/ian-nason/clinicaltrials-database) | 59,949,300 | 48 | 5.867 GiB | 1999-2026 | 2026-11-16 | AACT / Clinical Trials Transformation Initiative |
| [cms-medicare](https://github.com/ian-nason/cms-medicare-database) | 132,947,347 | 3 | 12.073 GiB | 2013-2024 | 2026-07-06 | Centers for Medicare & Medicaid Services |
| [cms-stars](https://github.com/ian-nason/cms-stars-database) | 67,665 | 5 | 0.006 GiB | 2027 Star Ratings (Oct 2026 release; 2028 QBP) | 2026-12-20 | Centers for Medicare & Medicaid Services |
| [openpayments](https://github.com/ian-nason/openpayments-database) | 172,450,995 | 6 | 16.261 GiB | 2013-2025 | 2026-07-07 | CMS Open Payments (openpaymentsdata.cms.gov) |
| [dol-visas](https://github.com/ian-nason/dol-visas-database) | 8,987,531 | 2 | 2.843 GiB | FY2015-FY2026 | 2026-12-25 | DOL Office of Foreign Labor Certification disclosure files |
| [ipeds-db](https://github.com/ian-nason/ipeds-database) | 27,889,094 | 25 | 2.224 GiB | 1997-2025 | 2026-11-16 | National Center for Education Statistics (NCES) |
| [fjc](https://github.com/ian-nason/fjc-database) | 21,264,437 | 3 | 2.500 GiB | civil SY1988 through FY2026 (pending as of 2026-09-30); criminal defendants SY1970 through FY2026; appeals SY1971 through FY2026 (pending as of 2026-09-30) | 2026-12-20 | Federal Judicial Center (Integrated Database) |
| [cbp](https://github.com/ian-nason/cbp-database) | 52,065,682 | 8 | 1.526 GiB | 2000..2026-10 | 2026-12-22 | Deportation Data Project (CBP FOIA releases) |
| [ussc](https://github.com/ian-nason/ussc-database) | 13,962,089 | 9 | 0.687 GiB | FY2002-FY2025 | 2026-09-16 | U.S. Sentencing Commission |
| [cook-sao](https://github.com/ian-nason/cook-sao-database) | 3,171,690 | 5 | 0.389 GiB | 2011-2024 | 2026-09-15 | Cook County State's Attorney's Office (county open-data portal) |
| [fjc-judges](https://github.com/ian-nason/fjc-judges-database) | 38,055 | 6 | 0.003 GiB | 1789-2026 | 2026-12-20 | Federal Judicial Center (Biographical Directory of Article III Federal Judges) |
| [scdb](https://github.com/ian-nason/scdb-database) | 677,452 | 9 | 0.077 GiB | 1791-2026 | 2026-09-15 | The Supreme Court Database (Washington University in St. Louis) |
| [open-policing](https://github.com/ian-nason/open-policing-database) | 230,002,705 | 2 | 8.059 GiB | 2000-2020 | 2026-09-16 | Stanford Open Policing Project |
| [courtlistener](https://github.com/ian-nason/courtlistener-database) | 2,277,934 | 20 | 3.028 GiB | 2026-09-30 snapshot; disclosure reports 1987-2022; other tables vary | 2026-10-18 | Free Law Project (CourtListener bulk data) |
| [onet](https://github.com/ian-nason/onet-database) | 468,883 | 12 | 0.011 GiB | 2005-12..2026-08 | 2026-12-20 | U.S. Department of Labor, Employment and Training Administration (O*NET) |
| [qcew](https://github.com/ian-nason/qcew-database) | 3,096,467 | 6 | 0.182 GiB | 2025 annual; snapshot acquired 2026-10-18 | 2026-10-18 | U.S. Bureau of Labor Statistics, Quarterly Census of Employment and Wages |
| [fars](https://github.com/ian-nason/fars-database) | 190,798 | 4 | 0.025 GiB | 2024 Annual Report File; first release 2026-04-01 | 2026-10-18 | NHTSA National Center for Statistics and Analysis, Fatality Analysis Reporting System |
| [sahie](https://github.com/ian-nason/sahie-database) | 406,007 | 3 | 0.013 GiB | 2024 | 2026-11-02 | U.S. Census Bureau SAHIE |
| [ice-287g](https://github.com/ian-nason/ice-287g-database) | 5,792 | 2 | 0.015 GiB | 2002-07-02 through listing 2026-11-10 | 2026-11-16 | Deportation Data Project (public records and FOIA) |
| [ice-reference](https://github.com/ian-nason/ice-reference-database) | 4,413 | 4 | 0.024 GiB | Facility scope since Jan 2025 (ICE website listings through 2026-12-09); office lists Sep 2025; county boundaries 2024 | 2026-12-20 | Deportation Data Project (public records and FOIA) |
| [ice-detention-management](https://github.com/ian-nason/ice-detention-management-database) | 58,810 | 22 | 0.010 GiB | Source file dates through 2026-07-20; pulls through July 2026 | 2026-11-03 | Deportation Data Project (public records and FOIA) |
| [uscis](https://github.com/ian-nason/uscis-database) | 11,206,545 | 2 | 0.364 GiB | Receipt dates through 2026-02-11; earlier source date anomalies retained | 2026-11-03 | Deportation Data Project (public records and FOIA) |
| [medicaid-enrollment](https://github.com/ian-nason/medicaid-enrollment-database) | 11,366 | 2 | 0.004 GiB | 2017-06..2026-08 | 2026-12-20 | Centers for Medicare & Medicaid Services |
| [cms-dmepos-geography](https://github.com/ian-nason/cms-dmepos-geography-database) | 453,689 | 11 | 0.026 GiB | CY2014–CY2024 only; frozen 2026-11-29 | 2026-11-29 | Centers for Medicare & Medicaid Services |
| [cms-dmepos-suppliers](https://github.com/ian-nason/cms-dmepos-suppliers-database) | 784,738 | 11 | 0.146 GiB | 2014–2024 | 2026-11-29 | Centers for Medicare & Medicaid Services |
| [cms-dmepos-referrers](https://github.com/ian-nason/cms-dmepos-referrers-database) | 4,192,271 | 11 | 0.582 GiB | 2014–2024 | 2026-11-29 | Centers for Medicare & Medicaid Services |
| [cms-dmepos-supplier-services](https://github.com/ian-nason/cms-dmepos-supplier-services-database) | 5,982,724 | 11 | 0.317 GiB | 2014–2024 | 2026-11-29 | Centers for Medicare & Medicaid Services |
| [cms-dmepos-directory](https://github.com/ian-nason/cms-dmepos-directory-database) | 56,628 | 1 | 0.016 GiB | snapshot 2026-12-20 | 2026-12-20 | Centers for Medicare & Medicaid Services |
| [cms-dmepos-market](https://github.com/ian-nason/cms-dmepos-market-database) | 58,202 | 2 | 0.009 GiB | CBSA 2015–2025; State/County 2020–2025 | 2026-11-29 | Centers for Medicare & Medicaid Services |
| [cms-dmepos-fees-2026](https://github.com/ian-nason/cms-dmepos-fees-2026-database) | 144,797 | 21 | 0.032 GiB | January, April, July and October 2026 | 2026-11-29 | Centers for Medicare & Medicaid Services |
| [cms-dmepos-fees-2027](https://github.com/ian-nason/cms-dmepos-fees-2027-database) | 36,244 | 6 | 0.011 GiB | 2027-01..2027-01 | 2026-12-20 | Centers for Medicare & Medicaid Services |
| [cms-dmepos-jurisdiction](https://github.com/ian-nason/cms-dmepos-jurisdiction-database) | 6,124 | 17 | 0.008 GiB | 2022-01..2026-10 | 2026-12-20 | Centers for Medicare & Medicaid Services |
| [cms-dmepos-program](https://github.com/ian-nason/cms-dmepos-program-database) | 28,798 | 493 | 0.143 GiB | Source editions through June 2023 and June 2024; ICD9/10 codebooks | 2026-11-29 | Centers for Medicare & Medicaid Services |
| [cms-pecos](https://github.com/ian-nason/cms-pecos-database) | 2,084,491 | 2 | 0.030 GiB | Snapshot 2026-12-22 (PECOS extract week 2026-12-13 to 2026-12-19) | 2026-12-23 | Centers for Medicare & Medicaid Services |
| [fda-orangebook](https://github.com/ian-nason/fda-orangebook-database) | 74,479 | 3 | 0.004 GiB | 2026_11 Orange Book edition (FDA Last-Modified 2026-12-11) | 2026-12-20 | U.S. Food and Drug Administration |
| [wpp](https://github.com/ian-nason/wpp-database) | 85,120 | 4 | 0.033 GiB | 1950-2101 | 2026-12-21 | United Nations, Department of Economic and Social Affairs, Population Division |
| [wdi-slice](https://github.com/ian-nason/wdi-slice-database) | 52,937 | 3 | 0.004 GiB | 1960-2025 | 2026-12-21 | The World Bank, World Development Indicators (edition 2026-12-16) |
| [census-pep](https://github.com/ian-nason/census-pep-database) | 90,002 | 10 | 0.010 GiB | Vintage 2025 (2020-04-01..2025-07-01) + Vintage 2026 state/national (..2026-07-01) | 2026-12-23 | U.S. Census Bureau, Population Estimates Program |
| [dol-h2b](https://github.com/ian-nason/h2b-database) | 164,456 | 3 | 0.004 GiB | FY2026 (H-2B disclosure, FY2026 Q4 edition) | 2026-12-21 | DOL Office of Foreign Labor Certification disclosure files |
| [bea-county-economics](https://github.com/ian-nason/bea-county-economics) | 3,500,015 | 6 | 0.134 GiB | CAINC1 1969-2025; CAGDP1/CAGDP2 2001-2025 (BEA release 2026-12-02) | 2026-12-21 | U.S. Bureau of Economic Analysis, Regional Economic Accounts |
| [fema-disasters](https://github.com/ian-nason/fema-disasters) | 146,730 | 6 | 0.015 GiB | 1953-2026 | 2026-12-26 | FEMA OpenFEMA API (Disaster Declarations Summaries v2) |
| [cms-ma-partd-enrollment](https://github.com/ian-nason/cms-ma-partd-enrollment-database) | 17,162 | 2 | 0.002 GiB | 2026-11..2026-12 | 2026-12-23 | Centers for Medicare & Medicaid Services |
| [cdc-places](https://github.com/ian-nason/cdc-places) | 3,363,346 | 6 | 0.143 GiB | BRFSS 2022-2023 (December 2025 release) | 2026-12-21 | CDC PLACES (BRFSS small-area estimates) |
| [nces-ccd](https://github.com/ian-nason/nces-ccd-database) | 11,384,106 | 7 | 0.092 GiB | School year 2025-26 (Final 1a, data as of 2026-07-29) | 2026-12-21 | U.S. Department of Education, National Center for Education Statistics |
| [epa-echo](https://github.com/ian-nason/epa-echo) | 11,136,616 | 4 | 0.828 GiB | ECHO weekly build 2026-12-20 (programs extracted on differing dates; 5-year/12-quarter compliance windows) | 2026-12-21 | U.S. Environmental Protection Agency, ECHO |
| [cms-dmepos-fees-history](https://github.com/ian-nason/cms-dmepos-fees-history-database) | 14,123,533 | 394 | 0.646 GiB | Listed editions 1998-2025 (grid); long-record files through 2026 | 2026-12-21 | Centers for Medicare & Medicaid Services |
| [census-cbp](https://github.com/ian-nason/census-cbp-database) | 134,251,676 | 6 | 1.058 GiB | 2017..2023 | 2026-12-22 | U.S. Census Bureau, County Business Patterns |
| [cms-dmepos-referrer-services](https://github.com/ian-nason/cms-dmepos-referrer-services-database) | 17,615,201 | 11 | 1.053 GiB | CY2014-2024 (11 annual editions; no CY2013 or CY2025 detail file exists upstream) | 2026-12-22 | Centers for Medicare & Medicaid Services |
| [hmda](https://github.com/ian-nason/hmda-database) | 13,548,943 | 5 | 1.123 GiB | Activity year 2025 (snapshot frozen 2026-06-02) | 2026-12-22 | Federal Financial Institutions Examination Council (FFIEC) / Consumer Financial Protection Bureau (CFPB) |
| [hud-fmr](https://github.com/ian-nason/hud-fmr-database) | 2,038,677 | 12 | 0.114 GiB | FY2023-FY2027 | 2026-12-22 | U.S. Department of Housing and Urban Development, Office of Policy Development and Research |
| [cms-medicare-geography](https://github.com/ian-nason/cms-medicare-geography) | 1,531,039 | 4 | 0.037 GiB | 2014-2024 (annual; 2014-2024 PUF edition published 2026-04) | 2026-12-22 | Centers for Medicare & Medicaid Services, Office of Enterprise Data and Analytics (OEDA) |
| [cms-medicare-enrollment](https://github.com/ian-nason/cms-medicare-enrollment) | 4,233,684 | 4 | 0.175 GiB | 2013-01..2026-08 (monthly + annual-mean 'Year' rows; no 2026 'Year' row yet) | 2026-12-22 | Centers for Medicare & Medicaid Services, Office of Enterprise Data and Analytics (OEDA) |
| [federal-election-returns](https://github.com/ian-nason/federal-election-returns-database) | 218,915 | 21 | 0.020 GiB | 2016-11-08..2024-11-05 | 2026-12-22 | Federal Election Commission; Clerk of the U.S. House of Representatives |
| [cms-aco-performance](https://github.com/ian-nason/cms-aco-performance-database) | 1,429,031 | 53 | 0.065 GiB | 2013-01-01..2026-12-31 | 2026-12-22 | Centers for Medicare & Medicaid Services, Medicare Shared Savings Program |
| [wdi](https://github.com/ian-nason/wdi-database) | 27,022,984 | 8 | 0.170 GiB | 1960-2025 | 2026-12-22 | The World Bank, World Development Indicators (edition 2026-12-16, bulk CSV generated 2026-12-18) |
| [oflc-wages](https://github.com/ian-nason/oflc-wages-database) | 4,662,905 | 10 | 0.132 GiB | Wage years 2021-07-01 to 2027-06-30 | 2026-12-23 | DOL Office of Foreign Labor Certification wage library (flag.dol.gov) |
| [cms-hospital-payments](https://github.com/ian-nason/cms-hospital-payments-database) | 3,140,129 | 23 | 0.106 GiB | 2013-01-01..2024-12-31 | 2026-12-23 | Centers for Medicare & Medicaid Services (data.cms.gov Medicare Provider Utilization and Payment PUFs) |
| [cms-drug-spending](https://github.com/ian-nason/cms-drug-spending-database) | 33,849 | 4 | 0.008 GiB | 2020-01-01..2024-12-31 | 2026-12-23 | Centers for Medicare & Medicaid Services (data.cms.gov drug spending dashboards) |
| [census-acs5](https://github.com/ian-nason/census-acs5-database) | 21,011,981 | 6 | 0.239 GiB | 2020–2024 (5-year) | 2026-12-23 | U.S. Census Bureau, American Community Survey 2020-2024 5-year table-based Summary File |
| [cms-partd-prescribers](https://github.com/ian-nason/cms-partd-prescribers-database) | 14,637,006 | 13 | 2.605 GiB | CY2013-2024 (12 annual editions; complete official history, no CY2025 yet) | 2026-12-23 | Centers for Medicare & Medicaid Services |
| [cms-partd-geography-drug](https://github.com/ian-nason/cms-partd-geography-drug-database) | 1,351,221 | 13 | 0.054 GiB | CY2013-2024 (12 annual editions; complete official history, no CY2025 yet) | 2026-12-23 | Centers for Medicare & Medicaid Services |
| [cms-partd-provider-drug](https://github.com/ian-nason/cms-partd-provider-drug-database) | 304,308,179 | 13 | 10.353 GiB | CY2013-2024 (12 annual editions; complete official history, no CY2025 yet) | 2026-12-23 | Centers for Medicare & Medicaid Services |
| [cms-hospital-finance](https://github.com/ian-nason/cms-hospital-finance-database) | 293,145 | 31 | 0.077 GiB | 2011-01-01..2025-10-31 | 2026-12-26 | Centers for Medicare & Medicaid Services (data.cms.gov: HCRIS Hospital Provider Cost Report; Medicare Inpatient Hospitals by Provider PUF) |
| [dol-pwd](https://github.com/ian-nason/dol-pwd-database) | 2,554,602 | 8 | 0.464 GiB | 2024-10-01..2026-09-30 (FY2025 Q4 and FY2026 Q4 cumulative editions) | 2026-12-24 | U.S. Department of Labor, Office of Foreign Labor Certification quarterly disclosure files (ETA-9141 prevailing wage, PW worksites, ETA-9035 LCA worksites) |
| [nces-cip-soc](https://github.com/ian-nason/nces-cip-soc-database) | 23,429 | 12 | 0.004 GiB | CIP 2020 x SOC 2018 classifications (workbook published 2020-04-30) | 2026-12-26 | U.S. Department of Education, NCES (IPEDS CIP 2020 resources); SOC titles BLS/OMB |
| [fhfa-hpi](https://github.com/ian-nason/fhfa-hpi-database) | 106,258 | 4 | 0.007 GiB | 1975-2025 (annual; March 31, 2026 vintage) | 2026-12-26 | Federal Housing Finance Agency (FHFA), House Price Index |
| [medicaid-nadac](https://github.com/ian-nason/medicaid-nadac-database) | 3,148,121 | 3 | 0.074 GiB | 2025-01-01 to 2026-12-23 (weekly; 2026 partial) | 2026-12-26 | Centers for Medicare & Medicaid Services, data.medicaid.gov |
| [medicaid-sdud](https://github.com/ian-nason/medicaid-sdud-database) | 7,931,976 | 3 | 0.347 GiB | 2025 Q1 to 2026 Q2 | 2026-12-26 | Centers for Medicare & Medicaid Services, data.medicaid.gov |
| [hrsa-hpsa](https://github.com/ian-nason/hrsa-hpsa-database) | 224,255 | 9 | 0.022 GiB | Snapshot of 2026-12-26 | 2026-12-27 | Health Resources and Services Administration (HRSA), Bureau of Health Workforce |
| [college-scorecard](https://github.com/ian-nason/college-scorecard-database) | 242,597 | 11 | 0.149 GiB | Pooled cohorts, 1999-00 to 2025-26 (varies by variable) | 2026-12-26 | U.S. Department of Education, College Scorecard |

See [CHANGELOG.md](CHANGELOG.md) for refresh history.

## Registry format

The [`registry.json`](registry.json) file contains metadata for all databases. Each entry includes:

- `id` -- short identifier used by the client packages (quote it in SQL if it contains a hyphen)
- `name` -- human-readable name
- `description` -- what the database contains
- `rows`, `tables`, `size_gb` (in GiB) -- scale information
- `source`, `source_url` -- original data source
- `github` -- build repository
- `huggingface` -- Hugging Face dataset page
- `attach_url` -- direct URL for DuckDB remote attach
- `dictionary_url` -- link to the database's `DICTIONARY.md`
- `data_date_range` -- period the data covers (e.g. `2004-2026`, `FY2015-FY2026`)
- `last_rebuilt` -- date the `.duckdb` file was last built (`YYYY-MM-DD`)
- `update_frequency` -- source cadence and rebuild policy; this field does not guarantee an automatic refresh
- `maintainer` -- who maintains this database
- `license` -- data license
- `updated` -- registry update date; newer clients also compare remote file identity when updating a local copy

The website renders `dictionary_url`, `data_date_range`, `last_rebuilt`, and `update_frequency` on every card, so please fill them in.

## Contributors

| Who | What |
|-----|------|
| [Ian Nason](https://github.com/ian-nason) | Registry, [Python client](https://github.com/datapond-db/datapond-python), [website](https://github.com/datapond-db/website), and the databases attributed to him in `registry.json` |
| [Paul Goldsmith-Pinkham](https://github.com/paulgp) (`paulgp`, HF `paulgp85`) | Build pipeline and original release of the `ipeds-db` database (the datapond copy is rebuilt from a fork) |

Each database's build repository is linked in the table above; the `maintainer` field in `registry.json` records who owns each entry.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for how to add a new database to the registry.

## Links

- **Python package:** [pypi.org/project/datapond](https://pypi.org/project/datapond/)
- **R package:** [CRAN](https://CRAN.R-project.org/package=datapond) (0.1.1); [development source](https://github.com/datapond-db/datapond-r)
- **Website:** [datapond-db.github.io/website](https://datapond-db.github.io/website)
- **GitHub org:** [github.com/datapond-db](https://github.com/datapond-db)

## License

This registry is licensed under the MIT License. Individual databases have their own licenses as specified in the registry.
