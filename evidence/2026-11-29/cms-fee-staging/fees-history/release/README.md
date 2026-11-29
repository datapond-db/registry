---
license: other
license_name: us-government-works-cms-notices
license_link: https://www.usa.gov/government-works
pretty_name: CMS DMEPOS Historical Fee Products
---

# CMS DMEPOS historical fee products — STAGED

Complete selected CSV and tab-delimited fee products plus a legacy binary grid mislabeled CSV from the 121 inventoried pre-2026 CMS downloads, covering listed editions 1998–2025. Individual tables and omitted representations are enumerated. This is not a claim of every historical quarter or every distinct legacy text/workbook variant.

**1,408,459 rows in 294 tables. This bundle is not yet registered or publicly released in DataPond.**

Source edition, member and record boundaries are explicit. Rates are schedules, not observed spending or utilization; do not sum revisions, geographic variants or modifiers. CMS fee inclusion does not establish coverage. Original government-work attribution and third-party code-description notices apply. Text values, blank cells and original precision are preserved. Four standalone XLSX downloads were independently parsed and verified as format aliases of selected CSV grids, using their explicit currency display precision where necessary. They are excluded from product counts; original workbooks and technical comparison tables are retained. The mislabeled 1999 BIFF grid uses round-trip representations of stored numeric values; number formatting is not substituted. Source ZIPs retain original workbook bytes and styles. All parsed source rows, including headers, preambles, notes and blanks, are reconstructible from _source_rows. Remaining fixed-width/tilde TXT products can contain base-year and pricing-change fields absent from grids; they are retained and explicitly pending distinct-field review, not asserted to be duplicates.

Official index: https://www.cms.gov/medicare/payment/fee-schedules/dmepos/dmepos-fee-schedule

The corrected index has 107 edition pages and 125 downloads, including 16 joined-path pages missed by the initial inventory. Four 2026 downloads are already published separately and excluded here. No missing quarter is inferred to be unavailable just because it is not listed.

## Local portable query

```python
import duckdb
con = duckdb.connect("cms-dmepos-fees-history.duckdb", read_only=True, config={"threads":"1", "memory_limit":"128MiB", "max_temp_directory_size":"0B"})
print(con.execute('SELECT * FROM "fees_dme25_a_4f40c0439259_1" LIMIT 5').fetchall())
con.close()
```

To reproduce, install requirements.txt and run build_fee_history.py beside fee_xlsx.py, fee-inventory-complete.json and sources/. The builder hashes retained sources, enforces a 5 GiB disk reserve, and never publishes. Public R/Python checks must pass before registration. Source tables may overlap; inspect edition and member before querying.

| Edition/archive | Selected tables | Rows |
|---|---:|---:|
| DME25-A | 6 | 36191 |
| DME25-B | 5 | 36172 |
| DME25-C | 6 | 36220 |
| DME25-D | 5 | 36171 |
| DME24-A | 6 | 36175 |
| DME24-B | 6 | 36189 |
| DME24-C | 5 | 36138 |
| DME24-D | 5 | 36141 |
| DME23-B | 5 | 35933 |
| DME23C | 4 | 32567 |
| DME19-A | 6 | 36088 |
| DME19_B | 5 | 35940 |
| DME19-C | 5 | 35941 |
| DME19-D | 5 | 35943 |
| DME18-A | 3 | 18955 |
| DME18-B | 2 | 18920 |
| DME18-IFC | 3 | 19254 |
| DME18-C | 2 | 19205 |
| DME18-D | 1 | 15984 |
| DME17-A | 3 | 18955 |
| DME17-B | 2 | 18918 |
| DME17-C | 2 | 18915 |
| DME17-D | 2 | 18907 |
| DME_Rural Zip and Formats | 1 | 16285 |
| DME16-A | 3 | 19223 |
| DME-16-B | 1 | 16283 |
| DME16-C | 3 | 19342 |
| DME16-D | 1 | 16107 |
| DME15-A | 2 | 2921 |
| DME15-C | 2 | 2919 |
| DME15-D | 1 | 2889 |
| DME14_A | 2 | 3052 |
| DME14_B | 2 | 2918 |
| DME14_C | 2 | 2920 |
| DME13_A.zip | 2 | 3037 |
| L-Code-Pricing-Update.zip | 1 | 53 |
| DME13_B.zip | 2 | 3037 |
| DME13-C | 2 | 3038 |
| DME12_A | 0 | 0 |
| DME12_A | 2 | 3035 |
| DME12_A | 0 | 0 |
| DME12_A | 0 | 0 |
| DME12_C | 2 | 3035 |
| DME11_C | 2 | 3032 |
| DME11_C | 0 | 0 |
| DME11_C | 0 | 0 |
| DME11_C | 0 | 0 |
| DME11_A | 0 | 0 |
| DME11_A | 0 | 0 |
| DME11_A | 2 | 3034 |
| DME11_A | 0 | 0 |
| DME11_A | 0 | 0 |
| DMEPOS2011_ L3660_L3670_L3675 | 1 | 53 |
| DME10_OCT | 2 | 3038 |
| DME10_OCT | 0 | 0 |
| DME10_OCT | 0 | 0 |
| 2010 DME Fee Schedule  V2 | 0 | 0 |
| 2010 DME Fee Schedule  V2 | 1 | 2990 |
| 2010 DME Fee Schedule  V2 | 1 | 48 |
| 2010 DME Fee Schedule  V2 | 0 | 0 |
| DME10_C | 0 | 0 |
| DME10_C | 2 | 3038 |
| DME10_C | 0 | 0 |
| DME10_C | 0 | 0 |
| d10_janR | 2 | 3038 |
| D09_Jan_C | 2 | 3046 |
| D09_JanR.zip | 2 | 3046 |
| D08_JANR2.zip | 2 | 2676 |
| D08_Jan_C.zip | 2 | 2676 |
| D07_JAN_R.zip | 2 | 2688 |
| D07_JAN.zip | 2 | 2688 |
| D07_Jan_C | 2 | 2686 |
| D06_JAN_B.zip | 2 | 2615 |
| D06_JAN_D.zip | 2 | 2639 |
| d06_jan_r.zip | 2 | 2611 |
| d06_jan.zip | 2 | 2612 |
| D06_JAN_H.zip | 2 | 2700 |
| D06_JAN_I.zip | 2 | 2700 |
| D06_JAN_C2.zip | 2 | 2635 |
| D06_JAN_F.zip | 2 | 2700 |
| d05_Jan_c.zip | 2 | 2509 |
| d05_Janr2.zip | 2 | 2449 |
| d05_Jan_r.zip | 2 | 2450 |
| d05_Jan_d.zip | 2 | 2533 |
| d05_Jand.zip | 2 | 2439 |
| d05_Jan_b3.zip | 2 | 2452 |
| d05_Jan_b.zip | 2 | 2448 |
| d04_Jan.zip | 2 | 2667 |
| d04_Janc.zip | 2 | 2686 |
| d04_Jand.zip | 2 | 2628 |
| d04_Janb.zip | 2 | 2675 |
| d03_Jan_c.zip | 2 | 2421 |
| d03_Jan_r.zip | 2 | 2371 |
| d03_Jan_d.zip | 2 | 2428 |
| d03_Jan_b.zip | 2 | 2382 |
| d02Jan_c.zip | 2 | 2180 |
| d02Jan_d.zip | 2 | 2185 |
| d02Jan_a.zip | 2 | 2162 |
| d01Jan_c.zip | 1 | 2215 |
| d01July_c.zip | 1 | 2215 |
| DME01_A.zip | 1 | 2193 |
| DME00_B.zip | 2 | 2202 |
| DME00_C.zip | 2 | 3793 |
| DME99_C.zip | 5 | 3801 |
| DME98_D.zip | 2 | 2157 |
| DME23-A | 6 | 35971 |
| DME23-D | 5 | 35939 |
| DME22-A | 6 | 35945 |
| DME22-B | 4 | 32558 |
| DME22-C | 4 | 32565 |
| DME22-D | 5 | 35922 |
| DME22-R | 1 | 3357 |
| DME21-A | 6 | 35946 |
| DME-21AR | 2 | 3385 |
| DME21-B | 6 | 35945 |
| DME21-D | 5 | 35897 |
| DME20-A | 6 | 35989 |
| DME20-B | 4 | 32708 |
| DME20-CARES | 6 | 35989 |
| DME20-C | 6 | 36094 |
| DME20-D | 4 | 32703 |
