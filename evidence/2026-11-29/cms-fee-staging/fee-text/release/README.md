---
license: other
license_name: us-government-works-cms-notices
license_link: https://www.usa.gov/government-works
pretty_name: CMS DMEPOS Fee Long Records
---

# CMS DMEPOS fee long records — STAGED

Complete selected CMS DMEPOS/PEN tilde-delimited long-record fee files, with byte-identical file aliases and unresolved layouts listed separately. These add base-year, status, region and pricing-change fields absent from the grid products. Per-table source editions define coverage; no claim of every historical quarter or format.

**7,735,668 rows in 63 tables. Not yet registered or publicly released in DataPond.**

These are fee schedules, not patient claims or observed utilization. CMS 2010 and 2016 source layouts document the 16/17-field DMEPOS and 9-field PEN schemas. Actual files use tilde delimiters. Original strings, zero padding, spaces and line endings are preserved. A terminal DOS EOF control character, where present, is recorded as source_terminal_marker in the source manifest and appended during verification; reconstructing every record and this marker reproduces the exact uncompressed source SHA256. Fields called original_base_year_fee have era-dependent meanings: for applicable 2016-and-later rural records this can contain a rural amount; it is not automatically a payable amount. The updated fee field, rural indicator, source state/rural suffix and official layout must be read together. No numeric conversion, rural expansion, payment calculation or coverage conclusion is imposed. Revisions, aliases and grid representations overlap and must not be added together.

Official index: https://www.cms.gov/medicare/payment/fee-schedules/dmepos/dmepos-fee-schedule

## Portable local query

```python
import duckdb
con = duckdb.connect("cms-dmepos-fee-text.duckdb", read_only=True, config={"threads":"1", "memory_limit":"128MiB", "max_temp_directory_size":"0B"})
print(con.execute('SELECT * FROM "text_257a6a8b5aa5_048fae9eee" LIMIT 5').fetchall())
con.close()
```

To reproduce this portable selection, install requirements.txt and run build_fee_text.py beside source-lock.json and sources/. The builder also supports the original validated historical/2026 workspace manifests. It enforces the 5 GiB reserve and never publishes. Public released R/Python tests remain required before registration. CMS attribution and third-party code-description notices apply; restricted or employer data were not used.
