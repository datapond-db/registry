# Independent browser checks — December 20, 2026

Read-only checks used the in-app browser, without logging in, solving a challenge, downloading bulk datasets, changing security settings, or bypassing a permission prompt.

## Open Payments

The [home page](https://openpaymentsdata.cms.gov/) rendered normally: program year 2025 is available and the next update is January 2027. The [download inventory](https://openpaymentsdata.cms.gov/datasets/download) lists active PY2019–2025 ZIPs named `PGYR{year}_P06302026_06032026.zip`, plus `PHPRFL_P06302026_04032026.zip`. PY2025 is listed as 1.3 GB, PY2024 and PY2023 as 1.2 GB each. This resolves page-inventory access; it does not prove all historical payloads unchanged. No multi-gigabyte download was performed.

## IPEDS

The direct DataFiles URL initially redirected to Compare Institutions. Using **Main menu → Complete data files** opened the working ASP.NET inventory. The year menu's newest option was 2025. Its 15 displayed rows contain 13 unique file IDs: HD2025, IC2025, FLAGS2025, EFFY2025, EFFY2025_DIST, EFFY2025_HS, EFIA2025, C2025_A, C2025_B, C2025_C, C2025DEP, DRVEF122025, and DRVC2025. The flags file is repeated by survey family. Each row exposes CSV ZIP, Stata, program and dictionary links under `https://nces.ed.gov/ipeds/complete-data-files/`.

This resolves the session navigation problem. It does not complete the 496-partition historical revision comparison. Start at [IPEDS data tools](https://nces.ed.gov/ipeds/use-the-data); choose Complete data files rather than assuming a sessionless URL response contains the inventory.

## ICE

The [original-data page](https://deportationdata.org/data/ice.html) renders normally and states that its latest release covers early August 2026. It separately lists linked 2012–2023 source data and warns that identifiers do not link across releases. Processed-data revisions must not be treated as new raw source editions without comparison.

Nine visible original ZIP links were observed, in table order (five current-release types followed by four historical types):

```
https://ucla.box.com/shared/static/jh4rar1ifbczhuj3c2fack6etsxco4mk.zip
https://ucla.box.com/shared/static/867c2ituyijy15insi5kqxjkjn2tnpip.zip
https://ucla.box.com/shared/static/bonhlxvjur3jf2k84cl0yi8rdidefm8t.zip
https://ucla.box.com/shared/static/li3eje734jhnktgag0pz2vtksbyvbeei.zip
https://ucla.box.com/shared/static/rihbivpt54zek3z3xtlax41ypjml2rs0.zip
https://ucla.box.com/shared/static/3i6xhnd5cig3qacy5phxvw9cmy7a71k1.zip
https://ucla.box.com/shared/static/gjfcedj3ne4d6l6rt5sv0t6yfao18jzp.zip
https://ucla.box.com/shared/static/hanv0cqbvxole910mo63z9uy40cwwi9t.zip
https://ucla.box.com/shared/static/x6jxz982onabumgfx0dwnd39b27ggoqz.zip
```

These locators are evidence, not immutable content identities; compare hashes with the build source lock before claiming equality or rebuilding.

## CBP

The [original-data inventory](https://deportationdata.org/data/cbp.html) renders normally. Its introductory prose still mentions August apprehensions and January inadmissibles, but its actual table lists newer releases. Use table entries and files rather than the stale introductory paragraph:

| Product | Listed coverage | Approximate records | Box file ID |
|---|---|---:|---|
| Apprehensions | September 1–30, 2026 | 11K | f_2631851903341 |
| Deemed inadmissible | October 1–31, 2026 | 39K | f_2631868250063 |
| Deemed inadmissible | September 1–30, 2026 | 40K | f_2631868993561 |
| Encounters | October 1, 2024–September 30, 2025 | 254K | f_2629430140345 |

Observed download URL pattern (replace only the file ID with one of the observed IDs above):

```
https://ucla.app.box.com/index.php?rm=box_download_shared_file&shared_name=9d8qnnduhus4bd5mwqt7l95kz34fic2v&file_id=f_2631851903341
```

The source explicitly warns of overlapping and inconsistent FY2025 inadmissibles releases. Preserve release identity and reconcile overlap rather than concatenating them or substituting processed parquets. Bulk payload validation remains unfinished.

## Datapond website

The deployed site rendered all 37 datasets and the correct aggregate count. Python and R controls changed the examples and card snippets. A requested 390-pixel mobile viewport reported document client width and scroll width both 375 pixels; no document-wide horizontal overflow was measured, and the temporary override was reset. The clipboard readback was empty in the background browser, so clipboard delivery is not certified. A copy-failure message was added instead of leaving rejected clipboard promises unhandled.

The initial live audit found stale O*NET 31.0 naming, DME directory date/count, DME jurisdiction end date, a hardcoded 174M EOIR snippet, and historical update prose saying EOIR/FJC were still pending. These were corrected in the audit's registry/website changes; subsequent deployment verification is recorded separately.
