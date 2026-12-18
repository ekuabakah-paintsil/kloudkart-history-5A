# Clean-clone test

**Author:** Ekua Micah Abakah-Paintsil · **Run:** 2026-12-18, 11:40–12:31 UTC · **Commits tested:** `1183f63`, then `d904b10` after the fix below

**The question:** can someone with only this repository and the README rebuild the history and get the same answers?

## Method
- Cloned the repository from GitHub into a new folder, `kk05a-clean-clone`, beside the working folder, on the same laptop (i7-10510U, 32 GB) and pinned containers. Docker names volumes after the folder, so the clone had its own empty volumes (`kk05a-clean-clone_kk-data`, `_kk-lake`, `_iceberg-jars`) and could not read or change the real ones. The real containers were stopped first, with their volumes kept.
- Followed the README as written: Step 0 (`.env` from `.env.example`, the same cohort `cohort_1`, `docker compose up -d`, generate the history), Step 1 (diagnosis), Step 2 (full build on `p4_final`, then the contract checks).
- Compared every result file with the committed copy: `git diff` for the JSON reports, and a row-by-row comparison with the order ignored for the CSVs, because Spark does not guarantee row order.
- Nothing was committed from the clone. Afterwards its containers and volumes were removed with `docker compose down -v` inside the clone folder, and the folder was deleted.

## What it found and what was fixed
The first build stopped at once: `run_pipeline.sh: line 13: syntax error near unexpected token 'newline'`. Git for Windows converts text files to Windows line endings when it checks them out, and bash inside the Linux container cannot read a script with those endings. The working folder never showed this, because its files came from a zip, not from `git clone`; anyone cloning on Windows would have hit it. The contract checks that ran next failed loudly on the missing tables, as designed.

Fix (`d904b10`, decisions log entry 106): a `.gitattributes` file keeps Unix line endings on the shell scripts, Python jobs, Spark profiles and the crontab on every machine. The clone was refreshed to that commit (`git ls-files --eol` showed `w/lf` on the scripts) and the build re-run on the same generated history.

## Results

| Step | Clean clone | Committed | Same? |
|---|---|---|---|
| History generated | 9,255 Parquet files, 2.1 GB; schema check 9,254 export files, all matching | schema check 9,254 export files, all matching | yes |
| Diagnosis (`diagnosis_counts.json`, `.md`) | every count identical, 704.7 s | 856.4 s | yes (see differences) |
| Full build, events | 107,923,388 read; 429,495 duplicates; 583 quarantined; 107,493,310 written | same | yes |
| Full build, order lines | 5,310,290 read; 220,811 second copies; 1,274,221 app times moved; 5,089,479 written | same | yes |
| Finance corrections | 1,884 applied, 5 no such line, 2 duplicates; FS2603A discount 306,360.49 → 613,486.30 | same | yes |
| Promotion report (`promo_summary.json`) | 74 promotions, 74 pay for themselves; 268,756,585.53 GHS extra net; 104,566,791.86 GHS discount | same | yes |
| `promo_results.csv`, `corrections_audit.csv` | 0 rows differ | | yes |
| Quarantine CSVs (events 583 rows, Finance 7 rows) | 0 rows differ once the `run_at` column is left out | | yes |
| Contract checks | 14 of 14 PASS, 128.2 s | 14 of 14 PASS | yes |
| Full rebuild time (`PIPELINE full (p4_final)`) | 887 s | 884 s and 982 s | within the measured range |

## Differences that are expected
- **Times and timestamps:** run times, `schema_report.json`'s `checked_at`, the quarantine files' `run_at` column and the Spark UI metrics (`ui_*.json`) record when and how fast a run went, so they change on every run.
- **Iceberg snapshot ids** in `corrections_before_after.json`: Iceberg gives every new table version a random id.
- **File counts in `change_request.json`:** 24 and 676 data files in the clone against 728 and 730 committed. The committed figures come from tables that had already been rebuilt, compacted and maintained; the clone's tables were new. In both, the rows are unchanged, `data_files_rewritten` is 0 and the query across layouts gives the same answer.
- **The diagnosis JSON's spacing and the order of its two Black Friday entries:** the committed file was written by an earlier version of the save helper (2-space indent; the current one uses 1), and Spark returns grouped rows in no fixed order. With whitespace ignored, only `seconds` and those two lines differ, with the same values.

## Conclusion
From the repository and the README alone, a fresh copy rebuilt the history and reproduced every count, every quarantined row, every Finance correction and every promotion result exactly, and passed all 14 contract rules, in the same time as the reported runs. The one fault the test found, line endings on Windows clones, is fixed and recorded.
