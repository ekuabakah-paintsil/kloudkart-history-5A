# ADR-004: How duplicates and corrections are applied

**Status:** Accepted · **Author:** Ekua Micah Abakah-Paintsil

## Context
- **Events:** 429,495 rows re-sent for 9–13 Feb 2026, with the same `event_id`.
- **Order lines:** 220,811 lines exported twice (Nov 2025, on 2025-12-02 and 2026-01-05); 31,012 changed status between the copies.
- **Finance corrections:** 1,891 rows for FS2603A. 2 are exact duplicates, 5 name order lines that are not in the history, and 0 are unreadable.

## Decision
**Events: keep one row per `event_id`, removed inside each event day.** The rows are grouped by event day (needed anyway to write the daily table), then whole rows are compared inside each group (`dropDuplicates()` after dropping the source file name, the only column in which a copy differs). Comparing whole rows uses a hash table; comparing by `event_id` alone made Spark sort every row twice (ADR-003). A re-sent copy is identical to the original, time included, so it lands in the same day. That turns two full shuffles into one (ADR-003). The removed count is observed during the write, must equal raw rows minus written rows, and on a full build must equal the diagnosis's global count (429,495), which compares every `event_id` with every other without using days. If a copy ever carried a different time, the counts would differ and the build would fail.

**Order lines: the latest export wins.** For each `order_id + line_no`, keep the row with the newest `exported_at` (window `row_number`). The later copy has the final status, so a pending line that was later cancelled is not counted as revenue. `export_copies` records how many copies existed.

**Finance corrections: label every row first, then apply.**
1. Each row of the file gets exactly one outcome, in this order:
   - `unreadable`: the CSV row did not parse (PERMISSIVE mode, `_corrupt`)
   - `duplicate`: same line, same amount and same reason as an earlier row
   - `conflicting`: the same line with two different amounts
   - `no_such_line`
   - `exceeds_line`: the discount is larger than the line's value
   - `applied`

   An assert checks that the outcomes add up to the rows in the file. The labelled file is saved as `reports/corrections/corrections_audit.csv`, and everything not applied goes back to Finance.
2. **One MERGE** updates `discount_ghs`, and `correction_reason` once that column exists (ADR-006). It changes only rows whose value differs, so running it twice changes nothing.
3. **Tags:** `finance_before` and `finance_after` (kept 365 days) mark the two versions. The before/after per promotion comes from one query run against each tag (`VERSION AS OF`), not from a copy of the table.
4. **After every rebuild, corrections are re-applied** (`run_pipeline.sh` runs 04 after 02). Corrections live in the raw file, not only in the table, so a rebuild never loses them.

## Cost if wrong
- **If "latest export wins" were wrong** (the earlier copy was the correct one): November 2025 order statuses would be wrong for the 220,811 re-exported lines, so some cancelled or returned orders could count as revenue, or the reverse. Black Friday 2025 sits in that month. The later copy carries the newer `exported_at` and final statuses, which is why it was chosen; `export_copies` keeps the evidence on every line.
- **If a correction were applied wrongly:** FS2603A's revenue would be off by up to GHS 307,126 (the full size of the fix). Guarded: every row is labelled, the outcomes must add up to the file, the before/after tags let Finance check any figure, and a second run changes 0 rows.
- **If a rebuild ran without step 04:** the order lines would lose Finance's fixes. Drill 1 showed exactly this window (about 8½ minutes, PM-01); runbook §4.2 now checks for it, and a re-run restores it.

## Quarantine: rows that fail a rule
Every curated row must pass the rules in `data_contract.md` (`common.event_problem`, `common.order_problem`): a known event word, an id, a time inside the history; for order lines a key, a known status, quantity > 0, price ≥ 0 and a discount between 0 and the line value. A row that fails is **not written** to the curated table. It goes to `lake.kk.quarantine` with the first rule it broke, its key, its time, its source file and the whole row as JSON, and the same rows are saved as `reports/data_quality/quarantine_<source>_<scope>.csv`. Finance's rejected corrections go to the same table (`source = 'finance_corrections'`), so every rejected row of every source is in one place; `corrections_audit.csv` stays as Finance's copy.

The reconciliation counts the failed rows ("left out, failed a rule (quarantined)"), and a build fails unless the quarantine received exactly that many. Cost: order lines are checked in the same pass; events are found again from the raw exports only when the main pass counted failures.

**Cost if this is wrong:** a rule that is too strict moves good rows out of Nana's numbers; they are not lost (they are in the quarantine, whole), and the reconciliation shows how many. A rule that is too loose lets a bad row through; `contract_checks.py` checks the finished tables against the same rules.

## Alternatives rejected
- **Applying the file blindly.** The 2 duplicates are harmless with an absolute amount, but the 5 unknown lines and any conflicting rows would be silent.
- **Copying the table before correcting.** It doubles storage. Iceberg already keeps the old version; the tag stops it from being expired.
- **Keeping the first export for order lines.** That keeps stale `pending` statuses.
- **Counting failed rows without keeping them** (my first design). The reconciliation said how many rows were left out and why, but not which ones: nobody could open the rows themselves. Replaced by the quarantine below. Duplicates and superseded export copies are still only counted, not quarantined: they are copies of rows that are in the table, and the raw exports keep them anyway.

## Results (full history, 13 Dec 2026)
- **Outcomes:** 1,884 applied; 2 duplicates (applied once); 5 with no such order line (sent back to Finance); 0 unreadable, 0 conflicting, 0 larger than the line. Total 1,891, equal to the rows in the file.
- **FS2603A**, revenue lines only (delivered and pending), read from the two tagged versions:

  | | Lines | Discount (GHS) | Net revenue (GHS) |
  |---|---|---|---|
  | `finance_before` | 4,378 | 306,360.49 | 2,147,542.89 |
  | `finance_after` | 4,378 | 613,486.30 | 1,840,417.08 |
  | change | 0 | +307,125.81 | −307,125.81 (−14.3%) |

  The diagnosis gave 2,382,056.08 → 2,034,473.57 for the same promotion, because it counted every status. The pipeline counts only lines that earn money (assumption 28), so its figures are lower. Both show the same correction: about a 14.5% overstatement.
- **The first run of this job failed before writing anything.** Iceberg's MERGE refused a source built with `monotonically_increasing_id()`, because the source is read twice and that function may give different values each time. The good rows are now collected (1,884 rows) and turned back into a fixed table before the MERGE. The table was untouched by the failed run: the error came at planning time.
- **Running 04 twice:** second run on 2026-12-14, rows changed **0** (`reports/corrections/corrections_before_after_rerun.json`). Same outcomes (1,884 applied, 5 no_such_line, 2 duplicate), no MERGE, no new snapshot (before and after are the same snapshot, 3991593757064398356). The tags still give FS2603A discount 306,360.49 → 613,486.30 GHS and net 2,147,542.89 → 1,840,417.08 GHS. Before this check, the job re-tagged on every run, which would have pointed `finance_before` at corrected data; that was fixed first (decisions log entry 72).
