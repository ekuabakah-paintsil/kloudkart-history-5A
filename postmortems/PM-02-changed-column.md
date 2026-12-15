# Post-mortem: drill 2, a column changed in a new export (self-run before submission)

**Author:** Ekua Micah Abakah-Paintsil · **Written within a day of the incident:** 2026-12-14 (drill run the same afternoon)
Blameless: this describes what the system allowed to happen, not who did what.

**This drill was run by me, before submission.** The instructor's unannounced drills take place after the work is submitted, so I recreated the failure myself: three changed exports dropped beside the real history, caught by the same check every run uses. If the instructor's drill is run on this environment, its post-mortem will be added as a separate file within a day. Preparing it found one real gap in the pipeline (a new event word would have been absorbed silently), which was closed before the rehearsal; the drill itself found one runbook instruction that misleads.

## Summary
Three changed copies of a real clickstream export (`clickstream/ingest_date=2026-10-03/part-00000.parquet`, 623 rows) were dropped beside the history as a new export in `clickstream/ingest_date=2099-01-01/`, one at a time, by `work/tools/drill2_rehearsal.py`: a renamed column, a retyped column, and the same column with a new value. For each, the pipeline's export check (the first step of every run) **stopped before writing anything** and named the file, the column, and what was expected against what was found. The fake file was removed after each case and a final clean check confirmed the history untouched. Nothing was written to any table.

## Timeline (all UTC, 2026-12-14)
| Time | What happened | Source |
|---|---|---|
| ~09:30 | Preparing for drill 2: reading `check_exports` showed it checked column names and types only. A new event word in an existing column would be dropped at write time as "unknown" and the run would still succeed | code review |
| ~09:32 | Event-word check added: every new clickstream file has its `event_type` column read and the run stops on an unknown word (decisions log 75); tested first on fake export files in a separate scratch folder | `common.py` |
| 14:20:06 | Attempt 1: script run with `python`. Failed at import (`No module named 'pyspark'`) before creating anything | terminal |
| 14:21:02 | Attempt 2, with `spark-submit`. All three cases stopped, but every message also listed an extra column `ingest_date`: the drill script had read the template with `pq.read_table`, which added the folder name as a column. Case 3 was rejected for that extra column only and **never reached the event-word check**, so it proved nothing | terminal |
| 14:22 | Script fixed to read the single file (`pq.ParquetFile`) | `drill2_rehearsal.py` |
| 14:22:36 | Attempt 3 started | terminal |
| 14:22:40 | Case 1, renamed column: `price_ghs: expected no such column, found int64; price_pesewas: expected int64, found missing` | terminal |
| 14:22:40 | Case 2, retyped column: `price_pesewas: expected int64, found string` | terminal |
| 14:22:40 | Case 3, new values: `event_type has words the pipeline does not know: ['basket_add'] (known: ['add_to_cart', 'cart_add', 'page_view', 'purchase', 'search', 'view', 'wishlist'])` | terminal |
| 14:22:41 | Fake file removed; clean check passed: legacy events 35,338,244 · platform events 72,585,144 · order lines 5,310,290 (the raw totals in the reconciliation) | terminal |

## Detection
Each change was caught by the export check, under a second after the file was in place, **before Spark read a single row and before any write**. The message names the file and the exact column, and ends with what to do next.

## Was the change caught or absorbed?
Caught, all three. Without the check:
- **Renamed column:** Spark reads every source with an explicit schema, so a column under a new name is simply not found and reads as empty (null). Event prices from that export would have gone blank with no error.
- **Retyped column:** the read would either fail mid-build, after other tables had already been written, or produce nulls, depending on the type.
- **New event word:** the most dangerous of the three. Before the 09:32 fix, the rows would have been left out as "unknown event word" and the run would have **finished successfully**. Every cart add in that export would have vanished from Nana's promotion numbers. The reconciliation would have shown the count, but nothing would have stopped the run.

## Effect on the client's numbers
None. Nothing was written; the tables kept their last good data, and the final clean check matched the reconciliation's raw totals exactly.

## Recovery: did the runbook work?
| Runbook §5 step | As written? | What happened |
|---|---|---|
| 1. Read the message | Yes | Each message named file, column, expected and found. |
| 2. Don't delete the file, don't disable the check | Yes | (The changed files were my own test copies and were removed by the script.) |
| 3. Look at the file | **No** | The suggested `pq.read_table('<path>')` adds the folder name as an extra column, the same mistake that spoiled attempt 2. Fixed to `pq.ParquetFile`. |
| 4–7. Decide, map, re-run, tell Adwoa | Not exercised | No mapping was needed: the changed files were my own test copies. Step 4 now covers the new-event-word case (`EVENT_WORDS`). |

## Contributing factors
- The first design checked the shape of each file (names, types) but not its values; only order exports had a value check (prices and discounts).
- The drill tooling and the runbook used the same convenient pyarrow call, which behaves differently inside hive-style folders. The earlier test, run with an older pyarrow, did not show it.
- Not covered by any check, by design or not yet: a timestamp that keeps its type but changes clock (local vs UTC), and event prices that change unit with the same name and type. Event prices do not feed the promotion revenue (that comes from order lines), so the second is low risk; the first is recorded as residual.

## What went well
- The real gap was found by reading the code before the drill, not by the drill.
- Every message says what to do next, so the person on call does not need the author.
- The check costs nothing on normal runs: unchanged files are remembered, and only new files have one column read.

## Follow-up actions
| Action | Owner | Status |
|---|---|---|
| Stop on unknown event words in new clickstream files (decisions log 75) | Ekua | done 2026-12-14 |
| `drill2_rehearsal.py` fixed to read the single file; kept in `work/tools/` and referenced from runbook §5 | Ekua | done 2026-12-14 |
| Runbook §5 step 3 uses `ParquetFile`; step 4 explains new event words and why an extra column also stops | Ekua | done 2026-12-14 |
| Test the order value check (a price written in pesewas) with a full Spark run | Ekua | open: optional |
| Residual: a timestamp changing clock with the same type is not detected | Ekua | open: recorded in data_findings |
