# ADR-003: Uneven work across tasks, and the tuning profile

**Status:** Accepted after measurement · **Author:** Ekua Micah Abakah-Paintsil

## Context
Before any tuning, the default run (p0) was measured in the Spark UI. The events read (stage 7, 303 tasks, 107.9M rows) took **24 min**, with these figures:
- **Task time:** median 0.7 s (43k rows), but max 2.4 min (5.3M rows).
- **Spill:** 13.7 GiB in memory and 4.8 GiB on disk. All of it came from the few big tasks; the 75th-percentile task spilled 0 B.
- **Total task time 38 min against 24 min wall time.** 4 cores should have done the work in about 10 min, so on average fewer than 2 were busy.

**Cause, from the file footers:** the old storefront wrote 30 monthly files of about 32 MB (1.5–1.7M rows, 2 row groups each). Spark's default 128 MB split packs 3–4 of them into one task, which makes the ~5.3M-row tasks. A few long tasks spill and leave the other cores idle. The skew comes from **file sizes**, not from the popular product.

Other uneven work, known before tuning:
1. **One product is 13.5% of all events** (product 10846). It would skew any shuffle keyed on `product_id`.
2. **8,843 tiny files** (average 34.4 KB). The default 4 MB "open cost" packs them about 30 per task.
3. **200 default shuffle partitions** on 4 cores.

## What the design does before tuning
- **No shuffle on `product_id`.** The category join broadcasts the small products table, so the hot product never lands on one task.
- **The one shuffle is on `event_id`** (removing duplicates), which is evenly spread by design (a random id).
- **The bulk reseller** only matters in an aggregation by customer, which the pipeline does not do.

## Tuning: measured, step by step
All runs: full history, pinned 4 CPU / 6 GB container. Times from `reports/runs.jsonl`; stage figures from the Spark UI (history server).

| Run | What changed | Table layout | Events step | Of which: read (stage 7) | Dedupe job | Write job | Order lines | Full pipeline |
|---|---|---|---|---|---|---|---|---|
| A: p0 | nothing (baseline) | monthly (new tables) | 2,021.8 s | 24 min, max task 2.4 min, spill 13.7 GiB / 4.8 GiB | 5.6 min (200 tasks) | 3.3 min (job 8: 26 tasks; 503 tasks of the earlier stages reused, shown as skipped) | 51.1 s | about 41 min (steps summed; the run stopped at 04) |
| B: old p4 | 16 MB splits + 1 MB open cost **and** 32 shuffle partitions | daily (after 05) | 1,868.2 s | **11 min, max task 33 s, no spill** | **13 min (32 tasks)** | 7.1 min (31 tasks) | 115.8 s | 2,540 s (42.3 min) |
| C: new code + p4_final | one shuffle for dedupe and write (code); 16 MB splits only (profile) | daily | **1,033.2 s** | **3.2 min, 7.7 GiB shuffled, max task 13 s, no spill** | merged into the write job | 14 min: one stage of 165 tasks (the read stage was reused, shown as skipped); 54 min of task time, no spill, median task 19 s, max 52 s | **64.7 s** | **1,498 s (25.0 min)** |
| D: whole-row dedupe | duplicates removed by comparing whole rows (hash) instead of by `event_id` (sort) | daily | **597.8 s** | 3.1 min (job 6: 689 tasks) | merged into the write job | **6.6 min** (job 7: 165 tasks; the read stage reused, shown as skipped). Run C's write was 14 min: the hash-based dedupe halved it | 64.7 s | **1,071 s (17.9 min): target met** |
| E: final code | all steps in one Spark session | daily | 610.7 s | — | merged into the write job | — | 57.0 s | **936 s (15.6 min)** |

**Adaptive execution, measured separately (one month, 2026-03, cold start each, 14 Dec 2026):** `p4_final` (AQE on) against `p5_final_aqe_off`, which differs only in `spark.sql.adaptive.enabled=false`. Whole month 206 s on vs 194 s off, with two more AQE-on runs at 143 s and 220 s, so the gap is inside this machine's noise. The UI shows what AQE does: the dedupe-and-write stage ran as 30 tasks instead of 200 (most of the 200 are empty, since a month has about 31 days), and the small stages as 1–4 tasks instead of 200. Results identical (MATCH). AQE stays on: no cost, fewer empty tasks, and it adapts as the data grows.

**What run B proved, and what it did not:**
- **The split fix works.** Same read, 24 → 11 min; the slowest task 2.4 min → 33 s; spill gone; all 4 cores busy (45 min of task time in 11 min). Kept.
- **32 shuffle partitions made things worse.** 8.4 GiB in 32 pieces is about 270 MB each, and duplicate removal took 13 min against 5.6 with 200. Rejected; `p2_shuffle_32.conf` stays as the record of a rejected hypothesis.
- **B changed two things at once** (the profile, and the table layout from monthly to daily, because 05 ran between A and B). That is my sequencing mistake. The stage-level numbers separate the effects: the read stage is unaffected by layout, the dedupe job is the shuffle setting, and the extra write job is the daily layout.
- **The rows were shuffled twice:** once by `event_id` to remove duplicates (job 7), then again by day so Iceberg could write daily files (job 8). Run C removes one of the two, a code change, in ADR-004's terms: group once by event day and remove duplicates inside each day. That is safe because a re-sent copy has the same time as the original, and the build checks it on every run against the diagnosis's global count (429,495).

## Decision
`work/tools/profiles/p4_final.conf`: 16 MB read splits and 1 MB open cost; Spark's other defaults kept. Plus the one-shuffle build in `02_build_curated.py`.

**What run C's write stage showed (stage 9):** 54 min of task time in 14 min of wall time, so all 4 cores were busy, with no spill and low GC. The stage was CPU-bound. The plan explains why: `dropDuplicates(["event_id"])` keeps "the first" value of every other column, and Spark can only do that for text columns with a sort-based aggregate, which **sorts all 107M rows twice**. A re-sent copy is identical in every column except the file it came from, so run D drops the file name and compares whole rows. Spark then uses a hash table with no sort at all. The duplicate-count check guards the assumption: if a copy ever differed in any column, the count would not be 429,495 and the build would fail.

**Run D result:** the events step fell from 1,033.2 s to 597.8 s (−42%), and the full pipeline from 1,498 s to **1,071 s (17.9 min), under the 20-minute target.** The duplicate count again matched the diagnosis exactly (429,495), which confirms on the real data that re-sent copies are identical rows.

Run C confirms it: the full pipeline went from about 41 min (A) and 42.3 min (B) to **25.0 min**. The read-and-shuffle stage went from 24 min to 3.2 min. The answers are unchanged: the same reconciliation (429,495 duplicates, equal to the diagnosis's global count), the same 1,884/5/2 corrections, and the same promotion table, **identical cell by cell** to run A's (`promo_results_p0.csv`). After run C the 20-minute target was not yet met; run D removed the sort in the write job and met it.

## Cost if wrong
- **If the tuning does not carry over to other machines or to triple volume:** the rebuild could miss the 20-minute target again. The cost is time, not correctness: every run checks its counts, and the one-month reprocess (2 min) is what routine work uses. The signal is `runs.jsonl`; the profiles make each setting one line to change back.
- **If whole-row deduplication ever kept a real copy** (a re-sent event that differs in some column): duplicates would stay in the table and inflate views and cart adds. Guarded: on a full build the removed count must equal the diagnosis's independent count (429,495), otherwise the build fails.
- **If the small-split setting hurts other inputs:** more, smaller tasks add scheduling overhead. Measured cost so far is none (run B onward), and it is a single line in `profiles/p4_final.conf` to revert.

## Alternatives rejected
- **Salting the hot product key.** It is not needed while no shuffle is keyed on product. It would add a second aggregation for no gain.
- **Raising memory or cores.** Not allowed; numbers taken with raised limits don't count.
- **Repartitioning raw input to N.** It adds a full shuffle. Choosing the split size at read time (`maxPartitionBytes`, `openCostInBytes`) spreads the work for free.
- **Bigger splits (256 MB)**, my first plan for the tiny files. The p0 evidence shows the opposite problem: splits were already too big for the old files. Rejected before running.
