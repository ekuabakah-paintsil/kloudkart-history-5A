# ADR-001: Use Spark on one machine for the history; no cluster, today or at triple volume

- **Status:** Accepted
- **Date:** 2026-12-14
- **Decision owner:** Ekua Micah Abakah-Paintsil

## Context
- **Adwoa's script** reads two years of events into one pandas frame, then filters it 74 times. It runs on a 2 CPU / 2 GB laptop.
- **Today's volume:** 107.9M raw event rows (107.5M after duplicates), 5.31M order-line rows and 9,229 clickstream files, 2.16 GB compressed on disk.
- **The brief's question** is whether a distributed engine is needed, or whether a better single-machine job would do. It asks for an answer at today's volume and at triple, **tested against a single-machine alternative that was actually run**. Someone has suggested renting a cluster; someone else, a bigger laptop.

Three options were run on the pinned limits:

| Option | What it is | File |
|---|---|---|
| A. Adwoa's script, unchanged | loads everything, then filters | `analyst_promo_report.py` |
| B. A better single-machine job | pandas, two passes by day, so memory is tied to one day, not two years | `work/jobs/09_single_machine.py` |
| C. Spark local mode, 4 CPU / 6 GB | the pipeline in `work/jobs/` | `run_pipeline.sh` |

Both B and C apply the same cleaning rules. `compare_engines.py` checks that they agree, promotion by promotion, so the comparison is between two correct answers.

| | A. Adwoa | B. Single machine | C. Spark |
|---|---|---|---|
| Today: exit code / time | **137** (killed after 35 s, while loading events) | **0 / 321 s** | 0 / 936 s (whole pipeline) |
| Today: peak memory | the 2 GB limit (would need roughly 50–65 GB) | **1,715 MB (84% of the limit)** | n/a (bounded by the 6 GB container) |
| Largest size that survives | **2% of the history** (2.17M events); killed at 5% | — | — |
| Triple: exit code / time | not run (fails at x1) | **137** (killed after about 18 min) | **0 / 2,684 s (44.7 min)** |
| Triple: peak memory | | over the 2 GB limit | |
| Agrees with Spark? | her logic on Spark: 43 of 74 promotions with zero views, as in her report | **IDENTICAL** on all 74 promotions, on the five measures it computes: views, cart adds, orders, net revenue, discount (`engine_comparison.json`) | — |

How triple volume is made: the generator cannot make it (`--scale` stops at 2.0), so `KK_COPIES=3` reads every file three times and makes `event_id` and `order_id` unique per copy. This tests three times the rows and files without writing 6 GB of new raw data, and without touching the evidence. What it does not test: the copies repeat the same days, customers and promotions, so the data's shape (skew, busy hours) is today's, only three times heavier. That is the question asked (the same business at three times the volume), but a business that grew unevenly, for example one category far more than the rest, would put more pressure on the busiest tasks than this test shows.

## Decision
I run the history and the monthly reprocess on **Spark in local mode, on one machine**, and recommend **no cluster**. Today a careful single-machine job is just enough; at triple volume it dies, and Spark on the same kind of machine does not.

**Rule of thumb for Nana:** while one day's data fits comfortably in a laptop's memory, a careful single-machine job is enough; once it does not (we are there at ×3), use Spark. It is still one machine, not a cluster.

## Alternatives considered

### Alternative A: Keep Adwoa's script and buy a bigger laptop
- **How it would work:** the same script, unchanged, on a machine with enough memory to hold two years at once.
- **Why it is attractive:** no new code, and Adwoa keeps a tool she knows.
- **Why rejected:** it would need roughly 50–65 GB of memory today and three times that within a year; on the 2 GB laptop it was killed after 35 s and never survived more than 2% of the history. More memory would also not fix its answers: her logic, run on Spark (job 10), still shows 43 of 74 promotions with zero views, because the errors come from the data problems, not from the engine.

### Alternative B: A careful single-machine job (actually built and run)
- **How it would work:** `09_single_machine.py` works through the history one day at a time in two passes, so memory is tied to one day, not two years.
- **Why it is attractive:** it finished today in 5.4 min on the 2 GB laptop with answers **identical** to Spark's on all 74 promotions (views, cart adds, orders, net revenue and discount; it does not count purchases), with no new engine to learn.
- **Why rejected:** it uses 84% of the laptop's memory today, and at triple volume it was killed for memory after about 18 min. It would also have to rebuild by hand what the pipeline needs beyond size: all-or-nothing commits, versions to roll back to, Finance's before/after, and a one-month reprocess that provably equals a full rebuild.

### Alternative C: Rent a cluster
- **How it would work:** the same Spark code on several rented machines.
- **Why it is attractive:** plenty of headroom for growth, and the most common advice.
- **Why rejected:** there is no cloud budget, and it is not needed: one machine already rebuilds today's history in about 15 min and triple the history in 44.7 min with results that check out to the cent. A cluster would add cost, set-up and another system to run, for headroom the measurements do not call for yet.

## Consequences
- **What this buys:** a report that does not die as the business grows (its time grows in step with the data: 2.9× for 3×), on the hardware Kloud Kart already has. Spark with Iceberg also gives all-or-nothing commits, versions to roll back to, Finance's before/after and a provable one-month reprocess on one engine. Adwoa's **logic** was ported to Spark unchanged (job 10) to show that the old numbers came from the data problems, not from the engine.
- **What this costs:** a heavier tool than today's volume strictly needs, and the learning time for whoever maintains it. It needs no cluster or licence, and the pipeline's commands are already written.
- **What it costs the client if I am wrong:**
  - *If Spark was unnecessary:* little; it runs on the same single machine, so the cost is mainly learning time.
  - *If the single-machine job had been chosen instead:* within a year (at about triple volume) the report would start dying again exactly as Adwoa's did (measured: killed at 3×), leaving Nana without an answer before a budget decision and a rewrite under time pressure. That cost is much larger, which is why the decision leans to Spark.
  - *If even one machine is not enough later:* the rebuild at 3× already takes about 45 min, over the 20-minute target. That costs one slower rebuild, not wrong numbers, because routine updates use the one-month reprocess, which reads 1/24 of the data.
- **What would make me revisit this:** order volume nearing triple, seen in `runs.jsonl` as the full rebuild's PIPELINE seconds growing towards 20 minutes and beyond. The first fix is more cores for the same code (time divides roughly by the cores added), not a different engine; a cluster only if one machine with more cores still misses the target.

## What this survives
- **Triple volume:** the full pipeline finished at ×3 in 44.7 min with results that scale exactly as expected, where the single-machine job was killed.
- **A job killed part-way through a write** (drill 1, PM-01): Iceberg commits all or nothing, so no half-written result was visible, and the same one-month command recovered the correct numbers in 143 s.
- **A changed column in a new export** (drill 2, PM-02): the explicit schemas stop the run loudly before anything is written.
- **A month exported twice** (November 2025) and **re-sent events** (February 2026): both are removed and counted in the reconciliation, so the answers stay the same.
- **Reprocessing one month:** the month equals the full rebuild (MATCH), and the other 23 months stay untouched (UNCHANGED).
