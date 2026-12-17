# ADR-001: Is distributed processing justified, today and at triple the volume?

**Status:** Accepted after measurement on the pinned containers · **Author:** Ekua Micah Abakah-Paintsil

## Context
- **Adwoa's script** reads two years of events into one pandas frame, then filters it 74 times. It runs on a 2 CPU / 2 GB laptop.
- **Today's volume:** 107.9M raw event rows (107.5M after duplicates), 5.31M order-line rows and 9,229 clickstream files, 2.16 GB compressed on disk.
- **The brief's question** is whether a distributed engine is needed, or whether a better single-machine job would do. It asks for an answer at today's volume and at triple, **tested against a single-machine alternative that was actually run**.

## Options tested (all on the pinned limits)
| Option | What it is | File |
|---|---|---|
| A. Adwoa's script, unchanged | loads everything, then filters | `analyst_promo_report.py` |
| B. A better single-machine job | pandas, two passes by day, so memory is tied to one day, not two years | `work/jobs/09_single_machine.py` |
| C. Spark local mode, 4 CPU / 6 GB | the pipeline in `work/jobs/` | `run_pipeline.sh` |

Both B and C apply the same cleaning rules. `compare_engines.py` checks that they agree, promotion by promotion, so the comparison is between two correct answers.

## Measurements
| | A. Adwoa | B. Single machine | C. Spark |
|---|---|---|---|
| Today: exit code / time | **137** (killed after 35 s, while loading events) | **0 / 321 s** | 0 / 936 s (whole pipeline) |
| Today: peak memory | the 2 GB limit (would need roughly 50–65 GB) | **1,715 MB (84% of the limit)** | n/a (bounded by the 6 GB container) |
| Largest size that survives | **2% of the history** (2.17M events); killed at 5% | — | — |
| Triple: exit code / time | not run (fails at x1) | **137** (killed after about 18 min) | **0 / 2,684 s (44.7 min)** |
| Triple: peak memory | | over the 2 GB limit | |
| Agrees with Spark? | her logic on Spark: 43 of 74 promotions with zero views, as in her report | **IDENTICAL** on all 74 promotions (`engine_comparison.json`) | — |

How triple volume is made: the generator cannot make it (`--scale` stops at 2.0), so `KK_COPIES=3` reads every file three times and makes `event_id` and `order_id` unique per copy. This tests three times the rows and files without writing 6 GB of new raw data, and without touching the evidence. What it does not test: the copies repeat the same days, customers and promotions, so the data's shape (skew, busy hours) is today's, only three times heavier. That is the question asked (the same business at three times the volume), but a business that grew unevenly, for example one category far more than the rest, would put more pressure on the busiest tasks than this test shows.

## Decision
**Use Spark (local mode, one machine) for the history and the monthly reprocess.** The measurements support this rule:

- **Today:** a careful single-machine job does finish (5.4 min, 1.7 GB, identical answers), so size alone does not force a distributed engine today. It runs at 84% of the laptop's memory, though, with almost no headroom.
- **At triple volume** (expected within a year), the same job is killed for memory, while Spark on the same kind of machine finishes in 44.7 min with results that check out to the cent. Spark's design keeps each task's share small and spills to disk instead of dying; its time grows in step with the data (2.9× for 3×).
- **Beyond size,** the pipeline needs all-or-nothing commits, versions to roll back to, Finance's before/after, and a one-month reprocess that provably equals a full rebuild. Spark with Iceberg gives these on one engine; the single-machine job would have to rebuild each of them by hand.

**Rule of thumb for Nana:** while one day's data fits comfortably in a laptop's memory, a careful single-machine job is enough; once it does not (we are there at ×3), use Spark. It is still one machine, not a cluster.

## Cost if wrong
- **If Spark was unnecessary** (a careful single-machine job would have done): Kloud Kart carries a heavier tool than it needs. The cost is small: Spark runs on the same single machine, needs no cluster or licence, and the pipeline's commands are already written. What would be wasted is mainly learning time for whoever maintains it.
- **If the single-machine job had been chosen and this decision is right:** within a year (at about triple volume) the report would start dying again exactly as Adwoa's did, measured: the single-machine job was killed at 3×. Nana would be back to no answer before a budget decision, plus a rewrite under time pressure. That cost is much larger, which is why the decision leans to Spark.
- **If even one machine is not enough later:** the rebuild at 3× already takes about 45 min, over the 20-minute target. The signal is `runs.jsonl` (PIPELINE seconds growing with volume). The fix is more cores for the same code before any cluster; the cost of being wrong here is one slower rebuild, not wrong numbers, because the one-month reprocess stays fast.

## Consequences
- Adwoa's script is not "fixed"; it is replaced. Her **logic** was ported to Spark unchanged (job 10) to show that the old numbers came from the data problems, not from the engine.
- One machine is enough for **local mode**. This decision does not ask for a cluster; it asks for an engine that splits the work into tasks and spills to disk instead of dying.
- **Revisit when the volume nears triple:** on 4 cores the full rebuild then takes about 45 min, over the 20-minute target. The fix is more cores for the same code (time divides roughly by the cores added), not a different engine. Routine updates use the one-month reprocess, which reads 1/24 of the data.
