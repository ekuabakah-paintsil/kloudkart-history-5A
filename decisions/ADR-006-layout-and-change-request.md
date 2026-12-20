# ADR-006: Partition the curated tables by day with zstd files, and apply the change request to the existing tables without rewriting history

- **Status:** Accepted
- **Date:** 2026-12-14
- **Decision owner:** Ekua Micah Abakah-Paintsil

## Context
- **The brief** asks for file layout decisions backed by evidence: partitioning, file size, compression, and small files.
- **Mid-lab, two requests arrived:** Finance wants each corrected line to say why, and Adwoa now asks about the last 90 days by day.
- **Two readers shape the layout:** Adwoa, whose questions now look at the last 90 days by day and category, and at one promotion window at a time; and Module 5B, which the brief says will read these tables. A live pipeline reading this history wants recent days by day and category (for example, a live hour set against the same hour on recent ordinary days), which daily partitions serve; if it also appends events, daily partitions take each new day without touching the rest. (Lab 5B, as built, keeps its live figures in PostgreSQL, the analytics database its brief fixes, so it has not yet needed to read or write this history; the layout is ready for both.)

### Experiment (`07_layout_experiment.py`)
**Setup:** the same rows (events from 2026-04-01 to 2026-10-01, 31,599,681 rows) were written five ways, and three queries were timed on each, 3 runs. Each run builds a fresh query, so no run reuses an earlier run's shuffle output. Files and bytes read come from the scan node of each query in the Spark UI's SQL tab (Iceberg's "number of result data files", "number of skipped data files", "total data file size (bytes)"). Q2's promotion is FS2609C. Source: `work/reports/layout/layout_experiment.json`.

**Queries:**
- Q1: the last 90 days by day and category
- Q2: one promotion window (2 hours, 1 category)
- Q3: a full scan by category

Each query cell: first run / median of the other runs, in seconds; then files read and MB read.

| Layout | Files | MB on disk | Q1 (last 90 days) | Q2 (one promotion window) | Q3 (whole slice) |
|---|---|---|---|---|---|
| by month, zstd, 128 MB | 8 | 527.8 | 4.10 / 2.53 s · 5 files · 272.6 MB | 1.00 / 0.68 s · 1 file · 91.0 MB | 2.32 / 1.90 s · 8 files · 527.8 MB |
| by day, zstd, 128 MB | 184 | 498.6 | 2.15 / 2.09 s · 91 files · 253.3 MB | **0.12 / 0.16 s · 1 file · 3.9 MB** | 3.09 / 2.58 s · 184 files · 498.6 MB |
| by day, zstd, 8 MB files | 184 | 498.6 | 2.12 / 1.78 s · 91 files · 253.3 MB | 0.13 / 0.12 s · 1 file · 3.9 MB | 1.68 / 2.42 s · 184 files · 498.6 MB |
| by day, snappy | 184 | 649.9 | 2.23 / 1.70 s · 91 files · 331.2 MB | 0.11 / 0.11 s · 1 file · 5.4 MB | 2.11 / 2.71 s · 184 files · 649.9 MB |
| unpartitioned, sorted by time | 8 | 427.9 | 3.63 / 1.81 s · 5 files · 249.0 MB | 0.62 / 0.37 s · 1 file · 59.7 MB | 1.14 / 1.59 s · 8 files · 427.9 MB |

Write times (same run, `runs.jsonl` 2026-12-14): monthly 126.7 s, daily zstd 96.2 s, daily 8 MB 97.3 s, daily snappy 93.9 s, sorted 154.6 s.

**Small files:** the micro-batch days 2025-07-13 to 2025-10-13 (8,843 files, average 34.4 KB), read raw vs from the curated table: **15.53 s vs 1.15 s** on the first run (7.33 s vs 1.08 s after). Raw: 8,843 files, 311.7 MB read. Curated: 93 files read, 639 skipped, 198.4 MB.

**How to read the noise:** "by day, zstd, 128 MB" and "by day, zstd, 8 MB" hold identical files (every daily file is under 8 MB, so the size limit never applied). Their Q3 first runs still differ by 1.4 s (3.09 vs 1.68). Differences under about 1.5 s between layouts are therefore within run-to-run noise on this machine; the files and MB read are exact.

## Decision
I partition `events` and `order_lines` by day of their own time, write zstd files with a 128 MB target, and applied the mid-lab change request (a `correction_reason` column and the daily partitioning) to the existing tables as metadata-only changes, rewriting no history.

### Details: layout
- **Partitioning: by day.**
  - Q2, the report's question (one promotion window), reads 1 file and 3.9 MB by day against 91.0 MB by month: 23 times less data, and about 8 times faster on the first run (0.12 s vs 1.00 s).
  - Q1 (the last 90 days) reads about the same bytes either way (253 vs 273 MB), because 90 days covers three whole months. It is still faster by day (2.15 s vs 4.10 s first run), because 91 daily files give the 4 cores 91 tasks to share, against 5 monthly files.
  - Q3 (everything) reads all files in every layout. Its timing differences are inside the noise band above, so daily partitions cost nothing measurable there at this volume.
- **Compression: zstd.** Snappy files are 30% bigger (649.9 vs 498.6 MB) and no faster to read. Disk and I/O are the limit here, not CPU.
- **File size: 128 MB target.** The 8 MB test changed nothing, because a day of events is about 2.7 MB, below both limits. The test is inconclusive at this volume and is reported as such. The 128 MB target only matters once a day grows past it (for example under a live feed's appends after compaction).
- **Why not unpartitioned and sorted:** it is the smallest (427.9 MB) and the fastest whole scan, but Q2 reads 15 times more data than by day (59.7 vs 3.9 MB). It was the slowest to write (154.6 s against 96.2 s by day), and the sort has to be redone on every write. A live feed appended to the history would also break the sort order between rewrites.
- **Small files:** the curated table answers the micro-batch days 13 times faster than the raw folders on the first run (1.15 s vs 15.53 s). It opens 93 files instead of 8,843. This is the measured cost of the export's tiny files, and why reports never read the raw folders.

### Details: the change request (`05_change_request.py`)
1. `ALTER TABLE order_lines ADD COLUMNS (correction_reason string)`. Old rows read null, which is correct: they were never corrected.
2. `REPLACE PARTITION FIELD order_ts_month WITH days(order_ts)` on `order_lines`, and the same on `events`. Old files keep the monthly layout and new writes use the daily one; Iceberg plans each layout separately.
3. **Proved, not assumed:**
   - the number of data files rewritten is 0;
   - the row counts are unchanged;
   - a 120-day query spanning both layouts gives the same answer before and after.

   Results (`work/reports/layout/change_request.json`):

   | Table | Rows before → after | Data files before → after | Files rewritten | Query across both layouts | Partitioned by |
   |---|---|---|---|---|---|
   | order_lines | 5,089,479 → 5,089,479 | 728 → 728 | 0 | unchanged | `days(order_ts)` |
   | events | 107,493,310 → 107,493,310 | 730 → 730 | 0 | unchanged | `days(event_ts)` |

   `order_lines` now ends with the `correction_reason` column; `events` gained no column (the reason applies only to corrected order lines).
4. The job is idempotent: each change is skipped if already applied.

## Alternatives considered

### Alternative A: Keep monthly partitions (measured)
- **How it would work:** stay with the first build's `months(event_ts)` layout.
- **Why it is attractive:** the fewest files (8 for a half-year), and no change to make.
- **Why rejected:** the report's own question, one promotion window, reads 91.0 MB by month against 3.9 MB by day (23 times more data) and was about 8 times slower on the first run (1.00 s vs 0.12 s). The last-90-days question was also slower (4.10 s vs 2.15 s first run).

### Alternative B: Unpartitioned, sorted by time (measured)
- **How it would work:** one table with no partitions, files sorted by `event_ts` so readers skip by time ranges in the file statistics.
- **Why it is attractive:** the smallest on disk (427.9 MB) and the fastest whole scan.
- **Why rejected:** one promotion window reads 15 times more data than by day (59.7 vs 3.9 MB); it was the slowest to write (154.6 s against 96.2 s by day), and the sort must be redone on every write. A live feed's continuous appends would break the sort order between rewrites.

### Alternative C: Snappy compression (measured)
- **How it would work:** the same daily layout with snappy instead of zstd.
- **Why it is attractive:** Spark's default, and cheaper on CPU in principle.
- **Why rejected:** files 30% bigger (649.9 vs 498.6 MB) and no faster to read; disk and I/O are the limit here, not CPU.

### Alternative D: Rewrite the history in the new layout
- **How it would work:** apply the change request by rebuilding both tables in the daily layout with the new column.
- **Why it is attractive:** one uniform layout for every file.
- **Why rejected:** it costs a full rewrite (about 15 min) for no gain in correctness, and the brief asks for changes that land "without rebuilding two years of history". Compaction (job 06) can rewrite old months gradually if it is ever worth it.

### Alternative E: A new table with the new column
- **How it would work:** create `order_lines_v2` with `correction_reason` and move readers to it.
- **Why it is attractive:** the old table stays untouched.
- **Why rejected:** it breaks every reader's queries and loses the version history, including Finance's tagged before/after.

## Consequences
- **What this buys:** the report's question reads 23 times less data; the last 90 days by day and category reads only those days; the change request cost 0 rewritten files and left a query across both layouts unchanged; a live feed could append day by day.
- **What this costs:** more files (184 per half-year against 8), so a whole-history scan opens more files (measured: inside this machine's noise); and old months keep the monthly layout until compaction rewrites them, so the tables hold two layouts side by side, which Iceberg plans separately.
- **What it costs the client if I am wrong:**
  - *If daily partitions turn out wrong for a later reader* (for example one that queries by hour across long ranges): whole-history scans read 184 files per half-year instead of 8. Measured at today's volume: inside the noise band. Changing back is a metadata-only partition change (the same operation as the change request), with no history rewritten.
  - *If zstd's extra CPU mattered:* reads would be slower than snappy. Measured: no slower, and 30% smaller, so the risk is low.
  - *If the change request had been applied by rewriting history instead:* two years rewritten and the version history broken. The metadata-only change rewrote 0 files and left the query answer unchanged, so being wrong here costs nothing that cannot be undone.
- **What would make me revisit this:** a day of events growing past the 128 MB target (then the file-size limit starts to matter, and the inconclusive 8 MB test should be repeated), a live feed's appends leaving many small files per day (then compaction after every rebuild becomes compaction on a schedule), or Adwoa's questions moving to whole-history scans.

## What this survives
- **The mid-lab change request:** both tables kept every row (5,089,479 order lines and 107,493,310 events in the latest run), 0 data files rewritten, and a 120-day query across both layouts gave the same answer before and after.
- **Maintenance on the new layout:** snapshot expiry freed about 9.4 GB without changing the live data; the orphan clean-up removed 719 half-written files from a killed rebuild with the live table untouched.
- **A table full of small files, as a live feed's appends could leave:** on a scratch table built from the micro-batch days as they arrived, the same compaction merged 10,939 files of 25.8 KB into 93 (one per day) in 37 s, with every row unchanged, and a daily query went from 31.69 s to 2.21 s on the first run (`compaction_demo.json`).
- **Every later rebuild and month reprocess:** they write into the daily layout and still MATCH the full rebuild, with the other months UNCHANGED.
- **The export's 8,843 tiny files:** the curated table answers those days 13 times faster than the raw folders on the first run (1.15 s vs 15.53 s).
