# ADR-006: File layout, and the mid-lab change request

**Status:** Accepted after measurement · **Author:** Ekua Micah Abakah-Paintsil

## Context
- **The brief** asks for file layout decisions backed by evidence: partitioning, file size, compression, and small files.
- **Mid-lab, two requests arrived:** Finance wants each corrected line to say why, and Adwoa now asks about the last 90 days by day.

## Experiment (`07_layout_experiment.py`)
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

## Decision: layout
**By day, zstd, 128 MB target files.** Kept after measurement.
- **Partitioning: by day.**
  - Q2, the report's question (one promotion window), reads 1 file and 3.9 MB by day against 91.0 MB by month: 23 times less data, and about 8 times faster on the first run (0.12 s vs 1.00 s).
  - Q1 (the last 90 days) reads about the same bytes either way (253 vs 273 MB), because 90 days covers three whole months. It is still faster by day (2.15 s vs 4.10 s first run), because 91 daily files give the 4 cores 91 tasks to share, against 5 monthly files.
  - Q3 (everything) reads all files in every layout. Its timing differences are inside the noise band above, so daily partitions cost nothing measurable there at this volume.
- **Compression: zstd.** Snappy files are 30% bigger (649.9 vs 498.6 MB) and no faster to read. Disk and I/O are the limit here, not CPU.
- **File size: 128 MB target.** The 8 MB test changed nothing, because a day of events is about 2.7 MB, below both limits. The test is inconclusive at this volume and is reported as such. The 128 MB target only matters once a day grows past it (for example under 5B's streaming appends after compaction).
- **Why not unpartitioned and sorted:** it is the smallest (427.9 MB) and the fastest whole scan, but Q2 reads 15 times more data than by day (59.7 vs 3.9 MB). It was the slowest to write (154.6 s against 96.2 s by day), and the sort has to be redone on every write. Lab 5B appends events continuously, which would break the sort order between rewrites.
- **Small files:** the curated table answers the micro-batch days 13 times faster than the raw folders on the first run (1.15 s vs 15.53 s). It opens 93 files instead of 8,843. This is the measured cost of the export's tiny files, and why reports never read the raw folders.

## Decision: the change request (`05_change_request.py`)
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
   | events | 107,493,893 → 107,493,893 | 732 → 732 | 0 | unchanged | `days(event_ts)` |

   `order_lines` now ends with the `correction_reason` column; `events` gained no column (the reason applies only to corrected order lines).
4. The job is idempotent: each change is skipped if already applied.

## Cost if wrong
- **If daily partitions turn out wrong for 5B** (for example it queries by hour across long ranges): whole-history scans read 184 files per half-year instead of 8. Measured at today's volume: inside the noise band. Changing back is a metadata-only partition change (the same operation as the change request), with no history rewritten.
- **If zstd's extra CPU mattered:** reads would be slower than snappy. Measured: no slower, and 30% smaller, so the risk is low.
- **If the change request had been applied by rewriting history instead:** two years of data rewritten (a full rebuild, 16 min) and the version history broken. The metadata-only change rewrote 0 files and left the query answer unchanged, so being wrong here costs nothing that cannot be undone.

## Alternatives rejected
- **Rewriting the history in the new layout.** It costs a full rewrite for no gain to correctness. Compaction (06) rewrites old months gradually if needed.
- **A new table with the new column.** It breaks every reader and loses time travel.
