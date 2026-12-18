# Data findings — Kloud Kart, two years of history

**Author:** Ekua Micah Abakah-Paintsil · **Date:** 2026-12-13, last updated 2026-12-18
**Source of every number:** `work/jobs/01_diagnose.py` on the full history (`/home/jovyan/data/history`), run on the pinned Spark container (4 CPUs / 6 GB) in 856 s. Output: `work/reports/diagnosis/diagnosis_counts.md`. How each problem was first found by hand is in `work/explore_data.ipynb`.

## Summary

Adwoa's report cannot answer Nana's question as written, for two reasons.

**Three data problems each change the promotion numbers on their own:**
- **November 2025 was exported twice.** Black Friday 2025 revenue comes out at 38.28M instead of 19.36M GHS.
- **The new storefront renamed two event types.** 43 of 74 promotions show zero views.
- **A gateway stamped app orders an hour late for 14 months.** In two-hour sale windows, about 12% of order lines land in the wrong window.

**There is also a method problem:** the report adds up each window but never compares it with an ordinary day, so it cannot say whether a sale paid for itself.

The remaining problems are real but smaller: Finance's missing discounts, month-end statuses, a bulk reseller, re-sent events, late arrivals, small files, format differences, and 583 events just outside the history's first and last day. Several things look wrong and are not; they are listed at the end.

## Reconciliation

Every raw row accounted for, from the exports to the curated tables.

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Event rows in the export files: old storefront | 35,338,244 | | |
| Event rows in the export files: new platform | 72,585,144 | | |
| **All event rows** | **107,923,388** | | |
| − re-sent copies (an `event_id` seen before) | | −429,495 | F-06 |
| − failed a rule, kept in `lake.kk.quarantine` | | −583 | F-12: times just outside the history (0 with an unknown event word) |
| **= events in `lake.kk.events`** | **107,493,310** | | + the 583 in quarantine = 107,493,893, exactly the number the generator reported creating |
| Order-line rows in the export files | 5,310,290 | | 25 exports |
| − second copy of re-exported lines | | −220,811 | F-02: November 2025 exported again on 2026-01-05 (newest copy kept) |
| **= lines in `lake.kk.order_lines`** | **5,089,479** | | 2,894,210 orders |
| of which: app order time moved back one hour | 1,274,221 | kept | F-03 (the diagnosis measured 1,274,179 late against their click; the 42-line gap is explained below) |
| Finance correction rows | 1,891 | | |
| → applied | 1,884 | | F-05 |
| → duplicate (pasted twice) | 2 | applied once | |
| → order line not in the history | 5 | returned to Finance | also kept in `lake.kk.quarantine` with the 2 duplicates |

The pipeline recomputes these counts on every run without an extra pass over the data. Raw rows come from the Parquet footers, and the other counts come from Spark observations collected during the write. It stores them in `lake.kk.reconciliation` and stops if the totals do not add up, or if the quarantine does not hold exactly the rows counted as failed. Order lines: 0 failed a rule.

## Findings, ranked by risk

Ranked by danger to Nana's decision. The IDs (F-01 to F-12) are the labels used in the code comments, so they are stable; the order below is by danger, not by ID. M-01 is a method problem, not a data problem.

### F-02: November 2025 order lines exported twice — Severity: High
- **What it is:** November's lines arrive in the normal export (2025-12-02) and again in an extra export on 2026-01-05. The second copy carries the final status.
- **How I detected it:** I grouped order lines by `order_id + line_no` across all exports. Every repeated line appears in exactly those two exports.
- **Scale:** 220,811 lines appear twice; 31,012 of them changed status between the copies, all from `pending` to a final status.
- **Effect on the client's number:** Black Friday 2025 revenue is **38,279,386.00 instead of 19,361,422.35 GHS**, almost exactly double. Every November promotion is inflated the same way.
- **What I did about it:** I keep one row per order line, the one from the latest export, which has the final status. `export_copies` records how many copies there were.
- **Residual risk:** A future re-export of any month is handled the same way and shows up in the reconciliation.

### F-01: New storefront, new event words — Severity: High
- **What it is:** From 14 July 2025 the platform writes `view` and `add_to_cart`. The old storefront wrote `page_view` and `cart_add` for the same actions.
- **How I detected it:** I counted the event words per storefront. `search`, `wishlist` and `purchase` are unchanged.
- **Scale:** old storefront `page_view` 26,462,803 and `cart_add` 3,610,649; new platform `view` 54,353,439 and `add_to_cart` 7,415,279.
- **Effect on the client's number:** Adwoa's script counts only the old words, so **43 of 74 promotions show zero views and zero cart adds**. Inside promotion windows it sees 1,924,257 of 5,548,101 views, which means 65% are invisible.
- **What I did about it:** I map both vocabularies to one set (`view`, `cart_add`, `search`, `wishlist`, `purchase`) and keep the original word in `event_type_raw`.
- **Residual risk:** a third vocabulary in a future export. Every new clickstream file's event words are checked before the build, and the run stops on an unknown word instead of leaving those rows out (drill 2, PM-02; decisions log entry 75).

### F-03: App orders stamped one hour late (1 Mar 2025 – 30 Apr 2026) — Severity: High
- **What it is:** Every order line has a `purchase` click seconds before it. For app orders in this period, the order time is one hour after the click.
- **How I detected it:** I matched each order line to its own purchase click and measured the gap per channel. Web (2,390,563 lines) and WhatsApp (511,224) have no late orders. The first late order is on 2025-03-01 00:01 and the last on 2026-04-30 23:58.
- **Scale:** 1,274,179 of 2,187,692 app lines are about an hour late. In sale windows, **43,324 lines were counted outside their window and 2,030 inside a window they did not belong to**, out of 374,036 window lines (≈12%).
- **Effect on the client's number:** a sale lasts two hours, so the hour moves orders across its edges: about 1 in 8 sale-window lines lands in the wrong window, which shifts both the sale's takings and its comparison weeks.
- **What I did about it:** I subtract the hour from app orders whose corrected time falls in the period, and keep the exported time in `order_ts_exported`. Check: after the fix, **0** orders are still late.
- **Residual risk:** the period is inferred from the data; the payment provider has not confirmed it (see Could not verify). And 42 lines were moved by mistake:
  - *Check of the fix (`tools/open_checks.py`, `reports/data_quality/open_checks.json`):* the build moved 1,274,221 app lines back an hour. 1,274,179 of them are late against their own purchase click, exactly the diagnosis count. The other **42 were moved by mistake**.
    - All 42 were exported between 00:00 and 00:12 on 1 May 2026, and each sits 5–57 seconds after its click: they were stamped correctly.
    - The build's rule tests the corrected date. A line exported at 00:10 on 1 May becomes 23:10 on 30 April, inside the period, so it is moved.
    - The rule was written that way on purpose, to catch a real late order placed at 23:30 on 30 April (stamped 00:30 on 1 May). That hour holds both kinds of line, and only the purchase click can tell them apart.
  - *Accepted:* 42 of 5,089,479 lines (0.0008%) sit one hour early, on 30 April 23:00–23:59 instead of 1 May 00:00–00:59. That hour is outside the evening sale windows. Fixing it would mean joining every app order of that hour to the clickstream inside the build, for 42 lines; I chose to document it instead. Decisions log entry 73.

### M-01: The report has no "ordinary day" to compare with — Severity: High (method)
- **What it is:** The script totals each window. A two-hour evening window always sells something; the question is how much *more* it sold.
- **How I detected it:** by reading Adwoa's script: every figure it prints is a window total, and nothing in it looks at the same hours outside a sale.
- **Scale:** all 74 promotions.
- **Effect on the client's number:** no number in the report can show whether a sale paid for itself.
- **What I did about it:** I compare each window with the same clock hours on the nearest four clean weeks (ADR-005); all 74 promotions found four.
- **Residual risk:** paydays and public holidays are not modelled, so a sale that fell on one may look better than it was (ADR-005).

### F-05: Finance's missing app discounts (FS2603A) — Severity: Medium
- **What it is:** App orders in flash sale FS2603A were recorded with a zero discount. Finance's file lists the true amounts.
- **How I detected it:** I matched every correction row to the order lines. All matching rows are FS2603A app lines with a recorded discount of 0.
- **Scale:** 1,884 of Finance's 1,891 rows, all in one promotion; GHS 307,125.81 of discount missing on the lines that earn money.
- **Effect on the client's number:** FS2603A revenue is **2,382,056.08 instead of 2,034,473.57 GHS** across every order status (the corrected figure is 14.6% lower). On the lines that earn money (delivered and pending), the pipeline's before/after versions give **2,147,542.89 instead of 1,840,417.08 GHS** (14.3% lower).
- **What I did about it:** I labelled every row of the file first, then applied the good rows in one MERGE with the reason on each line, and tagged the before and after versions of the table (ADR-004).
- **Residual risk:** 5 rows name order lines that are not in the history; they are sent back to Finance and kept in the quarantine (see Could not verify).

### F-04: The bulk reseller — Severity: Medium (real, but it distorts results)
- **What it is:** Customer `C0100001` (written `100001` in old exports) buys about 110 units per line.
- **How I detected it:** the diagnosis compares each customer's average quantity per line and share of revenue; one customer stands far apart from the rest.
- **Scale:** **35.4% of all gross revenue and 34.8% of sale-window revenue.**
- **Effect on the client's number:** one order landing in a two-hour window can decide whether that sale looks good.
- **What I did about it:** I keep the customer, because the business is real, and report every result with and without them. The verdicts use the figures without the reseller.
- **Residual risk:** if the reseller's buying was caused by the sales, leaving them out understates every lift; the decision errs on the careful side, and both views are in `promo_results`.

### F-11: Statuses are a month-end snapshot — Severity: Medium
- **What it is:** Each export is taken on the 2nd, so the last days of a month are still `pending`. November's re-export shows that pending lines later become cancelled or returned.
- **How I detected it:** the diagnosis counts order-line statuses after removing duplicates, and November's two copies (F-02) show 31,012 lines that were still `pending` in the first export moved to a final status in the second.
- **Scale:** 554,092 pending lines after removing duplicates; 46,660 of them inside promotion windows.
- **Effect on the client's number:** late-month sales may be slightly overstated.
- **What I did about it:** revenue counts `delivered` and `pending` lines and leaves out `cancelled` and `returned`. Pending lines inside each window are reported so the memo can call them unverified.
- **Residual risk:** the final status of pending lines is unknown except for November 2025.

### F-06: Re-sent events (9–13 Feb 2026) — Severity: Low for promotions
- **What it is:** The file `ingest_date=2026-02-16/part-00001-resend.parquet` repeats events from 9–13 February 2026 with the same `event_id`s.
- **How I detected it:** the diagnosis counts the rows of the one file named `resend` and compares every `event_id` across the whole history; the repeats are exactly that file's rows.
- **Scale:** 429,495 events.
- **Effect on the client's number:** traffic for those days is inflated. No promotion ran on 9–13 Feb 2026 (`tools/open_checks.py`: no promotion starts before 14 Feb and ends on or after 9 Feb), so promotion results are unaffected, even if the copies had been kept.
- **What I did about it:** I keep one row per event. The reconciliation proves exactly the copies are removed, and a full build fails if the count differs from 429,495.
- **Residual risk:** a re-sent copy that differs from its original in any column would not be removed; the count check would then fail the build loudly.

### F-07: Folders are named by arrival date, not event date — Severity: Low for totals, High for design
- **What it is:** New-platform events sit in a later day's folder, up to 7 days late. Old-storefront folders are by arrival month.
- **How I detected it:** comparing each event's own date with the date in its folder name.
- **Scale:** 9,678,736 new-platform events arrive late.
- **Effect on the client's number:** reprocessing "March" by reading only March's folders would miss March's late events.
- **What I did about it:** everything is keyed on the event's own time. A one-month reprocess reads every folder that can hold that month and is checked against the full rebuild (`08_verify_month.py`: MATCH).
- **Residual risk:** an event arriving later than the 11th of the following month would be missed by a one-month reprocess (a full rebuild still includes it).

### F-08: 8,843 tiny files — Severity: none for numbers, high for speed
- **What it is:** for the first three months after the switch, the platform wrote about 96 files a day.
- **How I detected it:** counting the clickstream files and their sizes per day.
- **Scale:** 8,843 files, average 34.4 KB, out of 9,229 clickstream files in total.
- **Effect on the client's number:** none; speed only. Each file costs a fixed amount to open. Measured in the runtime report: those days read from the raw folders took 15.53 s, against 1.15 s from the curated table.
- **What I did about it:** reports read the curated table, never the raw folders, and the read settings pack small files together (ADR-003).
- **Residual risk:** frequent appends, such as a live feed added to this history, could create small files again; the maintenance job's compaction is the remedy. Measured on a scratch table built from these days as they arrived: 10,939 files merged into 93, and a daily query 31.69 s → 2.21 s, with every row unchanged (runtime report, maintenance).

### F-09 / F-10: Format differences between the two systems — Severity: Low for promotions
- **What it is:** the two systems write the same facts differently: customer ids are a number in old exports (`120818`) and `C0120818` in new ones; anonymous shoppers are empty in the old clickstream and `0` in the new one; event prices are in pesewas on the new platform.
- **How I detected it:** comparing the formats column by column per storefront; the same product costs exactly 100.0× more in the new data.
- **Scale:** anonymous shoppers 11,048,623 events (old) and 22,725,749 (new), both ≈31% of their storefront, which shows `0` means "not logged in".
- **Effect on the client's number:** none on promotions if left alone (revenue comes from orders), but customer counts and event prices would be wrong.
- **What I did about it:** customer ids are unified to `C0000123`, both forms of "anonymous" become null, and event prices are converted to cedis.
- **Residual risk:** none known.

### F-12: Shopping sessions that cross the edges of the history — Severity: none for promotions
- **What it is:** events with times just outside 1 Oct 2024 – 30 Sep 2026: shopping sessions that started before the first day or ran past the last one. They are real events, not corrupt ones, and the generator counts them in its total, but they are outside the period Nana asked about.
- **How I detected it:** not by the diagnosis. `tools/contract_checks.py`, run on the finished tables on 15 Dec 2026, failed the rule "event time inside the history"; a query by day, storefront and event type gave the breakdown below.
- **Scale:** 583 events. 113 are from the old storefront on 30 Sep 2024 between 23:19 and 23:59 (99 views, 14 cart adds); 470 from the new platform on 1 Oct 2026 between 00:00 and 00:25 (368 views, 39 searches, 39 cart adds, 24 wishlists). No purchases.
- **Effect on the client's number:** none on promotions (no purchases, outside every sale window and baseline week). Two edge hours of `hourly_category` carried views from outside the history, which a 90-day or monthly query by Adwoa near those dates would have included.
- **What I did about it:** they break the rule "time inside the history", so they are not written to `lake.kk.events`; they are kept whole in `lake.kk.quarantine` with that reason, and the reconciliation counts them. Curated events + quarantine = the generator's 107,493,893 exactly.
- **Residual risk:** none for the numbers; the diagnosis's own range check missed them, which is why the contract checks now run on the finished tables.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Old timestamps have no time zone; new ones are UTC | Mixing them sounds like an hour's error | Ghana is UTC+0 all year with no daylight saving, so the wall clock and UTC are the same |
| 12–13 July 2025 nearly empty (258 and 87 events) | Looks like a failed load | The platform cut-over weekend: a real outage. It is not filled in, and it is excluded from comparison weeks. The 71 order lines on those days are app orders from late on 11 July; after the hour fix there are **0** |
| 10,773 order lines at price 0.00 | Looks like a pricing bug | `FREEGIFT` lines on sale orders: real items given away |
| Product 10846 has 13.5% of all events | Looks like a bot or duplicates | A genuinely popular item. It matters for task skew, not for the numbers |
| Orders from Lagos | Not in Ghana | Kloud Kart's Nigeria pilot |
| 6,751,325 searches without a product | Looks like missing data | A search has no product until the shopper clicks one |
| 5,109,890 purchase clicks vs 2,894,210 orders | Looks like a mismatch | One purchase click per order **line** (5,089,479), not per order |

## Could not verify

- **Profit.** There are no costs or margins in any export, so "paid for itself" is measured in revenue after discount (see `improvement.md` for the one figure Finance must supply).
- **The gateway hour.** It is inferred from 1.27M orders against their own clicks, but the provider has not confirmed it.
- **Final status of pending lines**, except November 2025.
- **The 5 "customer complaint refund" rows** (`KK-92266425`, `KK-97696443`, `KK-94277295`, `KK-97820888`, `KK-91950602`). They are not in this history.
- **Effects around a sale**, such as shoppers waiting for it or buying less afterwards. These are not measured.
- **Future exports that change meaning without changing shape.** Every new export is checked for column names and types, new event words, and order prices or discounts that change unit, and the run stops on any of them (drill 2, PM-02). Not detected: a timestamp that keeps its type but switches clock (local time vs UTC). Accra is UTC+0 all year, so today this cannot shift a sale window; it would matter only if an exporting system moved to another time zone.
