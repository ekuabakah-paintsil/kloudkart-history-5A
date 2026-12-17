# ADR-005: Judge every promotion against the same hours on ordinary weeks, not on its own total

- **Status:** Accepted
- **Date:** 2026-12-13
- **Decision owner:** Ekua Micah Abakah-Paintsil

## Context
Adwoa's report gives each promotion's total. A two-hour evening window always sells something, so the total cannot say whether the sale *added* anything. Nana's question is whether each promotion paid for itself. The brief asks for each promotion's views, cart adds, purchases, orders and revenue net of discount inside its window, "compared with the same window on comparable ordinary days, so the lift is visible, not assumed".

## Decision
I compare every promotion's window with the same clock hours on the same weekday in the 4 nearest clean weeks (1 to 4 weeks before and after), and call it paid for itself when its extra revenue after discounts is above zero without the bulk reseller.

### Details
1. **Baseline = the same clock hours, same weekday, 1 to 4 weeks before and after.** That gives 8 candidate weeks (offsets ±7, ±14, ±21, ±28 days). Hour of day and weekday are the strongest patterns in shopping, so this compares like with like.
2. **Drop a candidate week if it is spoiled:**
   - it overlaps any promotion in the same category, or a store-wide (`ALL`) one;
   - it touches the cut-over outage (12–13 Jul 2025);
   - it falls outside the history.
3. **Average the 4 nearest clean weeks.** Nearer weeks reflect the same season; four smooth out one odd week. `baseline_weeks` records how many were used.
4. **Lift = window ÷ baseline − 1** (`try_divide`, so a zero baseline gives null, not an error).
5. **Paid for itself = extra net revenue (after discounts) > 0, judged without the bulk reseller.** One reseller order is about 110 units and can swing a two-hour window on its own (F-04).
6. **Everything is computed from `hourly_category`.** Promotions start on the hour and last whole hours, so hourly totals answer every window exactly, and the 74 comparisons read a small table instead of the history.
7. **Pending lines in each window are reported** (`pending_lines_in_window`), so the memo can mark results that are not final.

## Alternatives considered

### Alternative A: The day before, or the week before only
- **How it would work:** compare each window with the same hours one day or one week earlier.
- **Why it is attractive:** the simplest baseline to explain and to compute.
- **Why rejected:** one week is noisy, and the week before a big sale is often depressed because shoppers wait for it, which would overstate every lift.

### Alternative B: A forecasting model
- **How it would work:** fit a model of each category's hourly traffic and sales, and compare the window with its forecast.
- **Why it is attractive:** it can account for trends and seasons that a few weeks cannot.
- **Why rejected:** it needs more history per category than exists for many windows, and it is harder for Nana to trust than "the same hours on normal weeks", which she can check herself.

### Alternative C: Judge on gross revenue
- **How it would work:** extra sales before discounts, as Adwoa's report does.
- **Why it is attractive:** the biggest, most flattering number, and the one Marketing quotes.
- **Why rejected:** it ignores the discount, which is the cost of the sale, so it cannot answer whether a promotion paid for itself.

### Alternative D: Keep the bulk reseller in the verdict
- **How it would work:** count every order in the window, the reseller's included.
- **Why it is attractive:** no customer is singled out, and the totals match the till.
- **Why rejected:** one reseller order is about 110 units and the reseller is 35% of the money taken in sale windows, so a single bulk buyer could make a sale look good or bad. Both views are kept in `promo_results`; the verdict uses the one without it.

## Consequences
- **What this buys:** a lift for every one of the 74 promotions (all found 4 clean weeks), on measures Nana and Adwoa can check against ordinary weeks themselves; Marketing's claim and Finance's claim are now tested on the same numbers.
- **What this costs:** the answer is revenue after discounts, not profit (there are no costs in the data), and effects outside the window are not counted: shoppers who waited for the sale, or bought less afterwards.
- **What it costs the client if I am wrong:**
  - *If the baseline weeks were not comparable* (for example a payday or holiday falls in the sale week but not in the baseline): the lift of that sale would be overstated, and Nana could fund a promotion that only rode the calendar. Partly guarded: four weeks are averaged and spoiled weeks are dropped, but paydays and holidays are not modelled; the memo calls the result "more money than ordinary weeks", not profit.
  - *If "paid for itself" were read as profit:* the budget decision would rest on revenue alone. This is the most expensive mistake available, which is why the memo leads with the break-even rule and the improvement (job 11) gives the margin each sale needed.
  - *If leaving out the reseller were wrong* (its orders were caused by the sales): every sale's lift would be understated, so the decision errs on the careful side.
- **What would make me revisit this:** Finance supplying margins (the verdict then moves to profit through job 11), promotions that no longer start on the hour (hourly totals would no longer answer the window exactly), or too few clean weeks for a promotion (`baseline_weeks` below 4).

## What this survives
- **The data problems that broke the old report:** the new event words after July 2025, November 2025 counted twice and the app's one-hour stamp are all fixed before the comparison, so 43 promotions no longer show zero views.
- **Every rebuild and a month rebuilt on its own:** the promotion summary (74 promotions, GHS 268,756,585.53 extra after discounts) came out the same after every tuning run, every full rebuild and the 2026-03 reprocess, each of which re-applied Finance's corrections first.
- **The cut-over outage and overlapping promotions:** weeks touched by them are dropped, and every promotion still found 4 clean weeks.

## Limits (stated in the memo)
- Revenue, not profit: there are no costs in the data. `improvement.md` gives the margin a promotion needs to break even.
- Effects outside the window are not counted: shoppers who waited for the sale, or bought less afterwards.
