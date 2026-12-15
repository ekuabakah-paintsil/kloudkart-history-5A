# ADR-005: How a promotion is judged: against ordinary weeks, not on its own

**Status:** Accepted · **Author:** Ekua Micah Abakah-Paintsil

## Context
Adwoa's report gives each promotion's total. A two-hour evening window always sells something, so the total cannot say whether the sale *added* anything. Nana's question is whether each promotion paid for itself.

## Decision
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

## Cost if wrong
- **If the baseline weeks were not comparable** (for example a payday or holiday falls in the sale week but not in the baseline): the lift of that sale would be overstated, and Nana could fund a promotion that only rode the calendar. Partly guarded: four weeks are averaged and spoiled weeks are dropped, but paydays and holidays are not modelled; the memo calls the result "more money than ordinary weeks", not profit.
- **If "paid for itself" were read as profit:** the budget decision would rest on revenue alone. This is the most expensive mistake available, which is why the memo leads with the break-even rule and the improvement (job 11) gives the margin each sale needed.
- **If leaving out the reseller were wrong** (its orders were caused by the sales): every sale's lift would be understated, so the decision errs on the careful side. Both views are in `promo_results`.

## Alternatives rejected
- **The day before / the week before only.** One week is noisy, and the week before a big sale is often depressed (shoppers wait).
- **A forecasting model.** It needs more history per category than exists for many windows, and it is harder for Nana to trust than "the same hours on normal weeks".
- **Judging on gross revenue.** It ignores the discount, which is the cost of the sale.

## Limits (stated in the memo)
- Revenue, not profit: there are no costs in the data. `improvement.md` gives the margin a promotion needs to break even.
- Effects outside the window are not counted: shoppers who waited for the sale, or bought less afterwards.
