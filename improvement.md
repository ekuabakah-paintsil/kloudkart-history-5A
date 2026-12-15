# Improvement beyond the brief: break-even margin for every promotion

**Author:** Ekua Micah Abakah-Paintsil
**Built:** `work/jobs/11_breakeven_margin.py` → `reports/promotions/promo_breakeven.csv`

## The problem it solves
Nana's real question is Marketing ("sales pay for themselves") against Finance ("discounts cost more than they bring in"). The pipeline can prove what each sale did to **sales after discount**, but profit depends on a number nobody gave us: how much Kloud Kart keeps from each cedi of sales (its margin) in each category. Without it, the two departments can argue for ever, each from its own guess.

## What I built
For each promotion, compared with the same hours on the nearest four clean weeks and without the bulk reseller:

  **break-even margin = extra discount given ÷ extra sales (before discount) the sale brought**

If the category's real margin is **above** that figure, the sale made a profit; if below, it did not. Finance can enter its real margins once:

```
docker compose exec spark python /home/jovyan/work/jobs/11_breakeven_margin.py --margins "Phones and Accessories=0.12,Appliances=0.18,Fashion=0.35,Groceries=0.08"
```

That adds `made_profit` and `extra_profit_ghs` to every promotion, with no new pipeline.

Result on the full history, for the 72 flash sales (codes starting FS; printed by job 11):

| Discount | Flash sales | Median break-even margin | Range (min–max) |
|---|---|---|---|
| 10% | 11 | 8.9% | 8.6–10.1% |
| 15% | 13 | 13.3% | 12.8–14.9% |
| 20% | 13 | 18.2% | 17.1–20.3% |
| 25% | 13 | 22.4% | 21.9–23.2% |
| 30% | 9 | 26.6% | 25.7–27.7% |
| 40% | 13 | 35.7% | 34.3–39.7% |

Why the figure sits just below the discount: nearly all the extra sales are themselves sold at the discount, so the cost of the sale is close to discount × extra sales. The table confirms it: in every band the median break-even is 0.89–0.91 × the discount (8.9% at 10%, 35.7% at 40%), and the spread inside each band is narrow (at most 5.4 points, in the 40% band). In two bands the highest value is slightly above the discount itself (10.1% in the 10% band, 20.3% in the 20% band), so at least one sale in each needs a margin larger than its own discount to break even. Source: `reports/promotions/promo_breakeven.csv`.

## What it is worth to Nana
It turns a disagreement between two departments into **one number per category** that Finance already knows. Once that number is in, she gets a yes/no per sale and can set next quarter's budget on profit, not on revenue. In her terms: "Finance tells me what we keep per category; the table tells me which sales to repeat."

## What it cost
About 40 lines of code. It reads the existing `promo_results` (no new heavy processing) and runs in under a second. Its one limitation: it assumes the margin is the same at full price and on sale, which is the usual simplification. Finance can supply per-product margins later if they want finer detail.
