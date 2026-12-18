# Memo to Nana

**From:** Ekua Micah Abakah-Paintsil
**Date:** 17 December 2026
**Subject:** What two years of promotions did, and whether you need a cluster

## What I found
- **All 74 promotions brought in more money after discounts than the same hours on ordinary weeks:** GHS 268.8 million extra after discounts, for GHS 104.6 million given away. I left out one reseller account (35% of sale-window takings), so a single bulk buyer cannot sway the result.
- **That is sales, not profit, so Marketing and Finance are both partly right.** A sale only breaks even if Kloud Kart keeps at least about **nine-tenths of the discount** as its share of the price: about 18% for a 20% sale, 36% for a 40% sale. Deep discounts on low-margin goods are where Finance is most likely right.
- **Your old report was wrong for three reasons, now fixed.** It missed visits after the July 2025 website change (43 promotions showed none), counted November 2025 twice (Black Friday GHS 38.3 million instead of 19.4 million), and put about 1 in 8 sale orders in the wrong hour (app orders stamped an hour late, March 2025 to April 2026).
- **Finance's corrections** all concern one flash sale whose app orders were recorded with no discount: 1,884 were applied, and its takings after discount fell from **GHS 2.15 million to 1.84 million (−14%)**. Two repeats were applied once; five could not be applied, because those orders are not in the history.
- **You do not need a cluster.** Adwoa's report held two years in memory at once and stopped after 35 seconds; it never managed more than 2% of the history. A careful laptop version gave the same answers in 5 minutes but used 84% of the memory and fails at triple today's volume. What I built runs on **one ordinary machine** and handles triple the volume in about 45 minutes.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| A cleaned history of every shopper action and order line, that Adwoa can query | Done | Every one of 107.9 million actions and 5.3 million lines accounted for; rule-breaking rows kept aside with the reason |
| Every promotion compared with the same hours on ordinary weeks | Done | All 74, with visits, cart adds, purchases, orders and takings after discount |
| Finance's corrections, with before and after for an auditor | Done | Both versions kept and shown in seconds |
| Full rebuild in under 20 minutes | Met | About 15–16 minutes |
| One month redone in under 3 minutes, other months untouched | Met in 6 of 8 runs | About 2 minutes, nearly 4 on a busy machine; other months proved unchanged |
| A straight answer on the cluster | Done | No (above) |

## What I recommend
1. **Ask Finance for the share of the price Kloud Kart keeps, one number per category.** With it, one run shows which sales made a profit; until then, treat a sale deeper than its category's margin as a likely loss.
2. **Judge future sales without the reseller account.**
3. **Don't rent a cluster.** Review it when orders near three times today's, and add processors to the same machine first.

## What I could not stand behind
- **Profit:** there is no cost data, so everything above is sales after discount.
- **Shoppers who waited for a sale, or bought less afterwards:** not measured.
- **The 5 corrections that could not be applied:** Finance should say where those orders came from.
- **46,660 order lines still pending** in sale windows: some were probably cancelled later, so a few sales may be slightly overstated.
- **The one-hour app delay** is clear in the data, but the payment provider has not confirmed it.
