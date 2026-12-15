# Memo to Nana

**From:** Ekua Micah Abakah-Paintsil · **Date:** 14 December 2026
**Subject:** What two years of promotions did, and whether you need to rent more computers

## What the promotions did
- **All 74 promotions brought in more money after discounts than the same hours on ordinary weeks.** Together they added **GHS 268.8 million** in sales after discounts and gave away **GHS 104.6 million** in discounts. I left out one reseller account, which alone is 35% of the money taken in sale windows, so a single bulk buyer cannot make a sale look good or bad.
- **That is sales, not profit, so Marketing and Finance are both partly right.** A sale only breaks even if Kloud Kart keeps at least about **nine-tenths of the discount** as its share of the price: about 18% of the price for a 20% sale, about 36% for a 40% sale. This held at every discount level. Deep discounts on low-margin goods are where Finance's worry is most likely right.
- **Your old report gave different answers for three reasons, now fixed.** It stopped counting visits after the July 2025 website change (43 promotions showed none). It counted November 2025 twice (Black Friday showed GHS 38.3 million, not 19.4 million). And it put about 1 in 8 sale orders in the wrong hour, because app orders were stamped an hour late from March 2025 to April 2026.

## What Finance's corrections changed
1,884 corrections were applied, all to one flash sale whose app orders had been recorded with no discount. Its takings after discount fell from **GHS 2.15 million to GHS 1.84 million (−14%)**. Two repeats were applied once. Five could not be applied, because those orders are not in the history. Both versions are kept, so an auditor can see the before and after at any time.

## Do you need a cluster? No.
Adwoa's report failed because it tried to hold two years in memory at once. On a 2 GB laptop it was stopped after 35 seconds and never handled more than 2% of the history. A version that works through the data in pieces finished on the same laptop in about 5 minutes with the same answers, but used 84% of its memory, and at triple today's volume it runs out. The system I built runs on **one ordinary machine**: it rebuilds the full history in **about 15 minutes** (target 20), re-runs a single month in **about 2 minutes** on a quiet machine (target 3; up to nearly 4 when the machine is busy), and handles triple the volume in about 45 minutes with figures that check out to the cent.

## What I recommend
1. **Ask Finance for the share of the price Kloud Kart keeps, one number per category.** With it, the table shows in one run which sales made a profit. Until then, treat any sale deeper than that category's margin as a likely loss, however busy it looked.
2. **Judge future sales without the reseller account.**
3. **Don't rent a cluster.** Review this when order volume nears three times today's, and add processors to the same machine first: the time falls roughly in step.

## What I could not stand behind
- **Profit:** there is no cost data, so everything above is sales after discount.
- **Shoppers who waited for a sale or bought less afterwards:** this was not measured.
- **The 5 refund corrections:** those orders are not in the history. Finance should say where they came from.
- **46,660 order lines still pending** in sale windows at month end: some were probably cancelled later, so a few sales may be slightly overstated.
- **The one-hour app delay** is clear in the data, but the payment provider has not confirmed it.
