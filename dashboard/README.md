# Marketing Campaign Performance: dashboard and insights

**Audience:** the User Acquisition (UA) team, which buys ads for 10 mobile games on Meta, TikTok
and Google Ads.
**Goal:** show where the ad budget goes, what it returns, and where to move it.
**Tool:** Power BI, 3 report pages, refreshed daily from the
[data platform](../README.md).

> **Snapshot:** data through **16 Dec 2026**. "Last 30 days" means 17 Nov – 16 Dec 2026.
> The data comes from sandbox ad APIs, so the figures show the analysis method, not real business
> results.

## Business questions

| # | Question | Answered on |
|---|---|---|
| 1 | Is the extra budget still paying back? | Overview |
| 2 | Where in the funnel are users lost, and which channel does each step best? | Channel & Market |
| 3 | Which platforms (iOS / Android) and markets return less than average? | Channel & Market |
| 4 | Which campaigns to scale, keep, fix or pause, and what is a budget move worth? | Budget Optimization |

## Key insights

1. **Returns fall as spend grows.** Monthly spend rose 2.3× from July ($0.67M) to October
   ($1.55M), while ROAS fell from 36.8% to 32.3%, then 28.6% in November and 27.0% in December so
   far. The extra budget is buying lower-quality traffic.
2. **Efficiency got worse in the last 30 days.** Spend fell 6.2%, but purchase value fell 15.0%
   and installs fell 16.2%. As a result CPI rose 11.9% and ROAS fell 9.3%.
3. **Similar spend, a 5× gap in return.** The 5 best campaigns returned 48% on $174.6K; the
   5 worst returned 10% on $141.8K.
4. **iOS beats Android on every channel.** The gap is widest on Meta (35.5% vs 24.7% ROAS) and on
   TikTok (25.5% vs 16.0%). TikTok Android is the weakest platform–channel pair.
5. **Half of the spend sits in markets with below-average ROAS.** Brazil, Germany and Mexico
   earned $17K less than they would at the average 27.5% ROAS. Japan (+$6.0K) and the UK
   (+$5.6K) earned the most above it. The US takes 24% of spend at 26.8% ROAS, just under average.
6. **40% of the budget is in campaigns that need fixing.** "Fix" campaigns hold $308.7K at 19%
   ROAS, and their ROAS has fallen from 25% in July to 18% in December. Moving $55.3K of it to
   "Scale" campaigns (42% ROAS) would add an estimated **$12.7K** of ad revenue.

## Page 1: Overview

*Question: is the extra budget still paying back?*

![Overview page: KPI cards, monthly spend vs ROAS, installs in the last 7 days, top and bottom campaigns, revenue gap by country](screenshots/overview.png)

**How to read it**
- **KPI cards** show totals for the whole period. The line under each value compares the last 30
  days with the 30 days before; red means worse for the business, so a rising CPI is red.
- **Spend vs ROAS by month**: bars are spend, the line is ROAS. The chart highlights the month with
  the highest spend and the month after it. A month that is still in progress has a dashed outline
  and hatched fill, so it is not mistaken for a drop.
- **Campaign ROAS** compares the 5 best and 5 worst campaigns with at least $6.1K spend, so small
  test campaigns do not dominate the list.
- **Revenue gap by country**: how much more or less each market earned than it would at the average
  ROAS. This turns a percentage into dollars, which is easier to act on.

**Analysis**
- The monthly chart answers question 1: spend and ROAS move in opposite directions from October.
  The headline says so directly, so the reader does not have to work it out.
- Installs in the last 7 days peaked on Sunday 13 Dec (14,011), then settled at about 11K a day.
- The bottom 5 campaigns spend almost as much as the top 5. That makes them the first place to look
  for savings.

## Page 2: Channel & Market

*Questions: where are users lost, and which platforms and markets under-perform?*

![Channel and Market page: funnel from impressions to purchases, CTR, CPA, install and purchase rates, ROAS by iOS and Android per channel, channel table, ROAS map by country](screenshots/channel-market.png)

**How to read it**
- **Funnel** (all time, last 60 or last 30 days): impressions → clicks → installs → purchases.
  Band height is on a log scale so every step stays visible; each pill is the conversion rate to
  the next step.
- **ROAS by platform**: each channel has an iOS dot and an Android dot. The dashed line is the
  average, and the length of the bar is the gap between the two platforms.
- **Map**: bubble size is spend, colour is ROAS compared with the average (red below, blue above).

**Analysis**
- **Biggest drop: impressions → clicks.** Only 0.81% of impressions become clicks (1,345.9M →
  10.9M). After the click, conversion is much better: 19.6% install and 4.06% of installers buy.
  Ad creative and targeting matter more than the store page.
- **Each channel wins a different step.** Google Ads has the best CTR (1.01%) but the lowest
  install rate (16.3%). Meta has the best install rate (25.3%) and the most installs (814.6K).
  TikTok has the most impressions but the lowest CTR (0.62%).
- **Cost per purchase rose.** CPA is $76.30, up 10.3% on the previous 30 days, while CTR fell 9.6%.
- **Android under-performs on every channel**, most of all on TikTok. Bids and budgets should be set
  by platform, not only by channel.
- **Big markets are not the best markets.** The US, Brazil, Germany and Mexico take large budgets at
  below-average ROAS; Japan, the UK and South Korea return more per dollar.

## Page 3: Budget Optimization

*Question: which campaigns to scale, keep, fix or pause, and what is a move worth?*

![Budget Optimization page: spend and ROAS by quadrant, campaign budget matrix, lowest-ROAS campaigns with next move, ROAS trend by quadrant, quadrant share of spend by channel](screenshots/budget-optimization.png)

**How to read it**
- **Campaign budget matrix**: each bubble is a campaign (x = spend, y = ROAS, size = installs).
  The dashed lines are the average ROAS (30%) and the median spend ($25.5K). They split campaigns
  into four groups:

  | Group | Spend | ROAS | Action |
  |---|---|---|---|
  | **Scale** | low | high | Works well but is under-funded: add budget |
  | **Protect** | high | high | Main revenue source: keep it stable |
  | **Fix** | high | low | Large budget, weak return: change creative or targeting |
  | **Pause** | low | low | Small and weak: stop or rebuild |

- **Budget move** estimates the extra revenue if Fix spend earned the Scale ROAS instead.
- The table lists each campaign with a suggested next move. Filters narrow it by group, region and
  channel.

**Analysis**
- **The budget is in the wrong place.** Fix holds 40% of spend ($308.7K at 19% ROAS), more than
  Protect (34%, 44% ROAS). Scale has only 13% of spend despite 42% ROAS.
- **Fix is getting worse, not better.** Fix campaigns fell from 25% ROAS in July to 18% in
  December, so waiting does not help.
- **Quick win: two BW3 campaigns** (TikTok Android T1 and Meta Android LATAM) spent about $36K at
  about 3% ROAS. Pausing them saves budget with almost no revenue lost.
- **TikTok needs the most work:** 53% of its spend is in Fix campaigns, against 15% on Google Ads,
  where 56% of spend is in Protect.

## Recommendations

1. **Pause the two BW3 Android campaigns** now (about $36K spent in the last 30 days at about 3% ROAS).
2. **Move budget from Fix to Scale in steps**, starting with $55.3K (estimated +$12.7K revenue).
   Check ROAS after each step: insight 1 shows returns fall as spend grows, so Scale campaigns may
   not hold 42% at a higher budget.
3. **Split bids by platform.** Lower Android bids on TikTok and Meta, or move that budget to iOS.
4. **Re-weight markets.** Review bids in Brazil, Germany and Mexico; test more budget in Japan, the
   UK and South Korea.
5. **Fix the top of the funnel.** Test new creative on TikTok (lowest CTR) and review the Google Ads
   store listing and targeting (high CTR, lowest install rate).

## Metric definitions

| Metric | Meaning |
|---|---|
| Spend | Money paid to the ad platforms |
| Installs | App installs the platform attributes to an ad |
| Purchase value | In-app purchase revenue the platform attributes to an ad |
| CPI | Cost per install = spend ÷ installs |
| CPA | Cost per purchase = spend ÷ purchases |
| CTR | Click-through rate = clicks ÷ impressions |
| Install rate | Installs ÷ clicks |
| Purchase rate | Purchases ÷ installs |
| ROAS | Return on ad spend = purchase value ÷ spend. 32.7% means $0.33 back for every $1 spent |

## Limits of the data

- **Short attribution window.** ROAS counts only purchases the platform attributes within its window,
  not lifetime value. A ROAS under 100% is normal for mobile games, where payback takes months.
  Compare campaigns with each other, not with 100%.
- **Self-attribution.** Each platform reports its own conversions, so a user touched by two channels
  may be counted twice. Totals across channels can be overstated.
- **Recent days still change.** Platforms update conversions for a few days after the click; the
  pipeline re-loads the last 3 days on every run to pick this up.
- **Value campaigns only** on the Budget Optimization page: campaigns optimised for installs are
  excluded, so their ROAS is not judged against a goal they do not have.

---

How the data gets here (pipeline, star schema, DAX model, automated weekly email):
see the [main README](../README.md).
