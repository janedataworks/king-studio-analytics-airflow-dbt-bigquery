# Marketing dashboard: Power BI + Power Automate

The BI layer of the [King Studio Analytics Platform](../README.md). It serves the Marketing / User
Acquisition team: ad performance for 10 games on Meta, TikTok and Google Ads.

```
BigQuery gold_marketing ──(Import, daily refresh 08:00 UTC)──> Marketing Model (Power BI Service)
                                                                  ├─> Marketing dashboard (3 pages)
                                                                  └─> Power Automate weekly digest (Mon 09:00 UTC)
```

## Semantic model

One model per domain. The Marketing model imports only the gold star schema, never lower layers.

| Table | Role |
|---|---|
| `fct_ad_performance_daily` | Fact. Grain: day × ad × country. Additive columns only: `spend_usd`, `impressions`, `clicks`, `installs`, `purchases`, `purchase_value_usd` |
| `dim_date` | Shared calendar, marked as the date table |
| `dim_game`, `dim_platform`, `dim_campaign`, `dim_ad`, `dim_country` | Dimensions, one-to-many into the fact, single-direction filters |

**dbt keeps the grain, DAX does the ratios.** CPI, CTR, ROAS and rates are measures, so they stay
correct when sliced by game, platform or month:

```dax
CPI  = DIVIDE ( [Total Spend], [Total Installs] )
ROAS = DIVIDE ( [Purchase Value], [Total Spend] )
```

**Windows are anchored to the latest day with data, not to today.** The KPI cards compare the last
30 days with the 30 days before. Because the window ends at the newest `report_date`, the dashboard
still shows a full period if the pipeline stops:

```dax
Total Spend Last 30D  = CALCULATE ( [Total Spend],
    DATESINPERIOD ( dim_date[date], MAX ( fct_ad_performance_daily[report_date] ), -30, DAY ) )
Total Spend Prior 30D = CALCULATE ( [Total Spend],
    DATESINPERIOD ( dim_date[date], MAX ( fct_ad_performance_daily[report_date] ) - 30, -30, DAY ) )
Total Spend 30D %     = DIVIDE ( [Total Spend Last 30D] - [Total Spend Prior 30D], [Total Spend Prior 30D] )
```

The same pattern covers Installs, CPI, CTR, ROAS, Purchase Value, Install Rate and Purchase Rate.

## Report pages

| Page | Focus |
|---|---|
| **Overview** | 30-day KPI cards with change vs the prior 30 days, a 7-day installs trend, and a line chart the viewer can switch between the last 7 and last 30 days |
| **Channel & Market** | Spend and return by ad platform and by country, last 30 days |
| **Budget Optimization** | Which games and campaigns to scale or cut: top ROAS vs top spend, last 30 days |
| Campaign tooltip | Campaign detail shown on hover |

## Automated weekly digest (Power Automate)

Every Monday at 09:00 UTC, one hour after the model refresh, a scheduled cloud flow emails the
week's ad performance to the Marketing team. It queries the **Power BI semantic model**, not
BigQuery, so it adds no warehouse cost and the numbers in the email match the dashboard.

| Step | Action | What it does |
|---|---|---|
| 1 | Recurrence | Weekly, Monday 09:00 UTC |
| 2 | Run a query against a dataset: `QTotals` | Spend, installs, CPI, ROAS for the last 7 days and % change vs the 7 days before |
| 3 | Run a query against a dataset: `QGamePlatform` | The same KPIs per game × platform, highest spend first |
| 4 | Run a query against a dataset: `QBottom` | The 5 campaigns with the lowest ROAS (spend ≥ $100, to skip noise) |
| 5 | Create HTML table ×2 | Turns the query rows into email tables |
| 6 | Send an email (V2) | HTML email with the KPIs, both tables and a link to the dashboard |

"The week" is the 7 days ending on the latest `report_date`, using the same anchoring as the dashboard.
The queries are DAX, for example the per-game table:

```dax
DEFINE
    VAR _end = CALCULATE ( MAX ( fct_ad_performance_daily[report_date] ), REMOVEFILTERS () )
    VAR _cur = DATESINPERIOD ( dim_date[date], _end, -7, DAY )
    VAR _t =
        SUMMARIZECOLUMNS (
            dim_game[game_name], dim_platform[platform_name], _cur,
            "s", [Total Spend], "i", [Total Installs], "c", [CPI], "r", [ROAS]
        )
EVALUATE
SELECTCOLUMNS ( _t,
    "Game", dim_game[game_name], "Platform", dim_platform[platform_name],
    "Spend", FORMAT ( [s], "$#,0" ), "Installs", FORMAT ( [i], "#,0" ),
    "CPI", FORMAT ( [c], "$0.00" ), "ROAS", FORMAT ( [r], "0.00" ) & "x", "_sort", [s] )
ORDER BY [_sort] DESC
```

### Evidence

A successful run of the flow, with every step green:

<img src="screenshots/weekly-digest-flow.png" alt="Power Automate run: Recurrence, three Power BI dataset queries, two HTML tables and Send an email, all succeeded" width="320">

The email it sent for the week 26/12/2026 – 01/01/2027:

![Weekly digest email: spend $311,489, installs 83,416, CPI $3.73, ROAS 0.26x with change vs the prior week, and a table by game and platform](screenshots/weekly-digest-email.png)

## Daily timeline

| UTC | Step |
|---|---|
| 01:00 | Airflow `marketing_daily`: ads APIs → bronze → dbt build and tests → gold |
| 08:00 | Power BI scheduled refresh of the Marketing model |
| 09:00 (Mondays) | Power Automate weekly digest |

## Notes

- The data comes from sandbox ad APIs, so the figures show how the pipeline works, not real
  business results.
- The `.pbip` project is not in this repo because its connection strings hold environment details.
  This page documents the model and measures instead.
