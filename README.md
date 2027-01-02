# King Studio Analytics Platform: Airflow + dbt + BigQuery + Power BI

An end-to-end batch data platform for a mobile-game studio, built with an Analytics Engineering
workflow. It feeds two teams from one warehouse:

- **Marketing / User Acquisition**: daily ad performance for 10 games on Meta, TikTok and Google Ads.
- **Product Analytics**: player events from the GA4 / Firebase export of Candy Crush Saga.

Airflow ingests the data into BigQuery. dbt models it through medallion layers into two star
schemas, and Power BI reads only the gold layer. The pipeline runs on a GCP VM with CI/CD from
GitHub Actions. It ran daily on schedule from 2026-12-06, with 28 successful scheduled runs per DAG and no
failures as of 2027-01-02.

> Here for the analysis? The Marketing dashboard, with the business questions, key insights and
> recommendations, has its own page: **[dashboard/](dashboard/)**.

## Architecture

![Architecture: ads APIs and GA4 → Airflow on a GCP VM → BigQuery bronze, staging, silver, gold → Power BI, with GitHub Actions CI/CD](assets/architecture.svg)

| Layer | Dataset | Built by | What it holds |
|---|---|---|---|
| Bronze | `bronze_marketing`, `bronze_product` | Airflow tasks | Source records unchanged, plus `_source` and `_loaded_at`. Partitioned by report or event date |
| Staging | `stg_marketing`, `stg_product` | dbt views | One model per source table: renamed columns, typed values, common ad metrics across the three platforms |
| Silver | `silver_marketing`, `silver_product` | dbt incremental | The three ad platforms in one table, deduplicated at the grain. Flat GA4 events and a player-day summary |
| Gold | `gold_marketing`, `gold_product`, `gold_shared` | dbt tables | Star schemas for Power BI. Facts hold additive numbers only; ratios (CPI, CTR, ROAS) are DAX measures |

Outside `prod` every dataset gets a `dev_` prefix (`macros/generate_schema_name.sql`), so the same
code runs locally against dev datasets and on the VM against prod.

![BigQuery explorer with the bronze, staging, silver and gold datasets, and the schema of the partitioned gold_marketing.fct_ad_performance_daily table](assets/bigquery-gold-schema.png)

## Gold star schemas

```mermaid
flowchart TB
  subgraph MKT["Marketing model"]
    FAD["fct_ad_performance_daily<br/>day × ad × country"]
    DPL["dim_platform"] --> FAD
    DCA["dim_campaign"] --> FAD
    DAD["dim_ad"] --> FAD
  end
  subgraph PRD["Product model"]
    FUA["fct_user_activity_daily<br/>day × player"]
    FLV["fct_level_daily<br/>day × player × level × difficulty"]
    FSE["fct_session_daily<br/>day × player × session"]
    DUS["dim_user"] --> FUA
    DUS --> FLV
    DUS --> FSE
  end
  subgraph SHR["Conformed dimensions (gold_shared)"]
    DDT["dim_date"]
    DGM["dim_game"]
    DCO["dim_country"]
  end
  DDT & DGM & DCO --> FAD
  DDT & DGM & DCO --> FUA
  DDT & DGM & DCO --> FLV
  DDT & DGM --> FSE
```

- **Marketing facts**: spend, impressions, clicks, installs, purchases and purchase value as reported by each ad platform.
- **Product facts**: new users, sessions, engagement time, ad impressions and ad revenue, in-app purchases
  and revenue, levels started, ended, won and lost, and play time and levels played per session.
- The two domains have no join key (GA4 users and ad campaigns are not linked), so Power BI uses one
  semantic model per domain. Both share `dim_date`. `dim_game` and `dim_country` are conformed
  dimensions too, so they can link the two domains later if needed.

## Power BI semantic model

One model per domain, in Import mode, reading only the gold star schema. The Marketing model holds
`fct_ad_performance_daily` (grain: day × ad × country, additive columns only) and its dimensions,
with one-to-many, single-direction relationships and `dim_date` marked as the date table.

**dbt keeps the grain, DAX does the ratios.** CPI, CTR, ROAS and conversion rates are measures, so they
stay correct when sliced by game, platform, country or month:

```dax
CPI  = DIVIDE ( [Total Spend], [Total Installs] )
ROAS = DIVIDE ( [Purchase Value], [Total Spend] )
```

**Time windows end on the latest day with data, not on today.** The KPI cards compare the last 30 days
with the 30 days before, anchored to the newest `report_date`, so the report still shows full periods
if a load is late or the pipeline stops:

```dax
Total Spend Last 30D  = CALCULATE ( [Total Spend],
    DATESINPERIOD ( dim_date[date], MAX ( fct_ad_performance_daily[report_date] ), -30, DAY ) )
Total Spend Prior 30D = CALCULATE ( [Total Spend],
    DATESINPERIOD ( dim_date[date], MAX ( fct_ad_performance_daily[report_date] ) - 30, -30, DAY ) )
```

Chart headlines and the monthly spend vs ROAS chart are built by DAX measures from the data, so their
text and highlights update on every refresh.

## Automation: weekly digest

A Power Automate scheduled flow emails the week's ad performance to the Marketing team every Monday at
09:00 UTC. It runs three DAX queries against the **Power BI semantic model**, not BigQuery, so it adds
no warehouse cost and the numbers match the dashboard:

| Step | Action |
|---|---|
| Recurrence | Weekly, Monday 09:00 UTC, one hour after the model refresh |
| `QTotals` | Spend, installs, CPI, ROAS for the last 7 days, with % change vs the 7 days before |
| `QGamePlatform` | The same KPIs per game × platform, highest spend first |
| `QBottom` | The 5 campaigns with the lowest ROAS (spend ≥ $100) |
| Create HTML table ×2, Send an email (V2) | HTML email with the KPIs, both tables and a link to the report |

| Flow run | Email sent |
|---|---|
| <img src="assets/weekly-digest-flow.png" alt="Power Automate run with every step succeeded: Recurrence, three Power BI dataset queries, two HTML tables, Send an email" width="260"> | <img src="assets/weekly-digest-email.png" alt="Weekly digest email for 26/12/2026 – 01/01/2027: spend $311,489, installs 83,416, CPI $3.73, ROAS 0.26x with change vs the prior week, and a table by game and platform" width="560"> |

**Daily timeline (UTC):** 01:00 Airflow loads and models the data → 08:00 Power BI refreshes the
models → Mondays 09:00 the digest is sent.

## Orchestration

Each daily DAG runs end to end: resolve the date window → ingest → dbt.

| DAG | Schedule | Steps | dbt selector |
|---|---|---|---|
| `marketing_daily` | `0 1 * * *` | `resolve_window` → `ingest_meta` / `ingest_tiktok` / `ingest_google` in parallel → dbt | `marketing` |
| `product_daily` | `0 1 * * *` | `resolve_window` → `wait_for_source` → `load_bronze` → dbt | `product` |
| `dbt_manual_shared` | manual | seeds + `dim_date`, `dim_game`, `dim_country` | `shared` |

**Date window and idempotency.** Each run reloads the last 3 report dates, because ad platforms keep
attributing installs and purchases for about 3 days and GA4 delivers late events for about 72 hours.
Ingest overwrites each date's bronze partition, and silver uses `insert_overwrite` on the same dates.
A rerun or backfill therefore replaces data and never duplicates it. Backfills are manual runs with
`start` / `end` params (`dags/include/window.py`).

**dbt on Airflow with Cosmos.** `DbtTaskGroup` renders each model, seed and test as its own task, loaded
with `dbt ls` and a named selector from `selectors.yml`. The same selectors work locally, in CI and in
Airflow. Tests run after each model, so bad data stops before it reaches gold. The run window is passed
to dbt as `start_date` / `end_date` vars.

![Airflow graph of marketing_daily: resolve_window, three ingest tasks, then the Cosmos dbt task group with a run and a test task per model, source checks and reconciliation tests](assets/airflow-cosmos-graph.png)

**Reliability settings.** `max_active_runs=1`, retries for transient errors only (an API rejecting a
token fails fast), a 45-minute task timeout, a DAG run timeout, `max_active_tasks` to cap parallel
BigQuery jobs, and a client-side throttle with backoff for the ads APIs.

**Run history.** Both DAGs ran every day at 01:00 UTC from 6 December 2026, with no failed runs; each
`marketing_daily` run takes about 13–15 minutes.

| December 2026: one successful run a day | `marketing_daily`: latest runs, 0 failed tasks |
|---|---|
| <img src="assets/airflow-calendar.png" alt="Airflow calendar for December 2026: one successful run each day from 6 December" width="420"> | <img src="assets/airflow-dag-overview.png" alt="Airflow marketing_daily overview: every task green in the grid, 0 failed tasks and runs, run durations around 14 minutes" width="420"> |

## Data quality

| Level | Tests |
|---|---|
| Sources | Freshness on bronze tables |
| Staging | `not_null`, `unique`, `accepted_values`, `relationships` to seeds |
| Silver | Uniqueness at the grain (`dbt_utils.unique_combination_of_columns`), custom generic `non_negative` |
| Gold | `relationships` from every fact key to its dimension |
| Reconciliation | Singular tests: staging vs bronze row counts and totals, silver vs gold spend / installs / revenue, product and level gold vs silver |
| Soft rules | `warn_campaign_prefix_matches_game`: a campaign booked on another game's ad account warns but does not stop the run |

Product staging tests are limited to the run window with an override of `get_where_subquery`
(`where: "run_window:<column>"`), so a daily run does not scan the whole event history.

## CI/CD

```mermaid
flowchart LR
  BR["feature branch"] --> PR["pull request"]
  PR --> CI["CI<br/>ruff + pytest<br/>DAG import in the Airflow image<br/>dbt parse + compile, selector checks"]
  CI -->|all checks green| MAIN["merge to main<br/>(branch protected)"]
  MAIN --> CI2["CI on main"]
  CI2 -->|success| CD["Deploy workflow<br/>SSH to the VM, pinned host key"]
  CD --> VMD["scripts/deploy.sh<br/>git reset to the commit · compose build<br/>airflow-init · up -d · import-error check"]
```

- **CI** (`.github/workflows/ci.yml`) runs three required checks:
  - **lint + unit tests**: ruff, plus pytest for the window logic.
  - **DAG import (Airflow image)**: builds the real image and loads every DAG with Cosmos.
  - **dbt parse + compile**: compiles against BigQuery with a read-only CI service account, and checks that each selector picks the right nodes.
- **CD** (`.github/workflows/deploy.yml`) starts only after CI succeeds on `main`, and deploys the exact commit that passed.

## Tech stack

| Area | Tools |
|---|---|
| Orchestration | Apache Airflow 3.4 (Docker Compose, LocalExecutor), Astronomer Cosmos 1.16 |
| Transformation | dbt-core 1.11, dbt-bigquery 1.11 (own virtualenv inside the Airflow image) |
| Warehouse | Google BigQuery |
| Infrastructure | GCP Compute Engine VM (e2-standard-2, Ubuntu 24.04), Docker |
| CI/CD | GitHub Actions |
| BI | Power BI Pro (Import mode, BigQuery connector) |
| Python tooling | ruff, pytest |

## Repository layout

```
.
├── airflow/                 Dockerfile (Airflow + Cosmos, dbt in its own venv), requirements.txt
├── dags/
│   ├── marketing_daily.py   ads APIs → bronze → dbt (selector marketing)
│   ├── product_daily.py     GA4 raw_zone → bronze → dbt (selector product)
│   ├── dbt_manual_shared.py seeds + shared dimensions (manual)
│   └── include/
│       ├── ads_api/         Meta, TikTok, Google Ads clients (throttle, retry, backoff)
│       ├── firebase/        GA4 daily table → bronze copy
│       ├── bigquery/        partition-overwrite loaders
│       ├── window.py        run window and backfill params
│       └── dbt_config.py    Cosmos project, profile and execution config
├── dbt/king_studio/
│   ├── models/{staging,silver,gold}/{marketing,product,shared}/
│   ├── seeds/               games, ad accounts, countries, GA4 event dictionary
│   ├── tests/               singular reconciliation tests + generic non_negative
│   ├── macros/              schema naming, run window, GA4 / Meta helpers
│   └── selectors.yml        marketing, product, shared
├── tests/                   pytest: window logic, DAG integrity
├── scripts/                 vm_setup.sh, deploy.sh, API connection check
├── dashboard/               Marketing dashboard: business questions, insights, recommendations
├── .github/workflows/       ci.yml, deploy.yml
└── docker-compose.yml
```

## Run it locally

Requires Docker, a GCP project with BigQuery, and a service account key with BigQuery access.

```bash
cp .env.example .env            # fill in the values; never commit .env
cp <your-key>.json secrets/gcp-sa.json
docker compose up airflow-init  # migrate the metadata DB, create the admin user, run dbt deps
docker compose up -d            # Airflow UI at http://localhost:8080
```

With `DBT_TARGET=dev`, dbt writes to the `dev_` datasets. The order for a new environment:

1. Trigger `dbt_manual_shared`.
2. Trigger `marketing_daily` and `product_daily` with `start` / `end` params to backfill.
3. Unpause the two daily DAGs.

Run the checks that CI runs:

```bash
pip install ruff pytest && ruff check . && pytest   # DAG integrity tests skip without Airflow; CI runs them in the image
docker compose exec airflow-scheduler /opt/airflow/dbt_venv/bin/dbt ls --selector marketing \
  --project-dir /opt/airflow/dbt/king_studio --profiles-dir /opt/airflow/dbt/king_studio
```
