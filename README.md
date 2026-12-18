# King Studio Analytics Platform: Airflow + dbt + BigQuery

An end-to-end batch data platform for a mobile-game studio, built as a Data Engineering capstone
(Big Project 2). It feeds two teams from one warehouse:

- **Marketing / User Acquisition**: daily ad performance for 10 games on Meta, TikTok and Google Ads.
- **Product Analytics**: player events from the GA4 / Firebase export of Candy Crush Saga.

Airflow ingests the data into BigQuery. dbt models it through medallion layers into two star
schemas, and Power BI reads only the gold layer. The pipeline runs on a GCP VM with CI/CD from
GitHub Actions. It has run daily on schedule since 2026-12-07 (12+ consecutive green runs per DAG).

> The data comes from course-provided sandbox APIs and a sample GA4 export, not from a real studio.

## Architecture

```mermaid
flowchart LR
  subgraph SRC["Sources"]
    META["Meta Marketing API"]
    TT["TikTok Business API"]
    GADS["Google Ads API"]
    GA4["GA4 / Firebase export<br/>(BigQuery Data Transfer → raw_zone)"]
  end

  subgraph VM["GCP VM · Docker Compose · Airflow 3.4 (LocalExecutor)"]
    MD["marketing_daily<br/>01:00 UTC"]
    PD["product_daily<br/>01:00 UTC"]
    SH["dbt_manual_shared<br/>manual"]
    COS["Cosmos DbtTaskGroup<br/>every dbt model and test = one Airflow task"]
  end

  subgraph BQ["BigQuery"]
    BR["bronze_*<br/>raw copy, partitioned by date"]
    STG["stg_*<br/>dbt views: rename, cast, standardise"]
    SIL["silver_*<br/>incremental, insert_overwrite by date"]
    GOLD["gold_marketing · gold_product · gold_shared<br/>star schemas"]
  end

  PBI["Power BI<br/>Marketing model · Product model<br/>(Import)"]

  META & TT & GADS -->|REST, 3-day window| MD
  GA4 -->|copy, 3-day window| PD
  MD & PD -->|overwrite date partitions| BR
  MD & PD & SH --> COS
  BR --> STG --> SIL --> GOLD
  COS -. dbt build + tests .-> BQ
  GOLD --> PBI
```

| Layer | Dataset | Built by | What it holds |
|---|---|---|---|
| Bronze | `bronze_marketing`, `bronze_product` | Airflow tasks | Source records unchanged, plus `_source` and `_loaded_at`. Partitioned by report or event date |
| Staging | `stg_marketing`, `stg_product` | dbt views | One model per source table: renamed columns, typed values, common ad metrics across the three platforms |
| Silver | `silver_marketing`, `silver_product` | dbt incremental | The three ad platforms in one table, deduplicated at the grain. Flat GA4 events and a player-day summary |
| Gold | `gold_marketing`, `gold_product`, `gold_shared` | dbt tables | Star schemas for Power BI. Facts hold additive numbers only; ratios (CPI, CTR, ROAS) are DAX measures |

Outside `prod` every dataset gets a `dev_` prefix (`macros/generate_schema_name.sql`), so the same
code runs locally against dev datasets and on the VM against prod.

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
    DUS["dim_user"] --> FUA
    DUS --> FLV
  end
  subgraph SHR["Conformed dimensions (gold_shared)"]
    DDT["dim_date"]
    DGM["dim_game"]
    DCO["dim_country"]
  end
  DDT & DGM & DCO --> FAD
  DDT & DGM & DCO --> FUA
  DDT & DGM & DCO --> FLV
```

- **Marketing facts**: spend, impressions, clicks, installs, purchases and purchase value as reported by each ad platform.
- **Product facts**: new users, sessions, engagement time, ad impressions and ad revenue, in-app purchases
  and revenue, and levels started, ended, won and lost.
- The two domains have no join key (GA4 users and ad campaigns are not linked), so Power BI uses one
  semantic model per domain. Both share the same `dim_date`, `dim_game` and `dim_country`.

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

**Reliability settings.** `max_active_runs=1`, retries for transient errors only (an API rejecting a
token fails fast), a 45-minute task timeout, a DAG run timeout, `max_active_tasks` to cap parallel
BigQuery jobs, and a client-side throttle with backoff for the ads APIs.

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
