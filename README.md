# Macro-Financial Data Platform

![CI](https://github.com/baiheng2012/macro-platform/actions/workflows/ci.yml/badge.svg)


An end-to-end data product built on public Bank of Canada and Statistics Canada data:
automated ingestion, two-stage data quality gates, layered modelling, orchestration,
a read-only API and an interactive dashboard. Everything starts with one command.

![Lineage](docs/images/lineage.png)

## What it does

- Ingests daily policy rate, CORRA, USD/CAD and Government of Canada bond yields from the
  **Bank of Canada Valet API**, and monthly CPI from the **Statistics Canada WDS API**.
- Validates data **before** loading (pandera) and quarantines bad rows with a reason,
  then tests it **after** modelling (dbt tests).
- Models the data in layers (raw, staging, marts) with dbt: daily rate table, 2s10s yield-curve
  spread with inversion flag, monthly CPI inflation and real policy rate.
- Orchestrates everything with Dagster: weekday schedule, lineage, freshness checks.
- Serves the marts through a FastAPI service and a Streamlit dashboard.

## Architecture

```mermaid
flowchart LR
    V[Bank of Canada<br/>Valet API] --> I
    S[Statistics Canada<br/>WDS API] --> I
    I[Python ingestion<br/>retry, incremental] --> P{pandera<br/>validation}
    P -- valid --> R[(raw layer<br/>Postgres)]
    P -- invalid --> Q[(quarantine table)]
    R --> D[dbt<br/>staging, marts, tests]
    D --> M[(marts layer)]
    M --> A[FastAPI]
    A --> UI[Streamlit dashboard]
    G[Dagster<br/>schedule, lineage, checks] -. orchestrates .-> I
    G -. orchestrates .-> D
```

## Quick start

Requires Docker only.

```bash
git clone git@github.com:baiheng2012/macro-platform.git
cd macro-platform
docker compose up -d --build
```

Then open Dagster at http://localhost:3000 and click **Materialize all** once to load data.

| Service | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| API docs | http://localhost:8000/docs |
| Dagster | http://localhost:3000 |

## Screenshots

| Dashboard | Yield curve inversion |
|---|---|
| ![Rates](docs/images/dashboard-rates.png) | ![Spread](docs/images/dashboard-spread.png) |

| Inflation and real policy rate | API |
|---|---|
| ![Inflation](docs/images/dashboard-inflation.png) | ![API](docs/images/api-docs.png) |

## Data model

| Layer | Object | Purpose |
|---|---|---|
| raw | `valet_observations`, `statcan_observations` | Faithful copy of the source, text values, `ingested_at` |
| raw | `valet_quarantine` | Rows rejected by validation, with the reason |
| staging | `stg_valet_observations`, `stg_statcan_observations` | Typed and renamed, no business logic |
| marts | `fct_daily_rates` | Daily wide table, 2s10s spread, inversion flag |
| marts | `fct_monthly_rates`, `fct_monthly_cpi`, `fct_monthly_macro` | Monthly averages, y/y inflation, real policy rate |
| marts | `dim_series` | Series metadata and load coverage |

## Data quality

1. **Before loading (pandera):** series whitelist, valid and non-future date, numeric value,
   per-series plausible range, no duplicate keys. Failures go to a quarantine table.
2. **After modelling (dbt tests):** uniqueness, not-null, accepted ranges, referential integrity,
   a custom test for date gaps longer than 7 days, and a recency test.
3. **Freshness:** one shared function used by the CLI, the Dagster asset check and the API.

## Design decisions

- **Idempotent loads.** Primary key plus upsert; re-running never duplicates rows. A 7-day overlap
  window captures late revisions for daily series.
- **Raw layer stays raw.** Values are stored as text; casting happens once, in dbt staging.
- **Fail fast.** If ingestion fails, downstream dbt models do not run on partial data.
- **Year-over-year via self join, not `lag(12)`.** A missing month yields NULL instead of silently
  comparing the wrong months.
- **Policy rate is carried forward** (step series); missing FX is left NULL, not invented.
- **API is the only data exit.** The dashboard calls the API, so the front end is replaceable.
- **Adding a source is cheap:** StatCan needed one client module, one config block and one dbt
  staging model; validation, quarantine, loading and orchestration were reused.

## Testing and CI

Unit tests (parsing, validation, freshness, mocked HTTP), integration tests (database, API).
GitHub Actions runs lint, unit tests, a real ingestion, `dbt build`, then API integration tests.

```bash
uv sync
uv run pytest
```

## Known limitations

- Dagster runs as `dagster dev` in one container; production would split webserver and daemon.
- CI ingests from live public APIs; a stricter setup would use frozen fixtures.
- CPI is monthly with a publication lag, so the latest month is empty until released.
- Passwords in `docker-compose.yml` are local defaults only; use a secrets manager when deploying.

## Possible next steps

Azure deployment (Data Factory, Azure SQL, Power BI), Nelson-Siegel curve fitting,
revision tracking (vintages), natural-language querying.

## Data sources

Bank of Canada Valet API and Statistics Canada Web Data Service (Table 18-10-0004-01),
used under their open data terms.
