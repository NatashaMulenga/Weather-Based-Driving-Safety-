# Weather-Based Driving Safety Dashboard — ETL Pipeline

**Developer:** Natasha Mulenga
**Course:** MSBA 698 · Week 3 — ETL Pipeline & Data Quality Engineering

---

## Overview

This project implements a complete Python-based ETL pipeline that fetches a 16-day daily weather forecast for Louisville, KY from the Open-Meteo API, transforms and enriches it with driving safety metrics, validates data quality at every stage, and loads the results into a Supabase PostgreSQL database for use in downstream analytics dashboards (Power BI or Plotly Dash).

---

## Project Structure

```
project/
├── data/                          # Input reference files and generated CSV outputs
│   ├── weather_codes.csv          # WMO weather code reference (required — add manually)
│   ├── daily_weather_forecast.csv # Output: daily forecast (auto-generated)
│   └── weekly_weather_summary.csv # Output: weekly aggregation (auto-generated)
├── docs/
│   └── VALIDATION.md              # Data validation documentation (8 checks)
├── diagrams/                      # Architecture and pipeline diagrams
├── etl/
│   ├── etl_pipeline.py            # Main ETL script
│   └── .env                       # Environment variables (not committed — see .env.example)
├── dashboard/
│   └── driving_safety_dashboard.py # Plotly Dash dashboard
├── sql/                           # SQL scripts (schema, queries, seed data)
├── logs/
│   └── etl_pipeline.log           # Execution log (auto-generated)
├── presentation/                  # Slide decks and project deliverables
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Setup Instructions

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd <your-repo-folder>
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure environment variables

Create a `.env` file inside the `etl/` folder (copy from `.env.example`):

```env
DB_PASSWORD=your_supabase_database_password
DB_REF=your_supabase_project_ref
RESET_TABLES=true
```

Or alternatively provide the full connection string:

```env
SUPABASE_DB_URL=postgresql+psycopg2://postgres:<password>@db.<ref>.supabase.co:5432/postgres
RESET_TABLES=true
```

### 4. Add the weather codes reference file

Place `weather_codes.csv` in the `data/` folder. It must contain two columns:

| Code | Description  |
|------|-------------|
| 0    | Clear sky   |
| 1    | Mainly clear |
| ...  | ...         |

Codes with multiple values can be comma-separated in a single row (e.g. `61, 63`).

### 5. Run the ETL pipeline

```bash
python etl/etl_pipeline.py
```

### 6. Run the dashboard

```bash
python dashboard/driving_safety_dashboard.py
```

---

## Pipeline Stages

| Stage | Description |
|-------|-------------|
| **1. Extract** | Fetches 16-day daily forecast from Open-Meteo API with caching and retry logic |
| **2. Transform** | Cleans, normalizes, and derives safety metrics from raw forecast data |
| **3. Validate** | Runs 8 data quality checks before and after loading |
| **4. Save CSV** | Writes daily forecast and weekly summary to `data/` using incremental upsert |
| **5. Load DB** | Pushes all tables to Supabase PostgreSQL via SQLAlchemy |
| **6. Post-validate** | Confirms row counts and referential integrity in the database |

---

## Derived Metrics

| Column | Description |
|--------|-------------|
| `avg_temp_f` | Daily average temperature (max + min) / 2 |
| `temp_range_f` | Daily temperature range (max - min) |
| `driving_risk_score` | Composite risk score 0–100 (precipitation 35%, wind 25%, visibility 25%, temperature 15%) |
| `driving_risk_label` | Safe / Caution / Dangerous / Severe |
| `has_precipitation` | Boolean — precipitation probability > 20% |
| `precip_risk_category` | None / Light / Heavy |
| `wind_risk_category` | Calm / Moderate / High |
| `visibility_risk_category` | Clear / Reduced / Severe |

---

## Database Schema

Five tables are created in Supabase PostgreSQL:

- `weather_code` — WMO weather code reference
- `weather_forecast` — Daily forecast facts with derived metrics
- `driving_risk_level` — Risk level seed data (Safe / Caution / Dangerous / Severe)
- `driving_alert` — Alert rules with thresholds per weather parameter
- `forecast_alert` — Bridge table linking forecasts to triggered alerts

---

## Incremental Loading Strategy

The CSV output uses a **date-key upsert** strategy:
- On first run, the full 16-day forecast is written to CSV.
- On subsequent runs, existing records are merged with new ones. The latest version for each date is kept, preserving historical dates that have rolled off the 16-day API window.

For the PostgreSQL database, `RESET_TABLES=true` (default) drops and recreates all tables on each run, appropriate for a rolling 16-day forecast. Set `RESET_TABLES=false` to append without dropping, useful for archiving historical snapshots.

---

## Environment Variables

| Variable | Required | Description |
|----------|----------|-------------|
| `DB_PASSWORD` | Yes (or use `SUPABASE_DB_URL`) | Supabase database password |
| `DB_REF` | Yes (or use `SUPABASE_DB_URL`) | Supabase project reference ID |
| `SUPABASE_DB_URL` | Optional | Full SQLAlchemy connection string |
| `RESET_TABLES` | Optional | `true` (default) drops and recreates tables each run |

---

## Logging

Logs are written to both the console and `logs/etl_pipeline.log`. Each validation check outputs a `[PASS]`, `[WARN]`, or `[FAIL]` message. The log file appends across runs for a full audit trail.

---

## Data Validation

See [`docs/VALIDATION.md`](docs/VALIDATION.md) for full documentation of all 8 validation checks.

---

## Requirements

See `requirements.txt` for the full list. Key dependencies:

- `pandas` — data transformation and aggregation
- `openmeteo-requests` — Open-Meteo API client
- `requests-cache` — API response caching
- `retry-requests` — automatic retry on transient failures
- `sqlalchemy` — database ORM and connection management
- `psycopg2-binary` — PostgreSQL driver
- `python-dotenv` — environment variable loading
