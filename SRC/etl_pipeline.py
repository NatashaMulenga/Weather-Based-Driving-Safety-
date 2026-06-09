"""
etl_pipeline.py
---------------
ETL Pipeline — Weather-Based Driving Safety Dashboard
Developer: Natasha Mulenga
Course: MSBA 698 · Week 3 — ETL Pipeline & Data Quality Engineering

Overview:
    This script implements a complete Extract, Transform, and Load (ETL) pipeline
    for the Weather-Based Driving Safety Dashboard. It fetches daily weather
    forecast data from the Open-Meteo API for Louisville, KY, transforms and
    enriches it with weather code descriptions and derived safety metrics,
    validates data quality at every stage, and loads the cleaned data into a
    Supabase PostgreSQL database.

Pipeline stages:
    1. Extract       — Fetch 16-day daily forecast from the Open-Meteo API
    2. Transform     — Clean, normalize, rename, and derive new metrics
    3. Validate      — Run 5 data quality checks before loading
    4. Load          — Write transformed data to PostgreSQL via SQLAlchemy
    5. Post-validate — Confirm row counts and referential integrity in the DB

Derived metrics added during transformation:
    - temp_range_f           : Daily temperature range (max - min)
    - avg_temp_f             : Daily average temperature
    - driving_risk_score     : Composite risk score (0-100) based on rain,
                               wind, temperature, and visibility
    - driving_risk_label     : Human-readable risk label (Safe / Caution /
                               Dangerous / Severe)
    - has_precipitation      : Boolean flag for any precipitation expected
    - precip_risk_category   : Rain risk category (None / Light / Heavy)
    - wind_risk_category     : Wind risk category (Calm / Moderate / High)
    - visibility_risk_category: Visibility risk category (Clear / Reduced /
                               Severe)

Incremental loading strategy:
    The pipeline uses a date-key upsert strategy for the daily CSV output:
    if the output file already exists, new records are merged with existing
    ones and the latest version for each date is kept. This prevents duplicate
    loads while allowing re-runs to update corrected or refreshed forecasts.
    For the PostgreSQL database, RESET_TABLES=true in .env drops and recreates
    tables on each run (appropriate for a 16-day rolling forecast window where
    all data is refreshed daily). Set RESET_TABLES=false to append without
    dropping — useful when archiving historical forecast snapshots.

Validation checks:
    1. API response validation   — confirms expected fields are returned
    2. Null value check          — flags missing values in critical columns
    3. Range validation          — temperature, wind, visibility within bounds
    4. Business rule check       — temp_max must be >= temp_min
    5. Duplicate detection       — no duplicate forecast dates
    6. Schema / type validation  — all expected columns present
    7. Row count verification    — DB rows match inserted rows
    8. Referential integrity     — all weather_code_ids exist in weather_code

Required packages:
    pip install openmeteo-requests requests-cache retry-requests pandas
                sqlalchemy psycopg2-binary python-dotenv

.env values expected:
    DB_PASSWORD=your_supabase_database_password
    DB_REF=your_supabase_project_ref

Optional:
    SUPABASE_DB_URL=postgresql+psycopg2://...
    RESET_TABLES=true
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

import pandas as pd
import openmeteo_requests
import requests_cache
from retry_requests import retry
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.types import Boolean, Date, Float, Integer, String, Time


# =============================================================================
# LOGGING SETUP
# Logging is used throughout so execution can be traced, filtered, and
# captured by schedulers or automation tools — better than print statements.
# =============================================================================
BASE_DIR = Path(__file__).resolve().parent.parent
LOGS_DIR = BASE_DIR / "logs"
DATA_DIR = BASE_DIR / "data"
LOGS_DIR.mkdir(parents=True, exist_ok=True)
DATA_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [%(levelname)s]  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOGS_DIR / "etl_pipeline.log", mode="a"),
    ],
)
log = logging.getLogger(__name__)


# =============================================================================
# CONFIGURATION
# Keep API parameters, file paths, and thresholds in one place so the
# pipeline can be rerun without manual edits.
# =============================================================================
API_URL = "https://api.open-meteo.com/v1/forecast"

API_PARAMS = {
    "latitude":           38.2542,
    "longitude":         -85.7594,
    "daily": [
        "weather_code",
        "temperature_2m_max",
        "temperature_2m_min",
        "apparent_temperature_mean",
        "sunrise",
        "sunset",
        "precipitation_sum",
        "precipitation_probability_max",
        "wind_speed_10m_max",
        "visibility_mean",
    ],
    "timezone":           "America/New_York",
    "forecast_days":      16,
    "wind_speed_unit":    "mph",
    "temperature_unit":   "fahrenheit",
    "precipitation_unit": "inch",
}

WEATHER_CODES_CSV    = DATA_DIR / "weather_codes.csv"
WEATHER_FORECAST_CSV = DATA_DIR / "daily_weather_forecast.csv"
WEEKLY_SUMMARY_CSV   = DATA_DIR / "weekly_weather_summary.csv"

# Columns required in the final transformed DataFrame
EXPECTED_COLUMNS = [
    "weather_code",
    "weather_description",
    "temperature_max",
    "temperature_min",
    "avg_temp_f",
    "temp_range_f",
    "apparent_temperature",
    "sunrise",
    "sunset",
    "precipitation_sum",
    "precipitation_probability_max",
    "has_precipitation",
    "precip_risk_category",
    "wind_speed_max",
    "wind_risk_category",
    "visibility",
    "visibility_risk_category",
    "driving_risk_score",
    "driving_risk_label",
]

# Critical columns that must not contain nulls
CRITICAL_COLUMNS = [
    "weather_code",
    "temperature_max",
    "temperature_min",
    "precipitation_probability_max",
    "wind_speed_max",
    "visibility",
]

# Realistic value ranges for Louisville, KY [min, max]
RANGE_CHECKS = {
    "temperature_max":               (-30, 130),
    "temperature_min":               (-30, 120),
    "apparent_temperature":          (-40, 140),
    "precipitation_probability_max": (  0, 100),
    "wind_speed_max":                (  0, 200),
    "visibility":                    (  0, 100),
    "precipitation_sum":             (  0,  30),
}

# Risk seed data for the database
RISK_LEVELS = [
    {"risk_level_id": 1, "risk_name": "safe",      "description": "Safe driving conditions",      "color_code": "#2ECC71"},
    {"risk_level_id": 2, "risk_name": "caution",   "description": "Use caution while driving",    "color_code": "#F39C12"},
    {"risk_level_id": 3, "risk_name": "dangerous", "description": "Dangerous driving conditions", "color_code": "#E74C3C"},
    {"risk_level_id": 4, "risk_name": "severe",    "description": "Severe weather alert",         "color_code": "#8E44AD"},
]

DRIVING_ALERTS = [
    {"alert_id": 1,  "alert_name": "Clear Conditions",
     "alert_message": "No significant precipitation. Safe to drive.",
     "risk_level_id": 1, "weather_parameter": "precipitation_probability_max",
     "threshold_value": 20.0, "operator": "lt"},
    {"alert_id": 2,  "alert_name": "Light Rain Possible",
     "alert_message": "Light rain possible. Slow down and increase following distance.",
     "risk_level_id": 2, "weather_parameter": "precipitation_probability_max",
     "threshold_value": 50.0, "operator": "between_20_50"},
    {"alert_id": 3,  "alert_name": "Heavy Rain Warning",
     "alert_message": "Heavy rain likely. Reduce speed and avoid flooded roads.",
     "risk_level_id": 3, "weather_parameter": "precipitation_probability_max",
     "threshold_value": 50.0, "operator": "gte"},
    {"alert_id": 4,  "alert_name": "Calm Wind Conditions",
     "alert_message": "Calm winds. Normal driving conditions.",
     "risk_level_id": 1, "weather_parameter": "wind_speed_max",
     "threshold_value": 15.0, "operator": "lt"},
    {"alert_id": 5,  "alert_name": "Moderate Wind Advisory",
     "alert_message": "Moderate winds. Use caution with high-profile vehicles.",
     "risk_level_id": 2, "weather_parameter": "wind_speed_max",
     "threshold_value": 25.0, "operator": "between_15_25"},
    {"alert_id": 6,  "alert_name": "High Wind Warning",
     "alert_message": "High winds. Avoid driving if possible.",
     "risk_level_id": 3, "weather_parameter": "wind_speed_max",
     "threshold_value": 25.0, "operator": "gte"},
    {"alert_id": 7,  "alert_name": "Ideal Temperature",
     "alert_message": "Ideal temperature range. No weather-related driving concerns.",
     "risk_level_id": 1, "weather_parameter": "temperature_min",
     "threshold_value": 32.0, "operator": "between_32_95"},
    {"alert_id": 8,  "alert_name": "Freezing Temperature Alert",
     "alert_message": "Freezing temperatures. Ice risk on roads.",
     "risk_level_id": 4, "weather_parameter": "temperature_min",
     "threshold_value": 32.0, "operator": "lt"},
    {"alert_id": 9,  "alert_name": "Extreme Heat Advisory",
     "alert_message": "Extreme heat. Check vehicle coolant and tyre pressure.",
     "risk_level_id": 2, "weather_parameter": "temperature_max",
     "threshold_value": 95.0, "operator": "gte"},
    {"alert_id": 10, "alert_name": "Clear Visibility",
     "alert_message": "Good visibility. Safe driving conditions.",
     "risk_level_id": 1, "weather_parameter": "visibility",
     "threshold_value": 5.0, "operator": "gte"},
    {"alert_id": 11, "alert_name": "Reduced Visibility Warning",
     "alert_message": "Reduced visibility. Slow down and use headlights.",
     "risk_level_id": 2, "weather_parameter": "visibility",
     "threshold_value": 1.0, "operator": "between_1_5"},
    {"alert_id": 12, "alert_name": "Severe Visibility Alert",
     "alert_message": "Very low visibility. Fog or storm detected. Avoid driving.",
     "risk_level_id": 4, "weather_parameter": "visibility",
     "threshold_value": 1.0, "operator": "lt"},
]


# =============================================================================
# STEP 1: EXTRACT
# =============================================================================
def extract_weather_data() -> pd.DataFrame:
    """
    Fetch daily weather forecast from the Open-Meteo API for Louisville, KY.

    Uses a local cache (expires after 1 hour) and retries up to 5 times on
    transient failures. This prevents unnecessary API calls during development
    and handles intermittent network issues automatically.

    Validation check 1 — API response validation:
        Confirms the API returned all expected variables.
        Why it matters: a partial response would silently corrupt the CSV.
        If it fails: raises RuntimeError and halts the pipeline.
    """
    log.info("=" * 60)
    log.info("STEP 1: EXTRACT — Open-Meteo API")
    log.info("=" * 60)

    try:
        cache_session = requests_cache.CachedSession(".cache", expire_after=3600)
        retry_session = retry(cache_session, retries=5, backoff_factor=0.2)
        openmeteo     = openmeteo_requests.Client(session=retry_session)

        log.info("Calling Open-Meteo API for Louisville, KY ...")
        responses = openmeteo.weather_api(API_URL, params=API_PARAMS)
        response  = responses[0]

        log.info(f"  Location  : {response.Latitude():.4f}N, {response.Longitude():.4f}E")
        log.info(f"  Timezone  : {response.Timezone().decode()} ({response.TimezoneAbbreviation().decode()})")
        log.info(f"  Elevation : {response.Elevation()} m asl")

    except Exception as e:
        log.error(f"API call failed: {e}")
        raise RuntimeError(f"Could not fetch data from Open-Meteo API: {e}") from e

    daily = response.Daily()

    # Validation check 1: API response validation
    expected = len(API_PARAMS["daily"])
    actual   = daily.VariablesLength()
    if actual != expected:
        raise RuntimeError(
            f"[VALIDATION FAILED] API variable count mismatch. "
            f"Expected {expected}, got {actual}."
        )
    log.info(f"  [PASS] API validation — {actual} variables returned.")

    dates = pd.date_range(
        start     = pd.to_datetime(daily.Time(),    unit="s", utc=True),
        end       = pd.to_datetime(daily.TimeEnd(), unit="s", utc=True),
        freq      = pd.Timedelta(seconds=daily.Interval()),
        inclusive = "left",
    ).tz_convert(response.Timezone().decode())

    raw_df = pd.DataFrame({
        "date":                          dates,
        "weather_code":                  daily.Variables(0).ValuesAsNumpy(),
        "temperature_2m_max":            daily.Variables(1).ValuesAsNumpy(),
        "temperature_2m_min":            daily.Variables(2).ValuesAsNumpy(),
        "apparent_temperature_mean":     daily.Variables(3).ValuesAsNumpy(),
        "sunrise":                       daily.Variables(4).ValuesInt64AsNumpy(),
        "sunset":                        daily.Variables(5).ValuesInt64AsNumpy(),
        "precipitation_sum":             daily.Variables(6).ValuesAsNumpy(),
        "precipitation_probability_max": daily.Variables(7).ValuesAsNumpy(),
        "wind_speed_10m_max":            daily.Variables(9).ValuesAsNumpy(),
        "visibility_mean":               daily.Variables(8).ValuesAsNumpy(),
    })

    log.info(f"  Rows fetched: {len(raw_df)}")
    return raw_df


# =============================================================================
# STEP 2: LOAD WEATHER CODE REFERENCE
# =============================================================================
def load_weather_codes(path: Path) -> pd.DataFrame:
    """
    Read weather code descriptions from the local CSV reference file.

    Handles rows where Code contains multiple comma-separated values by
    splitting and exploding them so every code has its own row — a standard
    normalization step before a lookup join.
    """
    log.info(f"Loading weather code descriptions from {path.name} ...")

    if not path.exists():
        raise FileNotFoundError(f"Weather codes file not found: {path}")

    codes_df = pd.read_csv(path)

    if "Code" not in codes_df.columns or "Description" not in codes_df.columns:
        raise ValueError(
            f"weather_codes.csv must have 'Code' and 'Description' columns. "
            f"Found: {codes_df.columns.tolist()}"
        )

    codes_df["Code"] = codes_df["Code"].astype(str).str.split(r"\s*,\s*")
    codes_df = codes_df.explode("Code")
    codes_df["Code"] = pd.to_numeric(codes_df["Code"], errors="coerce")
    codes_df = codes_df.dropna(subset=["Code"])
    codes_df["Code"] = codes_df["Code"].astype(int)
    codes_df = codes_df.drop_duplicates(subset=["Code"])

    log.info(f"  {len(codes_df)} weather codes loaded.")
    return codes_df[["Code", "Description"]]


# =============================================================================
# STEP 3: TRANSFORM
# =============================================================================
def transform_weather_data(raw_df: pd.DataFrame, codes_df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean, normalize, enrich, and derive new metrics from the raw forecast.

    Transformation steps:
      1.  Rename columns to match the database schema
      2.  Set date as index (date only, no time/timezone component)
      3.  Convert sunrise/sunset Unix timestamps to HH:MM strings
      4.  Fill nulls in numeric columns before casting
          (API sometimes returns null for the last day or two of a 16-day
           forecast; forward-fill from previous day, then median as fallback)
      5.  Cast weather_code to integer
      6.  Merge weather code descriptions (lookup join)
      7.  Create derived temperature metrics
      8.  Create driving risk category columns
      9.  Calculate composite driving risk score (0-100)
      10. Derive driving risk label from score
      11. Round float columns to 2 decimal places
      12. Reorder columns to match EXPECTED_COLUMNS
    """
    log.info("=" * 60)
    log.info("STEP 2: TRANSFORM")
    log.info("=" * 60)

    df = raw_df.copy()

    # Step 1: Rename columns to schema names
    df = df.rename(columns={
        "temperature_2m_max":        "temperature_max",
        "temperature_2m_min":        "temperature_min",
        "apparent_temperature_mean": "apparent_temperature",
        "wind_speed_10m_max":        "wind_speed_max",
        "visibility_mean":           "visibility",
    })
    log.info("  Columns renamed to match schema.")

    # Step 2: Clean date index
    df["date"] = df["date"].dt.date
    df = df.set_index("date")
    df.index.name = "date"

    # Step 3: Convert sunrise/sunset from Unix timestamps to HH:MM
    df["sunrise"] = pd.to_datetime(df["sunrise"], unit="s").dt.strftime("%H:%M")
    df["sunset"]  = pd.to_datetime(df["sunset"],  unit="s").dt.strftime("%H:%M")
    log.info("  Sunrise/sunset converted to HH:MM format.")

    # Step 4: Fill nulls in numeric columns
    # The API sometimes returns null for the last 1-2 days of a 16-day window
    # where forecast data is not yet available. Forward-fill from the previous
    # day, then fall back to the column median so no critical value remains null.
    numeric_cols = df.select_dtypes(include="float").columns.tolist()
    null_before  = df[numeric_cols].isna().sum()
    nulls_found  = null_before[null_before > 0]

    if not nulls_found.empty:
        for col, count in nulls_found.items():
            log.warning(f"  Null in '{col}' ({count} value(s)) — applying forward-fill + median fill.")
        df[numeric_cols] = df[numeric_cols].ffill()
        df[numeric_cols] = df[numeric_cols].fillna(df[numeric_cols].median())
        log.info("  Null filling complete.")
    else:
        log.info("  No nulls detected in numeric columns.")

    # Step 5: Cast weather_code to int (safe after null fill)
    df["weather_code"] = df["weather_code"].fillna(0).astype(int)

    # Step 6: Merge weather code descriptions (enrichment join)
    df = df.reset_index()
    df = df.merge(codes_df, left_on="weather_code", right_on="Code", how="left")
    df = df.drop(columns=["Code"])
    df = df.rename(columns={"Description": "weather_description"})
    df = df.set_index("date")

    unmatched = df["weather_description"].isna().sum()
    if unmatched > 0:
        log.warning(f"  {unmatched} weather codes had no matching description.")
    else:
        log.info("  All weather codes matched to descriptions.")

    # ── Step 7: Derived temperature metrics ──────────────────────────────────
    # These fields are analytics-ready summaries that save BI tools from
    # recalculating them every time a report is opened.
    df["avg_temp_f"]   = ((df["temperature_max"] + df["temperature_min"]) / 2).round(2)
    df["temp_range_f"] = (df["temperature_max"]  - df["temperature_min"]).round(2)
    log.info("  Derived: avg_temp_f, temp_range_f")

    # ── Step 8: Driving risk category columns ─────────────────────────────────
    # Each weather parameter is categorised using the same thresholds as the
    # database alert rules. These categories make the dashboard logic simple:
    # it reads a pre-calculated label rather than re-evaluating thresholds.

    # Precipitation risk category
    df["has_precipitation"] = df["precipitation_probability_max"] > 20

    def precip_category(p):
        if p < 20:  return "None"
        if p < 50:  return "Light"
        return "Heavy"

    df["precip_risk_category"] = df["precipitation_probability_max"].apply(precip_category)

    # Wind risk category
    def wind_category(w):
        if w < 15:  return "Calm"
        if w < 25:  return "Moderate"
        return "High"

    df["wind_risk_category"] = df["wind_speed_max"].apply(wind_category)

    # Visibility risk category
    def visibility_category(v):
        if v >= 5:  return "Clear"
        if v >= 1:  return "Reduced"
        return "Severe"

    df["visibility_risk_category"] = df["visibility"].apply(visibility_category)
    log.info("  Derived: precip_risk_category, wind_risk_category, visibility_risk_category, has_precipitation")

    # ── Step 9: Composite driving risk score (0–100) ──────────────────────────
    # The risk score combines all four weather parameters into a single number
    # using weighted contributions. This gives the dashboard a single metric
    # for sorting, alerting, and trending.
    #
    # Weights (must sum to 100):
    #   Precipitation probability : 35
    #   Wind speed                : 25
    #   Visibility (inverted)     : 25
    #   Temperature extremes      : 15

    def compute_risk_score(row):
        # Precipitation component (0-35): scales linearly from 0% to 100% probability
        precip_score = min(row["precipitation_probability_max"] / 100 * 35, 35)

        # Wind component (0-25): caps at 50 mph for max score
        wind_score = min(row["wind_speed_max"] / 50 * 25, 25)

        # Visibility component (0-25): inverted — lower visibility = higher risk
        # Scales from 10 miles (no risk) down to 0 miles (max risk)
        vis_score = max(0, (10 - row["visibility"]) / 10 * 25)

        # Temperature component (0-15): risk from freezing (<32°F) or extreme heat (>95°F)
        temp_min = row["temperature_min"]
        temp_max = row["temperature_max"]
        if temp_min < 32:
            temp_score = min((32 - temp_min) / 32 * 15, 15)   # freezing risk
        elif temp_max > 95:
            temp_score = min((temp_max - 95) / 20 * 8,  8)    # heat risk (less severe)
        else:
            temp_score = 0

        return round(precip_score + wind_score + vis_score + temp_score, 1)

    df["driving_risk_score"] = df.apply(compute_risk_score, axis=1)

    # ── Step 10: Driving risk label from score ────────────────────────────────
    def risk_label(score):
        if score < 20:  return "Safe"
        if score < 40:  return "Caution"
        if score < 65:  return "Dangerous"
        return "Severe"

    df["driving_risk_label"] = df["driving_risk_score"].apply(risk_label)
    log.info("  Derived: driving_risk_score, driving_risk_label")

    # Step 11: Round floats
    float_cols = df.select_dtypes(include="float").columns
    df[float_cols] = df[float_cols].round(2)

    # Step 12: Reorder columns
    df = df[[c for c in EXPECTED_COLUMNS if c in df.columns]]

    log.info(f"  Rows transformed: {len(df)}")
    return df


# =============================================================================
# STEP 4: VALIDATE
# =============================================================================
def validate_transformed_data(df: pd.DataFrame) -> None:
    """
    Run data quality checks on the transformed DataFrame before saving.

    Check 2 — Null value check:
        Critical columns must not contain nulls.
        Why: nulls in key fields cause FK violations and incorrect risk scores.
        If it fails: logs an error (does not halt — nulls should have been
        filled in transform; if they persist it is a warning, not a blocker).

    Check 3 — Range validation:
        Numeric fields must fall within realistic bounds for Louisville, KY.
        Why: out-of-range values indicate API errors or unit mismatches.
        If it fails: logs a warning with the affected rows.

    Check 4 — Business rule check (temp_max >= temp_min):
        Maximum temperature must not be lower than minimum temperature.
        Why: a violation indicates a transformation or source-quality problem.
        If it fails: raises RuntimeError.

    Check 5 — Duplicate date detection:
        No duplicate dates may exist in the output.
        Why: duplicates violate the UNIQUE constraint on forecast_date.
        If it fails: raises RuntimeError.

    Check 6 — Schema / column validation:
        All expected columns must be present.
        Why: a missing column would cause the load step to fail silently.
        If it fails: raises RuntimeError.
    """
    log.info("=" * 60)
    log.info("STEP 3: VALIDATE TRANSFORMED DATA")
    log.info("=" * 60)

    # Check 2: Null value check
    log.info("Running Check 2: Null value check ...")
    for col in CRITICAL_COLUMNS:
        if col not in df.columns:
            continue
        nulls = df[col].isna().sum()
        if nulls > 0:
            log.error(f"  [FAIL] '{col}' has {nulls} null value(s) — required for risk calculations.")
        else:
            log.info(f"  [PASS] '{col}' — no nulls.")

    # Check 3: Range validation
    log.info("Running Check 3: Range validation ...")
    for col, (low, high) in RANGE_CHECKS.items():
        if col not in df.columns:
            continue
        out = df[(df[col] < low) | (df[col] > high)]
        if not out.empty:
            log.warning(f"  [WARN] '{col}' has {len(out)} value(s) outside [{low}, {high}]. Dates: {out.index.tolist()}")
        else:
            log.info(f"  [PASS] '{col}' — all values within range [{low}, {high}].")

    # Check 4: Business rule — temp_max >= temp_min
    log.info("Running Check 4: Business rule check (temp_max >= temp_min) ...")
    if "temperature_max" in df.columns and "temperature_min" in df.columns:
        invalid = df[df["temperature_max"] < df["temperature_min"]]
        if not invalid.empty:
            raise RuntimeError(
                f"[VALIDATION FAILED] temp_max < temp_min on dates: {invalid.index.tolist()}"
            )
        log.info("  [PASS] temp_max >= temp_min on all rows.")

    # Check 5: Duplicate date detection
    log.info("Running Check 5: Duplicate date detection ...")
    dupes = df.index[df.index.duplicated()].tolist()
    if dupes:
        raise RuntimeError(f"[VALIDATION FAILED] Duplicate dates found: {dupes}")
    log.info(f"  [PASS] No duplicate dates — {len(df)} unique forecast dates.")

    # Check 6: Schema validation
    log.info("Running Check 6: Schema / column validation ...")
    missing = [c for c in EXPECTED_COLUMNS if c not in df.columns]
    if missing:
        raise RuntimeError(f"[VALIDATION FAILED] Missing columns: {missing}")
    log.info(f"  [PASS] All {len(EXPECTED_COLUMNS)} expected columns present.")

    log.info("All validation checks passed.")


# =============================================================================
# INCREMENTAL LOADING STRATEGY
# =============================================================================
def incremental_upsert(new_df: pd.DataFrame, output_path: Path) -> pd.DataFrame:
    """
    Apply a date-key upsert to the CSV output.

    Strategy:
        If the output file already exists, read it and combine with the new
        extract. For each date key, keep the latest (newly fetched) version.
        This prevents duplicate loads while allowing reruns to update
        corrected or refreshed forecasts.

    Why this approach:
        The Open-Meteo API refreshes its 16-day forecast daily. If we simply
        overwrite, we lose historical snapshots. If we simply append, we get
        duplicates. Upsert keeps the latest forecast for each date while
        preserving dates that have rolled off the 16-day window.
    """
    if output_path.exists():
        log.info(f"  Existing CSV found at {output_path.name} — applying incremental upsert.")
        existing_df = pd.read_csv(output_path, index_col=0, parse_dates=True)
        existing_df.index.name = "date"
        existing_df.index = pd.to_datetime(existing_df.index).date
        combined = pd.concat([existing_df, new_df])
        combined = combined[~combined.index.duplicated(keep="last")]
        combined = combined.sort_index()
        log.info(f"  Upsert complete: {len(combined)} total rows after merge.")
        return combined
    else:
        log.info("  No existing CSV — performing initial full load.")
        return new_df.sort_index()


def build_weekly_summary(df: pd.DataFrame) -> pd.DataFrame:
    """
    Build a weekly aggregation layer for analytics and Power BI / Plotly Dash.

    Aggregation layer example:
        Summarises row-level daily facts into weekly business metrics.
        This layer makes BI dashboards faster and easier to build — the report
        reads pre-aggregated rows rather than re-computing every week on load.
    """
    agg_df = df.copy()
    agg_df.index = pd.to_datetime(agg_df.index)

    weekly = agg_df.resample("W").agg(
        avg_temp_f               = ("avg_temp_f",               "mean"),
        max_temp_f               = ("temperature_max",           "max"),
        min_temp_f               = ("temperature_min",           "min"),
        total_precipitation_in   = ("precipitation_sum",         "sum"),
        rainy_days               = ("has_precipitation",         "sum"),
        avg_driving_risk_score   = ("driving_risk_score",        "mean"),
        max_driving_risk_score   = ("driving_risk_score",        "max"),
        dangerous_or_severe_days = ("driving_risk_label",
                                    lambda x: x.isin(["Dangerous","Severe"]).sum()),
        avg_wind_speed_mph       = ("wind_speed_max",            "mean"),
        avg_visibility_miles     = ("visibility",                "mean"),
    ).round(2)

    log.info(f"  Weekly summary built: {len(weekly)} weeks.")
    return weekly


# =============================================================================
# STEP 5: LOAD TO POSTGRESQL
# =============================================================================
def get_database_url() -> str:
    load_dotenv(Path(__file__).resolve().parent / ".env")
    user     = os.getenv("user")
    password = os.getenv("password")
    host     = os.getenv("host")
    port     = os.getenv("port", "5432")
    dbname   = os.getenv("dbname", "postgres")
    if not password or not host:
        raise RuntimeError(
            "Set 'password' and 'host' in your etl/.env file."
        )
    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}"


def table_reset_enabled() -> bool:
    """
    Controls whether existing tables are dropped before each run.
    Set RESET_TABLES=true in .env for a clean reload (default for rolling
    forecasts). Set to false to append without dropping, useful for archiving
    historical forecast snapshots.
    """
    return os.getenv("RESET_TABLES", "true").strip().lower() in {"1", "true", "yes", "y"}


def create_schema(engine) -> None:
    """
    Drop existing tables (if RESET_TABLES=true) and recreate the full schema.
    Tables are dropped in reverse dependency order and created in dependency
    order so foreign key constraints are always satisfied.
    """
    drop_sql = """
    DROP TABLE IF EXISTS public.forecast_alert     CASCADE;
    DROP TABLE IF EXISTS public.driving_alert      CASCADE;
    DROP TABLE IF EXISTS public.driving_risk_level CASCADE;
    DROP TABLE IF EXISTS public.weather_forecast   CASCADE;
    DROP TABLE IF EXISTS public.weather_code       CASCADE;
    """
    create_sql = """
    CREATE TABLE IF NOT EXISTS public.weather_code (
        weather_code_id INTEGER PRIMARY KEY,
        description     TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS public.weather_forecast (
        forecast_id                   BIGSERIAL        PRIMARY KEY,
        forecast_date                 DATE             NOT NULL UNIQUE,
        weather_code_id               INTEGER          NOT NULL
            REFERENCES public.weather_code(weather_code_id),
        temperature_max               DOUBLE PRECISION,
        temperature_min               DOUBLE PRECISION,
        avg_temp_f                    DOUBLE PRECISION,
        temp_range_f                  DOUBLE PRECISION,
        apparent_temperature          DOUBLE PRECISION,
        sunrise                       TIME,
        sunset                        TIME,
        precipitation_sum             DOUBLE PRECISION,
        precipitation_probability_max INTEGER,
        has_precipitation             BOOLEAN,
        precip_risk_category          TEXT,
        wind_speed_max                DOUBLE PRECISION,
        wind_risk_category            TEXT,
        visibility                    DOUBLE PRECISION,
        visibility_risk_category      TEXT,
        driving_risk_score            DOUBLE PRECISION,
        driving_risk_label            TEXT
    );
    CREATE TABLE IF NOT EXISTS public.driving_risk_level (
        risk_level_id INTEGER PRIMARY KEY,
        risk_name     TEXT NOT NULL UNIQUE,
        description   TEXT,
        color_code    TEXT
    );
    CREATE TABLE IF NOT EXISTS public.driving_alert (
        alert_id          INTEGER PRIMARY KEY,
        alert_name        TEXT    NOT NULL,
        alert_message     TEXT,
        risk_level_id     INTEGER NOT NULL
            REFERENCES public.driving_risk_level(risk_level_id),
        weather_parameter TEXT,
        threshold_value   DOUBLE PRECISION
    );
    CREATE TABLE IF NOT EXISTS public.forecast_alert (
        forecast_id INTEGER NOT NULL REFERENCES public.weather_forecast(forecast_id),
        alert_id    INTEGER NOT NULL REFERENCES public.driving_alert(alert_id),
        PRIMARY KEY (forecast_id, alert_id)
    );
    """
    try:
        with engine.begin() as conn:
            if table_reset_enabled():
                log.info("  RESET_TABLES=true — dropping existing tables ...")
                conn.execute(text(drop_sql))
            conn.execute(text(create_sql))
        log.info("  Schema created successfully.")
    except Exception as e:
        log.error(f"Schema creation failed: {e}")
        raise


def build_weather_code_table(codes_df: pd.DataFrame) -> pd.DataFrame:
    """Normalise the weather codes CSV into the weather_code table format."""
    codes = codes_df.copy()
    codes["Code"] = codes["Code"].astype(str).str.split(r"\s*,\s*")
    codes = codes.explode("Code")
    codes["Code"] = pd.to_numeric(codes["Code"], errors="coerce")
    codes = codes.dropna(subset=["Code"])
    codes["Code"] = codes["Code"].astype(int)
    codes = codes.drop_duplicates(subset=["Code"])
    return pd.DataFrame({"weather_code_id": codes["Code"].values,
                         "description":     codes["Description"].values})


def build_weather_forecast_table(forecast_df: pd.DataFrame) -> pd.DataFrame:
    """
    Prepare the transformed forecast DataFrame for database insertion.

    Validation check 2 (load-time): re-checks nulls in critical FK columns.
    Validation check 3 (load-time): re-checks numeric ranges.
    These checks run again here because the CSV could have been manually edited
    between the transform and load stages.
    """
    df = forecast_df.copy()
    df = df.drop(columns=["weather_description"], errors="ignore")
    df = df.rename(columns={"date": "forecast_date", "weather_code": "weather_code_id"})

    if "forecast_date" not in df.columns:
        df = df.reset_index().rename(columns={"date": "forecast_date"})

    df["forecast_date"]   = pd.to_datetime(df["forecast_date"]).dt.date
    df["sunrise"]         = pd.to_datetime(df["sunrise"], format="%H:%M").dt.time
    df["sunset"]          = pd.to_datetime(df["sunset"],  format="%H:%M").dt.time
    df["weather_code_id"] = df["weather_code_id"].astype(int)

    # Null check at load time
    log.info("  Running load-time null check ...")
    critical = ["forecast_date", "weather_code_id", "temperature_max",
                "temperature_min", "wind_speed_max", "visibility",
                "precipitation_probability_max"]
    for col in critical:
        if col not in df.columns:
            continue
        nulls = df[col].isna().sum()
        if nulls > 0:
            # Auto-fill rather than halt — main transform should have handled this
            log.warning(f"  [WARN] '{col}' still has {nulls} null(s) at load time. Applying fill.")
            if df[col].dtype in ["float64", "float32"]:
                df[col] = df[col].ffill().fillna(df[col].median())
        else:
            log.info(f"  [PASS] '{col}' — no nulls at load time.")

    # Range check at load time
    log.info("  Running load-time range validation ...")
    for col, (low, high) in RANGE_CHECKS.items():
        if col not in df.columns:
            continue
        out = df[(df[col] < low) | (df[col] > high)]
        if not out.empty:
            log.warning(f"  [WARN] '{col}' has {len(out)} value(s) outside [{low}, {high}].")
        else:
            log.info(f"  [PASS] '{col}' — all values within range [{low}, {high}].")

    return df


def write_table(df: pd.DataFrame, table_name: str, engine, dtype: dict) -> int:
    """
    Write a DataFrame to the target PostgreSQL table.
    Returns the number of rows written.
    """
    log.info(f"  Loading '{table_name}' — {len(df)} rows ...")
    try:
        df.to_sql(table_name, engine, schema="public", if_exists="append",
                  index=False, method="multi", chunksize=1000, dtype=dtype)
        log.info(f"  '{table_name}' loaded successfully.")
        return len(df)
    except Exception as e:
        log.error(f"  Failed to load '{table_name}': {e}")
        raise


def calculate_forecast_alerts(engine) -> pd.DataFrame:
    """
    Evaluate each forecast row against every alert threshold and build
    the forecast_alert bridge table.

    Reads forecast_id values from the database after insert so BIGSERIAL
    primary keys are correct.
    """
    log.info("  Calculating forecast-alert pairs ...")
    try:
        with engine.connect() as conn:
            db_forecasts = pd.read_sql(
                """SELECT forecast_id, forecast_date,
                          precipitation_probability_max, wind_speed_max,
                          temperature_min, temperature_max, visibility
                   FROM public.weather_forecast""", conn)
    except Exception as e:
        raise RuntimeError(f"Failed to read forecasts from DB: {e}") from e

    alerts_df   = pd.DataFrame(DRIVING_ALERTS)
    bridge_rows = []

    for _, forecast in db_forecasts.iterrows():
        for _, alert in alerts_df.iterrows():
            param, threshold, operator = (
                alert["weather_parameter"], alert["threshold_value"], alert["operator"])
            value = forecast.get(param)
            if pd.isna(value):
                continue
            triggered = (
                (operator == "lt"           and value < threshold)          or
                (operator == "gte"          and value >= threshold)         or
                (operator == "between_20_50" and 20 <= value < 50)         or
                (operator == "between_15_25" and 15 <= value < 25)         or
                (operator == "between_32_95" and 32 <= value <= 95)        or
                (operator == "between_1_5"  and 1  <= value < 5)
            )
            if triggered:
                bridge_rows.append({"forecast_id": int(forecast["forecast_id"]),
                                    "alert_id":    int(alert["alert_id"])})

    result = pd.DataFrame(bridge_rows).drop_duplicates()
    log.info(f"  {len(result)} forecast-alert pairs calculated.")
    return result


def validate_loaded_tables(engine, expected_counts: dict) -> None:
    """
    Post-load validation against the database.

    Validation check 1 — Row count verification:
        Rows in each table must match the number inserted.
        Why: a mismatch indicates rows were silently dropped or skipped.

    Validation check 8 — Referential integrity check:
        Every weather_code_id in weather_forecast must exist in weather_code.
        Why: orphaned FKs break joins and indicate a gap in weather_codes.csv.
    """
    log.info("=" * 60)
    log.info("STEP 5: POST-LOAD VALIDATION")
    log.info("=" * 60)

    with engine.connect() as conn:
        # Check 1: Row count verification
        log.info("Running Check 1: Row count verification ...")
        for table, expected in expected_counts.items():
            result = conn.execute(text(f"SELECT COUNT(*) FROM public.{table}")).scalar()
            if result != expected:
                log.error(f"  [FAIL] '{table}': expected {expected}, found {result}.")
            else:
                log.info(f"  [PASS] '{table}' — {result} rows confirmed in database.")

        # Check 8: Referential integrity
        log.info("Running Check 8: Referential integrity ...")
        orphans = conn.execute(text("""
            SELECT DISTINCT wf.weather_code_id
            FROM   public.weather_forecast wf
            LEFT JOIN public.weather_code wc
                   ON wf.weather_code_id = wc.weather_code_id
            WHERE  wc.weather_code_id IS NULL
        """)).fetchall()

        if orphans:
            log.error(f"  [FAIL] Orphaned weather_code_ids: {[r[0] for r in orphans]}. "
                      f"Add these codes to data/weather_codes.csv.")
        else:
            log.info("  [PASS] Referential integrity — all weather_code_ids matched.")


# =============================================================================
# MAIN — ORCHESTRATES ALL PIPELINE STAGES
# =============================================================================
def main() -> None:
    """
    Run the complete ETL pipeline end to end.

    Order of execution:
        1. Extract  — fetch from Open-Meteo API
        2. Load weather code reference CSV
        3. Transform — clean, normalize, derive metrics
        4. Validate  — run quality checks
        5. Save CSV  — incremental upsert to daily CSV + weekly summary
        6. Load DB   — push to Supabase PostgreSQL
        7. Post-validate — confirm row counts and referential integrity
    """
    log.info("=" * 60)
    log.info("WEATHER-BASED DRIVING SAFETY DASHBOARD")
    log.info("ETL Pipeline — Natasha Mulenga")
    log.info("=" * 60)

    try:
        # Stage 1: Extract
        raw_df = extract_weather_data()

        # Stage 2: Load reference data
        codes_df = load_weather_codes(WEATHER_CODES_CSV)

        # Stage 3: Transform
        forecast_df = transform_weather_data(raw_df, codes_df)

        # Stage 4: Validate
        validate_transformed_data(forecast_df)

        # Stage 5: Save CSV outputs (incremental upsert)
        log.info("=" * 60)
        log.info("STEP 4: SAVE CSV OUTPUTS")
        log.info("=" * 60)
        final_df = incremental_upsert(forecast_df, WEATHER_FORECAST_CSV)
        final_df.to_csv(WEATHER_FORECAST_CSV, index=True)
        log.info(f"  Daily forecast saved to: {WEATHER_FORECAST_CSV}")

        weekly_df = build_weekly_summary(final_df)
        weekly_df.to_csv(WEEKLY_SUMMARY_CSV, index=True)
        log.info(f"  Weekly summary saved to: {WEEKLY_SUMMARY_CSV}")

        # Preview
        log.info("\nForecast preview (first 5 rows):")
        log.info(f"\n{forecast_df[['weather_code','weather_description','temperature_max','temperature_min','driving_risk_score','driving_risk_label']].head().to_string()}")

        # Stage 6: Load to PostgreSQL
        log.info("=" * 60)
        log.info("STEP 5: LOAD TO POSTGRESQL")
        log.info("=" * 60)

        engine = create_engine(get_database_url())
        log.info("  Database connection established.")

        weather_code_df     = build_weather_code_table(codes_df)
        weather_forecast_db = build_weather_forecast_table(forecast_df.reset_index())
        risk_level_df       = pd.DataFrame(RISK_LEVELS)
        driving_alert_df    = pd.DataFrame(DRIVING_ALERTS).drop(columns=["operator"])

        create_schema(engine)

        rows = {}
        rows["weather_code"] = write_table(weather_code_df, "weather_code", engine,
            {"weather_code_id": Integer(), "description": String()})

        rows["weather_forecast"] = write_table(weather_forecast_db, "weather_forecast", engine, {
            "forecast_date": Date(), "weather_code_id": Integer(),
            "temperature_max": Float(), "temperature_min": Float(),
            "avg_temp_f": Float(), "temp_range_f": Float(),
            "apparent_temperature": Float(), "sunrise": Time(), "sunset": Time(),
            "precipitation_sum": Float(), "precipitation_probability_max": Integer(),
            "has_precipitation": Boolean(), "precip_risk_category": String(),
            "wind_speed_max": Float(), "wind_risk_category": String(),
            "visibility": Float(), "visibility_risk_category": String(),
            "driving_risk_score": Float(), "driving_risk_label": String(),
        })

        rows["driving_risk_level"] = write_table(risk_level_df, "driving_risk_level", engine,
            {"risk_level_id": Integer(), "risk_name": String(),
             "description": String(), "color_code": String()})

        rows["driving_alert"] = write_table(driving_alert_df, "driving_alert", engine,
            {"alert_id": Integer(), "alert_name": String(), "alert_message": String(),
             "risk_level_id": Integer(), "weather_parameter": String(), "threshold_value": Float()})

        forecast_alert_df = calculate_forecast_alerts(engine)
        rows["forecast_alert"] = write_table(forecast_alert_df, "forecast_alert", engine,
            {"forecast_id": Integer(), "alert_id": Integer()})

        # Stage 7: Post-load validation
        validate_loaded_tables(engine, rows)

        log.info("=" * 60)
        log.info("ETL PIPELINE COMPLETE")
        log.info("=" * 60)

    except FileNotFoundError as e:
        log.error(f"File not found: {e}")
        sys.exit(1)
    except RuntimeError as e:
        log.error(f"Pipeline error: {e}")
        sys.exit(1)
    except Exception as e:
        log.error(f"Unexpected error: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()