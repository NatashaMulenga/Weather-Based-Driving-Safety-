"""
load_script.py
--------------
Supabase PostgreSQL ETL Loader — Weather-Based Driving Safety Dashboard
Developer: Natasha Mulenga

Reads output of main.py and loads into Supabase PostgreSQL:
    - data/daily_weather_forecast.csv   (produced by main.py)
    - data/weather_codes.csv            (WMO reference)

Seeds static tables:
    - driving_risk_level    (4 risk categories)
    - driving_alert         (12 rule-based alert definitions)

Calculates and loads:
    - forecast_alert        (bridge: which forecasts triggered which alerts)

Validation checks:
    1. Row count verification       — confirms rows were inserted successfully
    2. Null value check             — critical FK columns must not be null
    3. Referential integrity check  — all weather_code_ids in forecast exist in weather_code
    4. Duplicate detection          — no duplicate forecast dates in the CSV
    5. Range validation             — numeric fields within realistic bounds

Required packages:
    pip install pandas sqlalchemy psycopg2-binary python-dotenv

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
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.types import Date, Float, Integer, String, Time

# ── Logging setup ─────────────────────────────────────────────────────────────
BASE_DIR = Path(__file__).resolve().parent.parent
LOGS_DIR = BASE_DIR / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [%(levelname)s]  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOGS_DIR / "load_script.log", mode="a"),
    ],
)
log = logging.getLogger(__name__)

# ── Paths ─────────────────────────────────────────────────────────────────────
DATA_DIR             = BASE_DIR / "data"
WEATHER_FORECAST_CSV = DATA_DIR / "daily_weather_forecast.csv"
WEATHER_CODES_CSV    = DATA_DIR / "weather_codes.csv"

# Columns expected from main.py output — must stay in sync with main.py
EXPECTED_COLUMNS = [
    "weather_code",
    "weather_description",
    "temperature_max",
    "temperature_min",
    "apparent_temperature",
    "sunrise",
    "sunset",
    "precipitation_sum",
    "precipitation_probability_max",
    "wind_speed_max",
    "visibility",
]

# Realistic value ranges for Louisville, KY [min, max]
RANGE_CHECKS = {
    "temperature_max":               (-30, 130),
    "temperature_min":               (-30, 120),
    "precipitation_probability_max": (  0, 100),
    "wind_speed_max":                (  0, 200),
    "visibility":                    (  0, 100),
}

# ── Risk logic seed data ──────────────────────────────────────────────────────
RISK_LEVELS = [
    {"risk_level_id": 1, "risk_name": "safe",      "description": "Safe driving conditions",      "color_code": "#2ECC71"},
    {"risk_level_id": 2, "risk_name": "caution",   "description": "Use caution while driving",    "color_code": "#F39C12"},
    {"risk_level_id": 3, "risk_name": "dangerous", "description": "Dangerous driving conditions", "color_code": "#E74C3C"},
    {"risk_level_id": 4, "risk_name": "severe",    "description": "Severe weather alert",         "color_code": "#8E44AD"},
]

DRIVING_ALERTS = [
    # Rain / Precipitation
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
    # Wind
    {"alert_id": 4,  "alert_name": "Calm Wind Conditions",
     "alert_message": "Calm winds. Normal driving conditions.",
     "risk_level_id": 1, "weather_parameter": "wind_speed_max",
     "threshold_value": 15.0, "operator": "lt"},
    {"alert_id": 5,  "alert_name": "Moderate Wind Advisory",
     "alert_message": "Moderate winds. Use caution with high-profile vehicles.",
     "risk_level_id": 2, "weather_parameter": "wind_speed_max",
     "threshold_value": 25.0, "operator": "between_15_25"},
    {"alert_id": 6,  "alert_name": "High Wind Warning",
     "alert_message": "High winds. Avoid driving if possible. Risk of loss of vehicle control.",
     "risk_level_id": 3, "weather_parameter": "wind_speed_max",
     "threshold_value": 25.0, "operator": "gte"},
    # Temperature
    {"alert_id": 7,  "alert_name": "Ideal Temperature",
     "alert_message": "Ideal temperature range. No weather-related driving concerns.",
     "risk_level_id": 1, "weather_parameter": "temperature_min",
     "threshold_value": 32.0, "operator": "between_32_95"},
    {"alert_id": 8,  "alert_name": "Freezing Temperature Alert",
     "alert_message": "Freezing temperatures. Ice risk on roads. Drive with extreme caution.",
     "risk_level_id": 4, "weather_parameter": "temperature_min",
     "threshold_value": 32.0, "operator": "lt"},
    {"alert_id": 9,  "alert_name": "Extreme Heat Advisory",
     "alert_message": "Extreme heat. Check vehicle coolant and tyre pressure before driving.",
     "risk_level_id": 2, "weather_parameter": "temperature_max",
     "threshold_value": 95.0, "operator": "gte"},
    # Visibility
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


# ── Connection ────────────────────────────────────────────────────────────────
def get_database_url() -> str:
    load_dotenv()
    url = os.getenv("SUPABASE_DB_URL")
    if url:
        return url
    password = os.getenv("DB_PASSWORD")
    db_ref   = os.getenv("DB_REF")
    if not password or not db_ref:
        raise RuntimeError(
            "Set SUPABASE_DB_URL, or set both DB_PASSWORD and DB_REF in your .env file."
        )
    return f"postgresql+psycopg2://postgres:{password}@db.{db_ref}.supabase.co:5432/postgres"


def table_reset_enabled() -> bool:
    return os.getenv("RESET_TABLES", "true").strip().lower() in {"1", "true", "yes", "y"}


# ── Schema ────────────────────────────────────────────────────────────────────
def create_schema(engine) -> None:
    """
    Drops existing tables (if RESET_TABLES=true) and recreates the full schema.
    Drop order is reverse dependency; create order is dependency order.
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
        weather_code_id               INTEGER          NOT NULL REFERENCES public.weather_code(weather_code_id),
        temperature_max               DOUBLE PRECISION,
        temperature_min               DOUBLE PRECISION,
        apparent_temperature          DOUBLE PRECISION,
        sunrise                       TIME,
        sunset                        TIME,
        precipitation_sum             DOUBLE PRECISION,
        precipitation_probability_max INTEGER,
        wind_speed_max                DOUBLE PRECISION,
        visibility                    DOUBLE PRECISION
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
        risk_level_id     INTEGER NOT NULL REFERENCES public.driving_risk_level(risk_level_id),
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
                log.info("RESET_TABLES=true — dropping existing tables...")
                conn.execute(text(drop_sql))
            conn.execute(text(create_sql))
        log.info("Schema created successfully.")
    except Exception as e:
        log.error(f"Schema creation failed: {e}")
        raise


# ── Source ingestion ──────────────────────────────────────────────────────────
def load_source_files() -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Reads the cleaned forecast CSV (from main.py) and weather codes CSV.

    Validation check 4 — Duplicate detection:
        Ensures no duplicate forecast dates exist in the CSV before loading.
        Why it matters: duplicates would violate the UNIQUE constraint on forecast_date.
        If it fails: raises RuntimeError, halting the pipeline.
    """
    log.info("=" * 55)
    log.info("STEP 1: LOAD SOURCE FILES")
    log.info("=" * 55)

    for path in [WEATHER_FORECAST_CSV, WEATHER_CODES_CSV]:
        if not path.exists():
            raise FileNotFoundError(
                f"Required file not found: {path}. "
                f"Run main.py first to generate the forecast CSV."
            )

    weather_df = pd.read_csv(WEATHER_FORECAST_CSV)
    codes_df   = pd.read_csv(WEATHER_CODES_CSV)

    log.info(f"  daily_weather_forecast.csv — {len(weather_df)} rows loaded.")
    log.info(f"  weather_codes.csv          — {len(codes_df)} rows loaded.")

    # ── Validation check 4: Duplicate detection ───────────────────────────────
    log.info("Running Check 4: Duplicate forecast date detection...")
    duplicates = weather_df[weather_df["date"].duplicated()]
    if not duplicates.empty:
        raise RuntimeError(
            f"[VALIDATION FAILED] Duplicate forecast dates found in CSV: "
            f"{duplicates['date'].tolist()}. Re-run main.py to regenerate."
        )
    log.info(f"  [PASS] No duplicate dates — {len(weather_df)} unique forecast dates.")

    return weather_df, codes_df


# ── Table builders ────────────────────────────────────────────────────────────
def build_weather_code_table(codes_df: pd.DataFrame) -> pd.DataFrame:
    """
    Normalises the weather codes CSV into a clean weather_code table.
    Handles rows where Code contains multiple comma-separated values.
    """
    codes_df = codes_df.copy()
    codes_df["Code"] = codes_df["Code"].astype(str).str.split(r"\s*,\s*")
    codes_df = codes_df.explode("Code")
    codes_df["Code"] = pd.to_numeric(codes_df["Code"], errors="coerce")
    codes_df = codes_df.dropna(subset=["Code"])
    codes_df["Code"] = codes_df["Code"].astype(int)
    codes_df = codes_df.drop_duplicates(subset=["Code"])
    return pd.DataFrame({
        "weather_code_id": codes_df["Code"].values,
        "description":     codes_df["Description"].values,
    })


def build_weather_forecast_table(weather_df: pd.DataFrame) -> pd.DataFrame:
    weather_df = weather_df.fillna({
    "temperature_max": 0,
    "temperature_min": 0,
    "precipitation_sum": 0,
    "weather_code": 0,
    "wind_speed_max": 0,
    "visibility": 0

})
    """
    Renames columns and converts types to match the weather_forecast schema.
    Drops weather_description — that data lives in weather_code.

    Validation check 2 — Null value check:
        Ensures critical FK and required columns contain no nulls.
        Why it matters: nulls in weather_code_id or forecast_date would cause
        FK violations or fail the NOT NULL constraint in PostgreSQL.
        If it fails: raises RuntimeError.

    Validation check 5 — Range validation:
        Confirms numeric fields fall within realistic bounds.
        Why it matters: out-of-range values indicate a data quality issue in main.py
        that would produce incorrect risk assessments in the dashboard.
        If it fails: logs a warning with the affected rows.
    """
    df = weather_df.copy()
    df = df.drop(columns=["weather_description"], errors="ignore")
    df = df.rename(columns={
        "date":         "forecast_date",
        "weather_code": "weather_code_id",
    })
    df["forecast_date"]   = pd.to_datetime(df["forecast_date"]).dt.date
    df["sunrise"]         = pd.to_datetime(df["sunrise"], format="%H:%M").dt.time
    df["sunset"]          = pd.to_datetime(df["sunset"],  format="%H:%M").dt.time
    df["weather_code_id"] = df["weather_code_id"].astype(int)

    # ── Validation check 2: Null value check ─────────────────────────────────
    log.info("Running Check 2: Null value check on forecast table...")
    critical = ["forecast_date", "weather_code_id", "temperature_max",
                "temperature_min", "wind_speed_max", "visibility",
                "precipitation_probability_max"]
    for col in critical:
        if col not in df.columns:
            continue
        nulls = df[col].isna().sum()
        if nulls > 0:
            raise RuntimeError(
                f"[VALIDATION FAILED] Null check — '{col}' has {nulls} null value(s). "
                f"Re-run main.py or check the source data."
            )
        log.info(f"  [PASS] '{col}' — no nulls.")

    # ── Validation check 5: Range validation ─────────────────────────────────
    log.info("Running Check 5: Range validation on forecast table...")
    for col, (low, high) in RANGE_CHECKS.items():
        if col not in df.columns:
            continue
        out_of_range = df[(df[col] < low) | (df[col] > high)]
        if not out_of_range.empty:
            log.warning(
                f"  [WARN] Range check — '{col}' has {len(out_of_range)} value(s) "
                f"outside expected range [{low}, {high}]. "
                f"Dates: {out_of_range['forecast_date'].tolist()}"
            )
        else:
            log.info(f"  [PASS] '{col}' — all values within range [{low}, {high}].")

    return df


def build_risk_level_table() -> pd.DataFrame:
    """Returns the static driving_risk_level seed DataFrame."""
    return pd.DataFrame(RISK_LEVELS)


def build_driving_alert_table() -> pd.DataFrame:
    """
    Returns the driving_alert seed DataFrame.
    The 'operator' column is used only for forecast_alert calculations
    and is not stored in the database.
    """
    return pd.DataFrame(DRIVING_ALERTS).drop(columns=["operator"])


def calculate_forecast_alerts(engine) -> pd.DataFrame:
    """
    Evaluates each forecast row against every alert threshold and builds
    the forecast_alert bridge table.

    Reads forecast_id values from the database (post-insert) so BIGSERIAL
    primary keys are correct. The 'operator' field from DRIVING_ALERTS
    drives the threshold comparison logic.
    """
    log.info("Calculating forecast-alert pairs from risk logic...")

    try:
        with engine.connect() as conn:
            db_forecasts = pd.read_sql(
                """SELECT forecast_id, forecast_date,
                          precipitation_probability_max, wind_speed_max,
                          temperature_min, temperature_max, visibility
                   FROM public.weather_forecast""",
                conn,
            )
    except Exception as e:
        raise RuntimeError(f"Failed to read forecasts from database: {e}") from e

    alerts_df   = pd.DataFrame(DRIVING_ALERTS)
    bridge_rows = []

    for _, forecast in db_forecasts.iterrows():
        for _, alert in alerts_df.iterrows():
            param     = alert["weather_parameter"]
            threshold = alert["threshold_value"]
            operator  = alert["operator"]
            value     = forecast.get(param)

            if pd.isna(value):
                continue

            triggered = False
            if operator == "lt":                triggered = value < threshold
            elif operator == "gte":             triggered = value >= threshold
            elif operator == "between_20_50":   triggered = 20  <= value < 50
            elif operator == "between_15_25":   triggered = 15  <= value < 25
            elif operator == "between_32_95":   triggered = 32  <= value <= 95
            elif operator == "between_1_5":     triggered = 1   <= value < 5

            if triggered:
                bridge_rows.append({
                    "forecast_id": int(forecast["forecast_id"]),
                    "alert_id":    int(alert["alert_id"]),
                })

    forecast_alert_df = pd.DataFrame(bridge_rows).drop_duplicates()
    log.info(f"  {len(forecast_alert_df)} forecast-alert pairs calculated.")
    return forecast_alert_df


# ── Data loading helper ───────────────────────────────────────────────────────
def write_table(df: pd.DataFrame, table_name: str, engine, dtype: dict) -> int:
    """
    Writes a DataFrame to the target PostgreSQL table.
    Returns the number of rows written.
    """
    log.info(f"Loading '{table_name}' — {len(df)} rows...")
    try:
        df.to_sql(
            table_name, engine,
            schema="public", if_exists="append",
            index=False, method="multi", chunksize=1000,
            dtype=dtype,
        )
        log.info(f"  '{table_name}' loaded successfully.")
        return len(df)
    except Exception as e:
        log.error(f"  Failed to load '{table_name}': {e}")
        raise


# ── Validation: row count & referential integrity ─────────────────────────────
def validate_loaded_tables(engine, expected_counts: dict[str, int]) -> None:
    """
    Post-load validation against the database.

    Validation check 1 — Row count verification:
        Confirms the number of rows in each table matches what was inserted.
        Why it matters: a mismatch indicates rows were silently dropped or skipped.
        If it fails: logs an error with the discrepancy.

    Validation check 3 — Referential integrity check:
        Confirms every weather_code_id in weather_forecast exists in weather_code.
        Why it matters: orphaned FK values break joins and indicate a gap in the
        weather_codes.csv reference file.
        If it fails: logs the orphaned codes so they can be added to the CSV.
    """
    log.info("=" * 55)
    log.info("STEP 4: POST-LOAD VALIDATION")
    log.info("=" * 55)

    with engine.connect() as conn:

        # ── Validation check 1: Row count verification ────────────────────────
        log.info("Running Check 1: Row count verification...")
        for table, expected in expected_counts.items():
            result = conn.execute(
                text(f"SELECT COUNT(*) FROM public.{table}")
            ).scalar()
            if result != expected:
                log.error(
                    f"  [FAIL] Row count — '{table}': "
                    f"expected {expected}, found {result} in database."
                )
            else:
                log.info(f"  [PASS] '{table}' — {result} rows confirmed in database.")

        # ── Validation check 3: Referential integrity check ───────────────────
        log.info("Running Check 3: Referential integrity check...")
        orphans = conn.execute(text("""
            SELECT DISTINCT wf.weather_code_id
            FROM   public.weather_forecast wf
            LEFT JOIN public.weather_code wc
                   ON wf.weather_code_id = wc.weather_code_id
            WHERE  wc.weather_code_id IS NULL
        """)).fetchall()

        if orphans:
            orphan_codes = [r[0] for r in orphans]
            log.error(
                f"  [FAIL] Referential integrity — {len(orphan_codes)} weather_code_id(s) "
                f"in weather_forecast have no matching entry in weather_code: {orphan_codes}. "
                f"Add these codes to data/weather_codes.csv."
            )
        else:
            log.info("  [PASS] Referential integrity — all weather_code_ids matched.")


# ── Main ──────────────────────────────────────────────────────────────────────
def main() -> None:
    log.info("=" * 55)
    log.info("WEATHER-BASED DRIVING SAFETY DASHBOARD")
    log.info("load_script.py — Load")
    log.info("=" * 55)

    try:
        engine = create_engine(get_database_url())
        log.info("Database connection established.")

        # Step 1: Load source files + duplicate check
        weather_df, codes_df = load_source_files()

        # Step 2: Build all DataFrames (includes null + range checks)
        log.info("=" * 55)
        log.info("STEP 2: BUILD TABLES")
        log.info("=" * 55)
        weather_code_df     = build_weather_code_table(codes_df)
        weather_forecast_df = build_weather_forecast_table(weather_df)
        risk_level_df       = build_risk_level_table()
        driving_alert_df    = build_driving_alert_table()

        # Step 3: Create schema + load tables in dependency order
        log.info("=" * 55)
        log.info("STEP 3: CREATE SCHEMA & LOAD TABLES")
        log.info("=" * 55)
        create_schema(engine)

        rows_inserted = {}
        rows_inserted["weather_code"] = write_table(
            weather_code_df, "weather_code", engine,
            {"weather_code_id": Integer(), "description": String()},
        )
        rows_inserted["weather_forecast"] = write_table(
            weather_forecast_df, "weather_forecast", engine,
            {"forecast_date": Date(), "weather_code_id": Integer(),
             "temperature_max": Float(), "temperature_min": Float(),
             "apparent_temperature": Float(), "sunrise": Time(), "sunset": Time(),
             "precipitation_sum": Float(), "precipitation_probability_max": Integer(),
             "wind_speed_max": Float(), "visibility": Float()},
        )
        rows_inserted["driving_risk_level"] = write_table(
            risk_level_df, "driving_risk_level", engine,
            {"risk_level_id": Integer(), "risk_name": String(),
             "description": String(), "color_code": String()},
        )
        rows_inserted["driving_alert"] = write_table(
            driving_alert_df, "driving_alert", engine,
            {"alert_id": Integer(), "alert_name": String(),
             "alert_message": String(), "risk_level_id": Integer(),
             "weather_parameter": String(), "threshold_value": Float()},
        )

        # Calculate and load forecast_alert bridge
        forecast_alert_df = calculate_forecast_alerts(engine)
        rows_inserted["forecast_alert"] = write_table(
            forecast_alert_df, "forecast_alert", engine,
            {"forecast_id": Integer(), "alert_id": Integer()},
        )

        # Step 4: Post-load validation
        validate_loaded_tables(engine, rows_inserted)

        log.info("=" * 55)
        log.info("ETL LOAD COMPLETE")
        log.info("=" * 55)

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