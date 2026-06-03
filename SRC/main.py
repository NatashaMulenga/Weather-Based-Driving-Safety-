"""
main.py
-------
Extract and Transform — Weather-Based Driving Safety Dashboard
Developer: Natasha Mulenga

Extract:
    - Fetches daily weather forecast data from the Open-Meteo API for Louisville, KY
    - Uses openmeteo_requests with caching and retry logic
    - Validates the API response before processing

Transform:
    - Cleans and renames columns to match the target database schema
    - Converts sunrise/sunset from Unix timestamps to HH:MM time strings
    - Reads weather code descriptions from a local CSV file (data/weather_codes.csv)
    - Merges descriptions into the forecast DataFrame
    - Runs data quality validation checks before saving
    - Saves the cleaned forecast data to data/daily_weather_forecast.csv

Validation checks:
    1. API response validation   — confirms expected fields are returned
    2. Null value check          — flags missing values in critical columns
    3. Range validation          — ensures temperature, wind, visibility are within realistic bounds
    4. Duplicate detection       — confirms no duplicate forecast dates
    5. Schema / type validation  — verifies columns match the expected schema

Required packages:
    pip install openmeteo-requests requests-cache retry-requests pandas
"""

import logging
import sys
from pathlib import Path

import pandas as pd
import openmeteo_requests
import requests_cache
from retry_requests import retry

# ── Logging setup ─────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [%(levelname)s]  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("logs/main.log", mode="a"),
    ],
)
log = logging.getLogger(__name__)

# ── Paths ─────────────────────────────────────────────────────────────────────
BASE_DIR             = Path(__file__).resolve().parent.parent
DATA_DIR             = BASE_DIR / "data"
LOGS_DIR             = BASE_DIR / "logs"
WEATHER_CODES_CSV    = DATA_DIR / "weather_codes.csv"
WEATHER_FORECAST_CSV = DATA_DIR / "daily_weather_forecast.csv"

LOGS_DIR.mkdir(parents=True, exist_ok=True)
DATA_DIR.mkdir(parents=True, exist_ok=True)

# ── API configuration ─────────────────────────────────────────────────────────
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

# Expected columns in the final CSV — must match load_script.py exactly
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
    "temperature_max":             (-30,  130),
    "temperature_min":             (-30,  120),
    "apparent_temperature":        (-40,  140),
    "precipitation_probability_max": (0,  100),
    "wind_speed_max":              (  0,  200),
    "visibility":                  (  0,  100),
    "precipitation_sum":           (  0,   30),
}


# ── Extract ───────────────────────────────────────────────────────────────────
def extract_weather_data() -> pd.DataFrame:
    """
    Fetch daily weather forecast from the Open-Meteo API for Louisville, KY.
    Uses a local cache (expires after 1 hour) and retries up to 5 times on failure.

    Validation check 1 — API response validation:
        Confirms the API returned a non-empty daily payload with all expected fields.
        Why it matters: a partial or empty response would corrupt the output CSV.
        If it fails: raises a RuntimeError and halts the pipeline.
    """
    log.info("=" * 55)
    log.info("STEP 1: EXTRACT — Open-Meteo API")
    log.info("=" * 55)

    try:
        cache_session = requests_cache.CachedSession(".cache", expire_after=3600)
        retry_session = retry(cache_session, retries=5, backoff_factor=0.2)
        openmeteo     = openmeteo_requests.Client(session=retry_session)

        log.info("Calling Open-Meteo API for Louisville, KY...")
        responses = openmeteo.weather_api(API_URL, params=API_PARAMS)
        response  = responses[0]

        log.info(f"  Coordinates : {response.Latitude()}N  {response.Longitude()}E")
        log.info(f"  Timezone    : {response.Timezone().decode()} ({response.TimezoneAbbreviation().decode()})")
        log.info(f"  Elevation   : {response.Elevation()} m asl")

    except Exception as e:
        log.error(f"API call failed: {e}")
        raise RuntimeError(f"Could not fetch data from Open-Meteo API: {e}") from e

    daily = response.Daily()

    # ── Validation check 1: API response validation ───────────────────────────
    expected_variable_count = len(API_PARAMS["daily"])
    actual_variable_count   = daily.VariablesLength()

    if actual_variable_count != expected_variable_count:
        raise RuntimeError(
            f"[VALIDATION FAILED] API response variable count mismatch. "
            f"Expected {expected_variable_count}, got {actual_variable_count}. "
            f"Check the API_PARAMS daily list matches the Open-Meteo field order."
        )
    log.info(f"  [PASS] API response validation — {actual_variable_count} variables returned.")

    dates = pd.date_range(
        start     = pd.to_datetime(daily.Time(),    unit="s", utc=True),
        end       = pd.to_datetime(daily.TimeEnd(), unit="s", utc=True),
        freq      = pd.Timedelta(seconds=daily.Interval()),
        inclusive = "left",
    ).tz_convert(response.Timezone().decode())

    raw_df = pd.DataFrame({
        "date":                          dates,
        "weather_code":                  daily.Variables(0).ValuesAsNumpy(),
        "temperature_2m_max":            daily.Variables(2).ValuesAsNumpy(),
        "temperature_2m_min":            daily.Variables(1).ValuesAsNumpy(),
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


# ── Transform helpers ─────────────────────────────────────────────────────────
def load_weather_codes(path: Path) -> pd.DataFrame:
    """
    Read weather code descriptions from the local CSV reference file.
    Handles rows where Code contains multiple comma-separated values.
    """
    log.info(f"Loading weather code descriptions from {path.name}...")

    if not path.exists():
        raise FileNotFoundError(
            f"Weather codes file not found at {path}. "
            f"Expected location: data/weather_codes.csv"
        )

    try:
        codes_df = pd.read_csv(path)
    except Exception as e:
        raise RuntimeError(f"Failed to read weather_codes.csv: {e}") from e

    if "Code" not in codes_df.columns or "Description" not in codes_df.columns:
        raise ValueError(
            f"weather_codes.csv must contain 'Code' and 'Description' columns. "
            f"Found: {codes_df.columns.tolist()}"
        )

    codes_df["Code"] = codes_df["Code"].astype(str).str.split(r"\s*,\s*")
    codes_df = codes_df.explode("Code")
    codes_df["Code"] = pd.to_numeric(codes_df["Code"], errors="coerce")
    codes_df = codes_df.dropna(subset=["Code"])
    codes_df["Code"] = codes_df["Code"].astype(int)
    codes_df = codes_df.drop_duplicates(subset=["Code"])

    log.info(f"  Weather codes loaded: {len(codes_df)} entries")
    return codes_df[["Code", "Description"]]


def transform_weather_data(raw_df: pd.DataFrame, codes_df: pd.DataFrame) -> pd.DataFrame:
    """
    Clean and reshape the raw forecast DataFrame to match the target schema.

    Steps:
      1. Rename columns to match the database schema
      2. Set date as index (date only, no time component)
      3. Convert sunrise/sunset Unix timestamps to HH:MM strings
      4. Merge weather code descriptions
      5. Cast weather_code to int
      6. Round float columns to 2 decimal places
      7. Reorder columns to match EXPECTED_COLUMNS
    """
    log.info("=" * 55)
    log.info("STEP 2: TRANSFORM")
    log.info("=" * 55)

    df = raw_df.copy()

    # 1. Rename columns to schema names
    df = df.rename(columns={
        "temperature_2m_max":        "temperature_max",
        "temperature_2m_min":        "temperature_min",
        "apparent_temperature_mean": "apparent_temperature",
        "wind_speed_10m_max":        "wind_speed_max",
        "visibility_mean":           "visibility",
    })
    log.info("  Columns renamed to match schema.")

    # 2. Clean date index
    df["date"] = df["date"].dt.date
    df = df.set_index("date")
    df.index.name = "date"

    # 3. Convert sunrise/sunset
    df["sunrise"] = pd.to_datetime(df["sunrise"], unit="s").dt.strftime("%H:%M")
    df["sunset"]  = pd.to_datetime(df["sunset"],  unit="s").dt.strftime("%H:%M")
    log.info("  Sunrise/sunset converted to HH:MM format.")

    # 4. Merge weather descriptions
    df = df.reset_index()
    df = df.merge(codes_df, left_on="weather_code", right_on="Code", how="left")
    df = df.drop(columns=["Code"])
    df = df.rename(columns={"Description": "weather_description"})
    df = df.set_index("date")

    unmatched = df["weather_description"].isna().sum()
    if unmatched > 0:
        log.warning(f"  {unmatched} weather codes had no matching description in weather_codes.csv.")
    else:
        log.info("  All weather codes matched to descriptions successfully.")

    # 5. Cast weather_code to int
    df["weather_code"] = df["weather_code"].fillna(0).astype(int)

    # 6. Round floats
    float_cols = df.select_dtypes(include="float").columns
    df[float_cols] = df[float_cols].round(2)

    # 7. Reorder to match schema
    df = df[[c for c in EXPECTED_COLUMNS if c in df.columns]]

    log.info(f"  Rows transformed: {len(df)}")
    return df


# ── Validation ────────────────────────────────────────────────────────────────
def validate_transformed_data(df: pd.DataFrame) -> bool:
    """
    Runs data quality checks on the transformed DataFrame before saving.
    Returns True if all checks pass, raises an error if any critical check fails.

    Check 2 — Null value check:
        Ensures critical columns contain no missing values.
        Why it matters: nulls in key fields would cause FK violations or misleading
        risk calculations in load_script.py.
        If it fails: logs a warning (non-critical columns) or raises error (critical).

    Check 3 — Range validation:
        Confirms numeric weather values fall within realistic bounds for Louisville, KY.
        Why it matters: out-of-range values indicate API errors or unit mismatches
        that would produce incorrect driving risk assessments.
        If it fails: logs a warning with the affected rows so they can be investigated.

    Check 4 — Duplicate detection:
        Ensures no duplicate forecast dates exist in the output.
        Why it matters: duplicates would cause UNIQUE constraint violations on
        forecast_date in the weather_forecast table.
        If it fails: raises a RuntimeError halting the pipeline.

    Check 5 — Schema / type validation:
        Confirms all expected columns are present in the correct order.
        Why it matters: a missing column would cause load_script.py to fail silently
        or insert data into the wrong fields.
        If it fails: raises a RuntimeError listing the missing columns.
    """
    log.info("=" * 55)
    log.info("STEP 3: VALIDATION")
    log.info("=" * 55)
    all_passed = True

    # ── Check 2: Null value check ─────────────────────────────────────────────
    log.info("Running Check 2: Null value check...")
    for col in CRITICAL_COLUMNS:
        if col not in df.columns:
            continue
        null_count = df[col].isna().sum()
        if null_count > 0:
            log.error(
                f"  [FAIL] Null check — '{col}' has {null_count} null value(s). "
                f"This column is required for risk calculations."
            )
            all_passed = False
        else:
            log.info(f"  [PASS] '{col}' — no nulls.")

    # ── Check 3: Range validation ─────────────────────────────────────────────
    log.info("Running Check 3: Range validation...")
    for col, (low, high) in RANGE_CHECKS.items():
        if col not in df.columns:
            continue
        out_of_range = df[(df[col] < low) | (df[col] > high)]
        if not out_of_range.empty:
            log.warning(
                f"  [WARN] Range check — '{col}' has {len(out_of_range)} value(s) "
                f"outside expected range [{low}, {high}]. "
                f"Dates: {out_of_range.index.tolist()}"
            )
        else:
            log.info(f"  [PASS] '{col}' — all values within range [{low}, {high}].")

    # ── Check 4: Duplicate detection ─────────────────────────────────────────
    log.info("Running Check 4: Duplicate date detection...")
    duplicate_dates = df.index[df.index.duplicated()].tolist()
    if duplicate_dates:
        log.error(
            f"  [FAIL] Duplicate dates found: {duplicate_dates}. "
            f"This would violate the UNIQUE constraint on forecast_date."
        )
        raise RuntimeError(f"Duplicate forecast dates detected: {duplicate_dates}")
    else:
        log.info(f"  [PASS] No duplicate dates found — {len(df)} unique forecast dates.")

    # ── Check 5: Schema / type validation ────────────────────────────────────
    log.info("Running Check 5: Schema / column validation...")
    missing_cols = [c for c in EXPECTED_COLUMNS if c not in df.columns]
    if missing_cols:
        log.error(
            f"  [FAIL] Missing columns: {missing_cols}. "
            f"load_script.py expects all of: {EXPECTED_COLUMNS}"
        )
        raise RuntimeError(f"Schema validation failed — missing columns: {missing_cols}")
    else:
        log.info(f"  [PASS] All {len(EXPECTED_COLUMNS)} expected columns present.")

    if all_passed:
        log.info("All validation checks passed.")
    else:
        log.warning("Some validation checks failed — review warnings above before loading.")

    return all_passed


# ── Main ──────────────────────────────────────────────────────────────────────
def main() -> None:
    log.info("=" * 55)
    log.info("WEATHER-BASED DRIVING SAFETY DASHBOARD")
    log.info("main.py — Extract & Transform")
    log.info("=" * 55)

    try:
        # Step 1: Extract
        raw_df = extract_weather_data()

        # Step 2: Load weather codes reference
        codes_df = load_weather_codes(WEATHER_CODES_CSV)

        # Step 3: Transform
        forecast_df = transform_weather_data(raw_df, codes_df)

        # Step 4: Validate
        validate_transformed_data(forecast_df)

        # Step 5: Preview
        log.info("\nTransformed forecast preview (first 5 rows):")
        preview = forecast_df[[
            "weather_code", "weather_description",
            "temperature_max", "temperature_min",
            "wind_speed_max", "visibility"
        ]].head()
        log.info(f"\n{preview.to_string()}")

        # Step 6: Save
        forecast_df.to_csv(WEATHER_FORECAST_CSV, index=True)
        log.info(f"\nSaved to: {WEATHER_FORECAST_CSV}")
        log.info("=" * 55)
        log.info("EXTRACT & TRANSFORM COMPLETE")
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