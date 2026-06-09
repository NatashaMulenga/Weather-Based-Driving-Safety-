# Data Validation Documentation

**Project:** Weather-Based Driving Safety Dashboard — ETL Pipeline
**Developer:** Natasha Mulenga
**Course:** MSBA 698 · Week 3 — ETL Pipeline & Data Quality Engineering

---

## Overview

The pipeline runs **8 validation checks** across three stages: extraction, transformation, and post-load. Each check is designed to catch a specific class of data quality problem before it can corrupt downstream analytics or violate database constraints.

---

## Validation Stages

| Stage | When It Runs | Purpose |
|-------|-------------|---------|
| **Pre-transform** | After API call | Confirm the source data is complete |
| **Post-transform** | After transformation, before DB load | Confirm derived data is correct and clean |
| **Post-load** | After database insert | Confirm the database reflects what was inserted |

---

## Check 1 — API Response Validation

| Property | Detail |
|----------|--------|
| **Stage** | Extract (pre-transform) |
| **What it checks** | The number of variables returned by the Open-Meteo API matches the number requested |
| **Why it matters** | A partial API response would silently produce a DataFrame with missing columns, corrupting all downstream calculations |
| **On failure** | Raises `RuntimeError` — pipeline halts immediately |
| **Log output** | `[PASS] API validation — 10 variables returned.` |

```python
expected = len(API_PARAMS["daily"])   # 10
actual   = daily.VariablesLength()
if actual != expected:
    raise RuntimeError(f"Expected {expected}, got {actual}.")
```

---

## Check 2 — Null Value Check

| Property | Detail |
|----------|--------|
| **Stage** | Post-transform and load-time (runs twice) |
| **What it checks** | Critical columns contain no null values |
| **Critical columns** | `weather_code`, `temperature_max`, `temperature_min`, `precipitation_probability_max`, `wind_speed_max`, `visibility` |
| **Why it matters** | Nulls in these fields cause incorrect risk scores and foreign key violations in the database |
| **On failure** | Logs `[FAIL]` error — pipeline continues (nulls should have been filled during transform; persistent nulls are flagged for investigation) |
| **Log output** | `[PASS] 'temperature_max' — no nulls.` or `[FAIL] 'wind_speed_max' has 2 null value(s)` |

**Null filling strategy (applied during transform):**
- Forward-fill from the previous day's value (appropriate for gradual weather changes)
- Fall back to column median if forward-fill cannot resolve (e.g. nulls at the start of the series)

---

## Check 3 — Range Validation

| Property | Detail |
|----------|--------|
| **Stage** | Post-transform and load-time (runs twice) |
| **What it checks** | Numeric fields fall within realistic bounds for Louisville, KY |
| **On failure** | Logs `[WARN]` with affected dates — pipeline continues |
| **Log output** | `[PASS] 'wind_speed_max' — all values within range [0, 200].` or `[WARN] 'temperature_max' has 1 value(s) outside [-30, 130].` |

**Defined ranges:**

| Column | Min | Max | Rationale |
|--------|-----|-----|-----------|
| `temperature_max` | -30°F | 130°F | Historical extremes for Louisville, KY |
| `temperature_min` | -30°F | 120°F | Historical extremes for Louisville, KY |
| `apparent_temperature` | -40°F | 140°F | Wind chill / heat index extended range |
| `precipitation_probability_max` | 0% | 100% | Percentage must be 0–100 |
| `wind_speed_max` | 0 mph | 200 mph | Upper bound above any recorded tornado |
| `visibility` | 0 miles | 100 miles | Physical visibility range |
| `precipitation_sum` | 0 in | 30 in | Maximum plausible daily rainfall |

---

## Check 4 — Business Rule: temp_max ≥ temp_min

| Property | Detail |
|----------|--------|
| **Stage** | Post-transform |
| **What it checks** | Daily maximum temperature is not lower than daily minimum temperature |
| **Why it matters** | A violation indicates a transformation error or corrupted source data; any derived metric using both values would be meaningless |
| **On failure** | Raises `RuntimeError` — pipeline halts with affected dates listed |
| **Log output** | `[PASS] temp_max >= temp_min on all rows.` |

```python
invalid = df[df["temperature_max"] < df["temperature_min"]]
if not invalid.empty:
    raise RuntimeError(f"temp_max < temp_min on dates: {invalid.index.tolist()}")
```

---

## Check 5 — Duplicate Date Detection

| Property | Detail |
|----------|--------|
| **Stage** | Post-transform |
| **What it checks** | No duplicate forecast dates exist in the DataFrame |
| **Why it matters** | Duplicates violate the `UNIQUE` constraint on `forecast_date` in the database, causing the entire load to fail |
| **On failure** | Raises `RuntimeError` — pipeline halts with duplicate dates listed |
| **Log output** | `[PASS] No duplicate dates — 16 unique forecast dates.` |

```python
dupes = df.index[df.index.duplicated()].tolist()
if dupes:
    raise RuntimeError(f"Duplicate dates found: {dupes}")
```

---

## Check 6 — Schema / Column Validation

| Property | Detail |
|----------|--------|
| **Stage** | Post-transform |
| **What it checks** | All 19 expected columns are present in the transformed DataFrame |
| **Why it matters** | A missing column would cause a silent failure or incorrect data in the database load |
| **On failure** | Raises `RuntimeError` — pipeline halts with missing column names listed |
| **Log output** | `[PASS] All 19 expected columns present.` |

**Expected columns:**
`weather_code`, `weather_description`, `temperature_max`, `temperature_min`, `avg_temp_f`, `temp_range_f`, `apparent_temperature`, `sunrise`, `sunset`, `precipitation_sum`, `precipitation_probability_max`, `has_precipitation`, `precip_risk_category`, `wind_speed_max`, `wind_risk_category`, `visibility`, `visibility_risk_category`, `driving_risk_score`, `driving_risk_label`

---

## Check 7 — Row Count Verification

| Property | Detail |
|----------|--------|
| **Stage** | Post-load |
| **What it checks** | Row counts in each database table match the number of rows inserted |
| **Why it matters** | A mismatch indicates rows were silently dropped or skipped during the load |
| **On failure** | Logs `[FAIL]` with expected vs. actual counts — does not halt (allows investigation) |
| **Log output** | `[PASS] 'weather_forecast' — 16 rows confirmed in database.` |

**Tables verified:**
- `weather_code`
- `weather_forecast`
- `driving_risk_level`
- `driving_alert`
- `forecast_alert`

---

## Check 8 — Referential Integrity

| Property | Detail |
|----------|--------|
| **Stage** | Post-load |
| **What it checks** | Every `weather_code_id` in `weather_forecast` exists in the `weather_code` table |
| **Why it matters** | Orphaned foreign keys break joins in BI dashboards and indicate a gap in `weather_codes.csv` |
| **On failure** | Logs `[FAIL]` with orphaned code IDs and instructs user to add them to `weather_codes.csv` |
| **Log output** | `[PASS] Referential integrity — all weather_code_ids matched.` |

```sql
SELECT DISTINCT wf.weather_code_id
FROM   public.weather_forecast wf
LEFT JOIN public.weather_code wc ON wf.weather_code_id = wc.weather_code_id
WHERE  wc.weather_code_id IS NULL
```

---

## Validation Summary Table

| # | Check | Stage | Failure Behaviour |
|---|-------|-------|-------------------|
| 1 | API response validation | Extract | Halt (RuntimeError) |
| 2 | Null value check | Post-transform + Load-time | Log error, continue |
| 3 | Range validation | Post-transform + Load-time | Log warning, continue |
| 4 | Business rule (temp_max ≥ temp_min) | Post-transform | Halt (RuntimeError) |
| 5 | Duplicate date detection | Post-transform | Halt (RuntimeError) |
| 6 | Schema / column validation | Post-transform | Halt (RuntimeError) |
| 7 | Row count verification | Post-load | Log error, continue |
| 8 | Referential integrity | Post-load | Log error, continue |
