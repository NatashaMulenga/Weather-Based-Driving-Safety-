"""
Weather-Based Driving Safety Dashboard
Author  : Natasha Mulenga
Source  : Open-Meteo API · Louisville, KY · PostgreSQL / Supabase
"""
 
# ─────────────────────────────────────────────
# 1.  IMPORTS
# ─────────────────────────────────────────────
import os
import traceback
import pandas as pd
from dotenv import load_dotenv
from pathlib import Path
 
# Search up the directory tree for etl/.env so the script works regardless
# of where it lives (SRC/, dashboard/, project root, etc.)
def _find_env():
    candidate = Path(__file__).resolve().parent
    for _ in range(5):
        target = candidate / "etl" / ".env"
        if target.exists():
            return target
        target = candidate / ".env"
        if target.exists():
            return target
        candidate = candidate.parent
    return None
 
_env_path = _find_env()
if _env_path:
    load_dotenv(_env_path, override=True)
else:
    import warnings
    warnings.warn("Could not find .env — database credentials not loaded.")
import plotly.graph_objects as go
import plotly.express as px
from dash import Dash, html, dcc, Input, Output, State, callback, dash_table
import dash_bootstrap_components as dbc
import psycopg2
from psycopg2.extras import RealDictCursor
from datetime import date, timedelta
 
# ─────────────────────────────────────────────
# 2.  DATABASE CONFIG
# ─────────────────────────────────────────────
DB_CONFIG = dict(
    host     = os.getenv("host",     ""),
    port     = int(os.getenv("port", "5432")),
    dbname   = os.getenv("dbname",   "postgres"),
    user     = os.getenv("user",     "postgres"),
    password = os.getenv("password", ""),
    sslmode  = os.getenv("sslmode",  "require"),
)
 
def _conn():
    return psycopg2.connect(**DB_CONFIG, cursor_factory=RealDictCursor)
 
def _qdf(sql, params=None):
    with _conn() as c:
        with c.cursor() as cur:
            cur.execute(sql, params)
            return pd.DataFrame(cur.fetchall())
 
def _cols(table):
    df = _qdf("SELECT column_name FROM information_schema.columns "
              "WHERE table_name=%s ORDER BY ordinal_position", (table,))
    return df["column_name"].tolist() if not df.empty else []
 
def _pick(candidates, available):
    av = {c.lower(): c for c in available}
    for c in candidates:
        if c.lower() in av:
            return av[c.lower()]
    return None
 
try:
    _WF            = _cols("weather_forecast")
    COL_TMAX       = _pick(["temperature_max"],                                  _WF) or "temperature_max"
    COL_TMIN       = _pick(["temperature_min"],                                  _WF) or "temperature_min"
    COL_APPARENT   = _pick(["apparent_temperature","apparent_temp"],              _WF) or "apparent_temperature"
    COL_PRECIP_SUM = _pick(["precipitation_sum","precip_sum"],                   _WF) or "precipitation_sum"
    COL_PRECIP_MAX = _pick(["precipitation_probability_max","precip_prob_max",
                             "precipitation_prob_max"],                           _WF) or "precipitation_probability_max"
    COL_WIND       = _pick(["wind_speed_max"],                                   _WF) or "wind_speed_max"
    COL_VIS        = _pick(["visibility"],                                       _WF) or "visibility"
    print("✓ DB connected — columns resolved")
except Exception as e:
    print(f"⚠  DB startup error: {e}")
    traceback.print_exc()
    COL_TMAX=COL_TMIN=COL_APPARENT=COL_PRECIP_SUM=COL_PRECIP_MAX=COL_WIND=COL_VIS=""
 
# ─────────────────────────────────────────────
# 3.  DATA LOADERS
# ─────────────────────────────────────────────
def load_forecasts():
    sql = f"""
        SELECT wf.forecast_id, wf.forecast_date,
               COALESCE(wc.description,'Unknown') AS weather_description,
               wf.{COL_TMAX}       AS temperature_max,
               wf.{COL_TMIN}       AS temperature_min,
               wf.{COL_APPARENT}   AS apparent_temp,
               wf.{COL_PRECIP_SUM} AS precip_sum,
               wf.{COL_PRECIP_MAX} AS precip_prob_max,
               wf.{COL_WIND}       AS wind_speed_max,
               wf.{COL_VIS}        AS visibility
        FROM weather_forecast wf
        LEFT JOIN weather_code wc ON wf.weather_code_id = wc.weather_code_id
        ORDER BY wf.forecast_date;
    """
    df = _qdf(sql)
    df["forecast_date"] = pd.to_datetime(df["forecast_date"])
    for c in ["temperature_max","temperature_min","apparent_temp",
              "precip_sum","precip_prob_max","wind_speed_max","visibility"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df
 
def load_alerts_summary():
    df = _qdf("""
        SELECT wf.forecast_date, drl.risk_name, drl.color_code,
               COUNT(fa.alert_id) AS alert_count,
               STRING_AGG(da.alert_name,', ') AS alert_names
        FROM forecast_alert fa
        JOIN weather_forecast   wf  ON fa.forecast_id   = wf.forecast_id
        JOIN driving_alert      da  ON fa.alert_id      = da.alert_id
        JOIN driving_risk_level drl ON da.risk_level_id = drl.risk_level_id
        GROUP BY wf.forecast_date, drl.risk_name, drl.color_code
        ORDER BY wf.forecast_date;
    """)
    if not df.empty:
        df["forecast_date"] = pd.to_datetime(df["forecast_date"])
        df["alert_count"]   = pd.to_numeric(df["alert_count"], errors="coerce")
    return df
 
def load_alert_definitions():
    return _qdf("""
        SELECT da.alert_id, da.alert_name, da.alert_message,
               da.weather_parameter, da.threshold_value,
               drl.risk_name, drl.color_code, drl.description AS risk_description
        FROM driving_alert da
        JOIN driving_risk_level drl ON da.risk_level_id = drl.risk_level_id
        ORDER BY drl.risk_level_id, da.alert_name;
    """)
 
def load_risk_counts():
    return _qdf("""
        SELECT drl.risk_level_id, drl.risk_name, drl.color_code,
               COUNT(DISTINCT wf.forecast_date) AS day_count
        FROM forecast_alert fa
        JOIN weather_forecast   wf  ON fa.forecast_id   = wf.forecast_id
        JOIN driving_alert      da  ON fa.alert_id      = da.alert_id
        JOIN driving_risk_level drl ON da.risk_level_id = drl.risk_level_id
        GROUP BY drl.risk_level_id, drl.risk_name, drl.color_code
        ORDER BY drl.risk_level_id;
    """)
 
def safe_load(fn):
    try:
        return fn()
    except Exception as e:
        print(f"[{fn.__name__}] ERROR: {e}")
        traceback.print_exc()
        return pd.DataFrame()
 
# ─────────────────────────────────────────────
# 4.  DESIGN TOKENS
# ─────────────────────────────────────────────
BG       = "#0f1117"
SURFACE  = "#1a1f2e"
SURF2    = "#141820"
BORDER   = "rgba(255,255,255,0.08)"
TEXT_PRI = "#e8eaf0"
TEXT_SEC = "#7a8299"
TEXT_HNT = "#4a5068"
ACCENT   = "#5c8ee0"
FONT     = "Inter, -apple-system, sans-serif"
MONO     = "'IBM Plex Mono', monospace"
 
RISK_COLORS = {
    "safe":      "#3caa6a",
    "caution":   "#e5941a",
    "dangerous": "#e05c5c",
    "severe":    "#9c7ce0",
}
RISK_BG = {
    "safe":      "rgba(60,170,106,0.08)",
    "caution":   "rgba(229,148,26,0.08)",
    "dangerous": "rgba(224,92,92,0.08)",
    "severe":    "rgba(156,124,224,0.08)",
}
RISK_ORDER = {"severe":0,"dangerous":1,"caution":2,"safe":3}
 
CARD = {
    "background":   SURFACE,
    "border":       f"1px solid {BORDER}",
    "borderRadius": "14px",
    "padding":      "20px 24px",
    "marginBottom": "14px",
}
 
# ─────────────────────────────────────────────
# 5.  LAYOUT HELPERS
# ─────────────────────────────────────────────
def _shared_axes():
    return dict(gridcolor=BORDER, gridwidth=1, showgrid=True, zeroline=False,
                tickfont=dict(color=TEXT_SEC, size=11), linecolor=BORDER)
 
def _base(title="", height=310):
    d = dict(
        paper_bgcolor=SURFACE, plot_bgcolor=SURF2,
        font=dict(color=TEXT_PRI, family=FONT, size=12),
        xaxis=_shared_axes(), yaxis=_shared_axes(),
        margin=dict(t=48 if title else 24, b=36, l=52, r=20),
        height=height,
        hovermode="x unified",
        hoverlabel=dict(bgcolor=SURFACE, bordercolor=BORDER,
                        font=dict(color=TEXT_PRI, size=12)),
    )
    if title:
        d["title"] = dict(text=title,
                          font=dict(size=13, color=TEXT_SEC, family=FONT),
                          x=0, xanchor="left", pad=dict(l=4, b=8))
    return d
 
def _hlegend():
    return dict(bgcolor="rgba(0,0,0,0)", bordercolor=BORDER,
                font=dict(size=11, color=TEXT_SEC), orientation="h", x=0, y=-0.22)
 
def _vlegend():
    return dict(bgcolor="rgba(0,0,0,0)", bordercolor=BORDER,
                font=dict(size=11, color=TEXT_SEC), orientation="v", x=1.02, y=0.5, xanchor="left")
 
# ─────────────────────────────────────────────
# 6.  FIGURE BUILDERS
# ─────────────────────────────────────────────
def fig_temperature(df):
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=pd.concat([df["forecast_date"], df["forecast_date"][::-1]]),
        y=pd.concat([df["temperature_max"], df["temperature_min"][::-1]]),
        fill="toself", fillcolor="rgba(92,142,224,0.07)",
        line=dict(color="rgba(0,0,0,0)"), showlegend=False, hoverinfo="skip",
    ))
    fig.add_trace(go.Scatter(x=df["forecast_date"], y=df["temperature_max"],
        name="Max °F", mode="lines+markers",
        line=dict(color="#e05c5c", width=2), marker=dict(size=4)))
    fig.add_trace(go.Scatter(x=df["forecast_date"], y=df["temperature_min"],
        name="Min °F", mode="lines+markers",
        line=dict(color="#5c8ee0", width=2), marker=dict(size=4)))
    fig.add_trace(go.Scatter(x=df["forecast_date"], y=df["apparent_temp"],
        name="Feels like", mode="lines",
        line=dict(color="#9c7ce0", width=1.5, dash="dot")))
    fig.add_hline(y=32, line=dict(color="#9c7ce0", width=1, dash="dash"),
                  annotation_text="32°F freeze risk",
                  annotation_font=dict(color="#9c7ce0", size=10),
                  annotation_position="bottom right")
    d = _base("Temperature trend (°F)")
    d["legend"] = _hlegend()
    fig.update_layout(d)
    return fig
 
def fig_precip_wind(df):
    fig = go.Figure()
    fig.add_trace(go.Bar(x=df["forecast_date"], y=df["precip_prob_max"],
        name="Rain prob (%)", yaxis="y",
        marker=dict(color=ACCENT, opacity=0.55, line=dict(width=0))))
    fig.add_trace(go.Scatter(x=df["forecast_date"], y=df["wind_speed_max"],
        name="Wind (mph)", mode="lines+markers", yaxis="y2",
        line=dict(color="#e0843c", width=2), marker=dict(size=4)))
    fig.add_hline(y=50, line=dict(color="#e05c5c", width=1, dash="dash"),
                  annotation_text="Heavy rain ≥ 50%",
                  annotation_font=dict(color="#e05c5c", size=10),
                  annotation_position="top right")
    d = _base("Precipitation & wind speed")
    d["legend"]  = _hlegend()
    d["yaxis"]   = dict(title=dict(text="Rain prob (%)", font=dict(color=TEXT_SEC, size=11)),
                        range=[0,110], gridcolor=BORDER,
                        tickfont=dict(color=TEXT_SEC, size=11), zeroline=False)
    d["yaxis2"]  = dict(title=dict(text="Wind (mph)", font=dict(color=TEXT_SEC, size=11)),
                        overlaying="y", side="right",
                        tickfont=dict(color=TEXT_SEC, size=11), showgrid=False, zeroline=False)
    fig.update_layout(d)
    return fig
 
def fig_risk_donut(risk_df):
    colors = [RISK_COLORS.get(r, "#6b7280") for r in risk_df["risk_name"]]
    fig = go.Figure(go.Pie(
        labels=risk_df["risk_name"].str.capitalize(), values=risk_df["day_count"],
        hole=0.62, marker=dict(colors=colors, line=dict(color=SURFACE, width=2)),
        textinfo="percent", textfont=dict(color=TEXT_PRI, size=11),
        hovertemplate="%{label}: %{value} days<extra></extra>"))
    d = _base("Risk level distribution")
    d["legend"]      = _vlegend()
    d["showlegend"]  = True
    fig.update_layout(d)
    return fig
 
def fig_alert_stacked(alerts_df):
    fig = go.Figure()
    for risk in ["safe","caution","dangerous","severe"]:
        sub = alerts_df[alerts_df["risk_name"] == risk]
        if sub.empty: continue
        fig.add_trace(go.Bar(x=sub["forecast_date"], y=sub["alert_count"],
            name=risk.capitalize(),
            marker=dict(color=RISK_COLORS.get(risk,"#6b7280"), opacity=0.85),
            hovertemplate="%{x|%b %d}: %{y} alerts<extra>"+risk+"</extra>"))
    d = _base("Daily alerts by risk level")
    d["barmode"] = "stack"
    d["bargap"]  = 0.25
    d["legend"]  = _hlegend()
    fig.update_layout(d)
    return fig
 
def fig_scatter(df):
    fig = px.scatter(df, x="wind_speed_max", y="precip_prob_max",
        color="visibility", size="precip_sum",
        hover_data={"forecast_date":True,"weather_description":True,
                    "wind_speed_max":":.1f","precip_prob_max":":.0f"},
        color_continuous_scale=[[0,"#e05c5c"],[0.5,"#e5941a"],[1,"#3caa6a"]],
        labels={"wind_speed_max":"Max wind (mph)","precip_prob_max":"Rain prob (%)",
                "visibility":"Visibility (mi)","precip_sum":"Precip (in)"})
    fig.update_traces(marker=dict(line=dict(color=SURFACE, width=0.5), opacity=0.85))
    d = _base("Wind vs rain  (size=precip, colour=visibility)")
    d["legend"] = _hlegend()
    fig.update_layout(d)
    return fig
 
def fig_visibility_gauge(val):
    bar_color = (RISK_COLORS["severe"]  if val < 1 else
                 RISK_COLORS["caution"] if val < 5 else RISK_COLORS["safe"])
    fig = go.Figure(go.Indicator(
        mode="gauge+number", value=val,
        number=dict(font=dict(color=TEXT_PRI, family=MONO, size=28), suffix=" mi"),
        title=dict(text="Visibility", font=dict(color=TEXT_SEC, size=12, family=FONT)),
        gauge=dict(
            axis=dict(range=[0,15], tickcolor=TEXT_HNT, tickfont=dict(color=TEXT_HNT, size=10)),
            bar=dict(color=bar_color, thickness=0.25),
            bgcolor=SURF2, borderwidth=1, bordercolor=BORDER,
            steps=[{"range":[0,1],  "color":"rgba(156,124,224,0.15)"},
                   {"range":[1,5],  "color":"rgba(229,148,26,0.10)"},
                   {"range":[5,15], "color":"rgba(60,170,106,0.08)"}],
            threshold=dict(line=dict(color="#e05c5c",width=2), thickness=0.8, value=1))))
    fig.update_layout(dict(paper_bgcolor=SURFACE, font_color=TEXT_PRI,
                           height=290, margin=dict(t=60,b=20,l=30,r=30)))
    return fig
 
def fig_focus_wind(df):
    fig = go.Figure(go.Bar(x=df["forecast_date"], y=df["wind_speed_max"],
        marker=dict(color="#e0843c", opacity=0.75), name="Wind (mph)"))
    fig.add_hline(y=25, line=dict(color="#e05c5c",width=1,dash="dash"),
                  annotation_text="Dangerous ≥ 25 mph",
                  annotation_font=dict(color="#e05c5c",size=10),
                  annotation_position="top right")
    d = _base("Max wind speed — full range")
    d["legend"] = _hlegend()
    fig.update_layout(d)
    return fig
 
def fig_focus_visibility(df):
    fig = go.Figure(go.Scatter(x=df["forecast_date"], y=df["visibility"],
        mode="lines+markers", name="Visibility (mi)",
        line=dict(color="#3caa6a", width=2), marker=dict(size=4),
        fill="tozeroy", fillcolor="rgba(60,170,106,0.07)"))
    fig.add_hline(y=1, line=dict(color="#9c7ce0",width=1,dash="dash"),
                  annotation_text="Severe < 1 mi",
                  annotation_font=dict(color="#9c7ce0",size=10),
                  annotation_position="top right")
    fig.add_hline(y=5, line=dict(color="#e5941a",width=1,dash="dot"),
                  annotation_text="Caution < 5 mi",
                  annotation_font=dict(color="#e5941a",size=10),
                  annotation_position="bottom right")
    d = _base("Visibility — full range")
    d["legend"] = _hlegend()
    fig.update_layout(d)
    return fig
 
EMPTY_FIG = go.Figure()
EMPTY_FIG.update_layout(dict(
    paper_bgcolor=SURFACE, plot_bgcolor=SURF2,
    font=dict(color=TEXT_SEC, family=FONT), height=310,
    margin=dict(t=20,b=20,l=20,r=20),
    annotations=[dict(text="No data for selected filters",
                      xref="paper", yref="paper", x=0.5, y=0.5,
                      showarrow=False, font=dict(size=13, color=TEXT_HNT))]))
 
# ─────────────────────────────────────────────
# 7.  RECOMMENDATIONS ENGINE
# ─────────────────────────────────────────────
PARAM_COL_MAP = {
    "wind_speed_max":           "wind_speed_max",
    "wind speed":               "wind_speed_max",
    "wind":                     "wind_speed_max",
    "precipitation_probability_max": "precip_prob_max",
    "precipitation probability":"precip_prob_max",
    "rain probability":         "precip_prob_max",
    "precip_prob_max":          "precip_prob_max",
    "visibility":               "visibility",
    "temperature_min":          "temperature_min",
    "temperature min":          "temperature_min",
    "apparent_temperature":     "apparent_temp",
    "precipitation_sum":        "precip_sum",
    "precipitation":            "precip_sum",
    "precipitation_sum":        "precip_sum",
}
 
def _check_threshold(param, threshold, row):
    col = PARAM_COL_MAP.get(str(param).lower().strip())
    if col is None or col not in row.index: return False
    val = row[col]
    if pd.isna(val): return False
    try: t = float(threshold)
    except (TypeError, ValueError): return False
    low_is_bad = col in ("visibility","temperature_min")
    return float(val) <= t if low_is_bad else float(val) >= t
 
def _cond_chip(label, value, color):
    return html.Div([
        html.Div(label, style={"fontSize":"10px","color":TEXT_HNT,"textTransform":"uppercase",
                               "letterSpacing":"0.07em","marginBottom":"3px"}),
        html.Div(value, style={"fontSize":"14px","fontWeight":"600","color":color,"fontFamily":MONO}),
    ], style={"background":SURF2,"border":f"1px solid {BORDER}","borderRadius":"8px",
               "padding":"8px 14px","minWidth":"90px"})
 
def _build_rec_single(forecast_row, alert_defs):
    """Recommendation panel for a single selected day."""
    if forecast_row is None or alert_defs.empty:
        return html.P("No forecast data available.", style={"color":TEXT_SEC,"fontSize":"13px"})
 
    triggered = []
    for _, rule in alert_defs.iterrows():
        if _check_threshold(rule["weather_parameter"], rule["threshold_value"], forecast_row):
            triggered.append(rule)
 
    triggered_df = pd.DataFrame(triggered)
    if not triggered_df.empty:
        triggered_df["_order"] = triggered_df["risk_name"].map(RISK_ORDER).fillna(9)
        triggered_df = triggered_df.sort_values("_order")
 
    if triggered_df.empty:
        overall_risk  = "safe"
        overall_label = "Safe to drive"
        overall_msg   = "Conditions look good. Drive normally and observe standard road rules."
    else:
        overall_risk  = triggered_df.iloc[0]["risk_name"]
        overall_label = {"safe":"Safe to drive","caution":"Drive with caution",
                         "dangerous":"Dangerous conditions","severe":"Severe — avoid travel"
                         }.get(overall_risk, overall_risk.capitalize())
        overall_msg   = triggered_df.iloc[0]["alert_message"]
 
    risk_color = RISK_COLORS.get(overall_risk, ACCENT)
    risk_bg    = RISK_BG.get(overall_risk, "rgba(92,142,224,0.08)")
 
    def _val(col, fmt="{:.1f}", suffix=""):
        v = forecast_row.get(col, None)
        if v is None or (isinstance(v, float) and pd.isna(v)): return "—"
        try: return fmt.format(float(v)) + suffix
        except: return str(v)
 
    banner = html.Div([
        html.Div([
            html.Span(overall_label, style={"fontSize":"18px","fontWeight":"600",
                                            "color":risk_color,"fontFamily":MONO}),
            html.Span(f"  ·  {overall_risk.upper()}",
                      style={"fontSize":"11px","color":risk_color,"letterSpacing":"0.1em",
                             "fontFamily":FONT,"opacity":"0.7"}),
        ]),
        html.P(overall_msg, style={"color":TEXT_PRI,"fontSize":"13px","margin":"8px 0 0","lineHeight":"1.6"}),
    ], style={"background":risk_bg,"border":f"1px solid {risk_color}",
               "borderRadius":"10px","padding":"14px 18px","marginBottom":"16px"})
 
    conditions = html.Div([
        _cond_chip("Max temp",   _val("temperature_max","{:.0f}","°F"),  "#e05c5c"),
        _cond_chip("Min temp",   _val("temperature_min","{:.0f}","°F"),  "#5c8ee0"),
        _cond_chip("Feels like", _val("apparent_temp",  "{:.0f}","°F"),  "#9c7ce0"),
        _cond_chip("Rain prob",  _val("precip_prob_max","{:.0f}","%"),   ACCENT),
        _cond_chip("Wind",       _val("wind_speed_max", "{:.1f}"," mph"),"#e0843c"),
        _cond_chip("Visibility", _val("visibility",     "{:.1f}"," mi"), "#3caa6a"),
        _cond_chip("Precip",     _val("precip_sum",     "{:.2f}"," in"), "#60b4e0"),
        _cond_chip("Conditions", str(forecast_row.get("weather_description","—")), TEXT_SEC),
    ], style={"display":"flex","flexWrap":"wrap","gap":"8px","marginBottom":"18px"})
 
    if triggered_df.empty:
        alerts_section = html.P("✓  No alert thresholds exceeded.",
                                style={"color":RISK_COLORS["safe"],"fontSize":"13px","fontFamily":MONO})
    else:
        cards = []
        for _, row in triggered_df.iterrows():
            rc = RISK_COLORS.get(row["risk_name"], TEXT_SEC)
            rb = RISK_BG.get(row["risk_name"], "transparent")
            cards.append(html.Div([
                html.Div([
                    html.Span(row["alert_name"], style={"fontWeight":"600","color":rc,"fontSize":"13px"}),
                    html.Span(f"  {row['risk_name'].upper()}",
                              style={"fontSize":"10px","color":rc,"opacity":"0.65",
                                     "letterSpacing":"0.08em","marginLeft":"8px"}),
                ]),
                html.P(row["alert_message"], style={"color":TEXT_SEC,"fontSize":"12px","margin":"4px 0 0"}),
                html.P(f"Parameter: {row['weather_parameter']}  ·  Threshold: {row['threshold_value']}",
                       style={"color":TEXT_HNT,"fontSize":"11px","margin":"4px 0 0","fontFamily":MONO}),
            ], style={"background":rb,"border":f"1px solid {rc}","borderRadius":"8px",
                       "padding":"10px 14px","marginBottom":"8px"}))
 
        alerts_section = html.Div([
            html.P(f"{len(triggered_df)} alert{'s' if len(triggered_df)>1 else ''} triggered",
                   style={"color":TEXT_SEC,"fontSize":"11px","textTransform":"uppercase",
                          "letterSpacing":"0.07em","margin":"0 0 10px","fontFamily":FONT}),
            *cards,
        ])
 
    return html.Div([banner, conditions, alerts_section])
 
 
def _build_rec_range(forecasts_df, alert_defs):
    """Recommendation panel summarising multiple days."""
    if forecasts_df.empty or alert_defs.empty:
        return html.P("No forecast data for selected range.", style={"color":TEXT_SEC,"fontSize":"13px"})
 
    # Evaluate each day
    day_results = []
    for _, row in forecasts_df.iterrows():
        triggered = [rule for _, rule in alert_defs.iterrows()
                     if _check_threshold(rule["weather_parameter"], rule["threshold_value"], row)]
        tdf = pd.DataFrame(triggered)
        if tdf.empty:
            worst = "safe"
        else:
            tdf["_o"] = tdf["risk_name"].map(RISK_ORDER).fillna(9)
            worst = tdf.sort_values("_o").iloc[0]["risk_name"]
        day_results.append({"date": row["forecast_date"], "risk": worst,
                             "triggered": tdf, "row": row})
 
    # Overall worst across range
    overall_worst = sorted(day_results, key=lambda x: RISK_ORDER.get(x["risk"], 9))[0]["risk"]
    overall_color = RISK_COLORS.get(overall_worst, ACCENT)
    overall_bg    = RISK_BG.get(overall_worst, "rgba(92,142,224,0.08)")
    n_days        = len(day_results)
    n_alerts      = sum(1 for d in day_results if d["risk"] != "safe")
 
    label_map = {"safe":"All clear for this period","caution":"Exercise caution",
                 "dangerous":"Dangerous conditions present","severe":"Severe risk — plan carefully"}
    overall_label = label_map.get(overall_worst, overall_worst.capitalize())
 
    # Summary banner
    banner = html.Div([
        html.Div([
            html.Span(overall_label, style={"fontSize":"16px","fontWeight":"600",
                                            "color":overall_color,"fontFamily":MONO}),
            html.Span(f"  ·  {n_days} day{'s' if n_days!=1 else ''}  ·  {n_alerts} with alerts",
                      style={"fontSize":"11px","color":TEXT_SEC,"marginLeft":"10px","fontFamily":FONT}),
        ]),
        html.P("Highest risk level across the selected date range is shown below. "
               "Review individual days for specific conditions.",
               style={"color":TEXT_PRI,"fontSize":"13px","margin":"6px 0 0","lineHeight":"1.5"}),
    ], style={"background":overall_bg,"border":f"1px solid {overall_color}",
               "borderRadius":"10px","padding":"14px 18px","marginBottom":"16px"})
 
    # Per-day row cards
    day_cards = []
    for d in day_results:
        rc  = RISK_COLORS.get(d["risk"], TEXT_SEC)
        rb  = RISK_BG.get(d["risk"], "transparent")
        row = d["row"]
        date_str = pd.Timestamp(d["date"]).strftime("%a, %b %d")
 
        def _v(col, fmt="{:.0f}", sfx=""):
            v = row.get(col)
            if v is None or pd.isna(v): return "—"
            try: return fmt.format(float(v)) + sfx
            except: return "—"
 
        n_triggered = len(d["triggered"])
        alert_names = ", ".join(d["triggered"]["alert_name"].tolist()) if n_triggered > 0 else "No alerts"
 
        day_cards.append(html.Div([
            html.Div([
                # Date + badge
                html.Div([
                    html.Span(date_str, style={"fontWeight":"600","color":TEXT_PRI,
                                               "fontSize":"13px","fontFamily":FONT}),
                    html.Span(d["risk"].upper(),
                              style={"fontSize":"10px","fontWeight":"600","color":rc,
                                     "background":rb,"border":f"1px solid {rc}",
                                     "borderRadius":"4px","padding":"2px 7px",
                                     "marginLeft":"10px","letterSpacing":"0.07em","fontFamily":MONO}),
                ], style={"display":"flex","alignItems":"center","marginBottom":"8px"}),
                # Condition chips row
                html.Div([
                    _cond_chip("High", _v("temperature_max","°F"),  "#e05c5c"),
                    _cond_chip("Rain", _v("precip_prob_max","{:.0f}","%"), ACCENT),
                    _cond_chip("Wind", _v("wind_speed_max","{:.0f}"," mph"),"#e0843c"),
                    _cond_chip("Vis",  _v("visibility",    "{:.1f}"," mi"), "#3caa6a"),
                ], style={"display":"flex","gap":"6px","flexWrap":"wrap","marginBottom":"6px"}),
                # Alert names
                html.P(alert_names,
                       style={"color": rc if n_triggered > 0 else TEXT_HNT,
                              "fontSize":"11px","margin":"0","fontFamily":FONT}),
            ]),
        ], style={"background":SURF2,"border":f"1px solid {rc if n_triggered>0 else BORDER}",
                   "borderRadius":"10px","padding":"12px 16px","marginBottom":"8px"}))
 
    return html.Div([banner, *day_cards])
 
 
# ─────────────────────────────────────────────
# 8.  KPI CARD
# ─────────────────────────────────────────────
def kpi_card(label, value, color=ACCENT, sub=""):
    return html.Div([
        html.P(label, style={"color":TEXT_SEC,"fontSize":"10px","textTransform":"uppercase",
                              "letterSpacing":"0.09em","margin":"0 0 6px","fontFamily":FONT}),
        html.Div(str(value), style={"color":color,"fontSize":"24px","fontWeight":"600",
                                     "fontFamily":MONO,"lineHeight":"1"}),
        html.P(sub, style={"color":TEXT_HNT,"fontSize":"10px","margin":"5px 0 0","fontFamily":FONT}),
    ], style={**CARD,"marginBottom":"0","padding":"16px 18px","borderRadius":"12px"})
 
# ─────────────────────────────────────────────
# 9.  APP
# ─────────────────────────────────────────────
app = Dash(__name__,
    external_stylesheets=[
        dbc.themes.BOOTSTRAP,
        "https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600&family=IBM+Plex+Mono:wght@400;500&display=swap",
    ],
    title="Driving Safety Dashboard",
    meta_tags=[{"name":"viewport","content":"width=device-width,initial-scale=1"}],
)
 
# ─────────────────────────────────────────────
# 10.  LAYOUT
# ─────────────────────────────────────────────
app.layout = html.Div(
    style={"backgroundColor":BG,"minHeight":"100vh","color":TEXT_PRI,"fontFamily":FONT},
    children=[
 
        # Header
        html.Div([
            html.Div([
                html.Span("🚗", style={"fontSize":"22px","marginRight":"12px"}),
                html.Div([
                    html.H1("Driving Safety Dashboard",
                            style={"margin":"0","fontSize":"17px","fontWeight":"600",
                                   "letterSpacing":"-0.01em","color":TEXT_PRI}),
                    html.P("Louisville, KY  ·  Open-Meteo API  ·  Live PostgreSQL",
                           style={"margin":"2px 0 0","fontSize":"11px","color":TEXT_SEC}),
                ]),
            ], style={"display":"flex","alignItems":"center"}),
            html.Div([
                html.Span("●", style={"color":"#3caa6a","fontSize":"9px","marginRight":"5px"}),
                html.Span("Live", style={"color":TEXT_SEC,"fontSize":"11px"}),
            ], style={"display":"flex","alignItems":"center"}),
        ], style={"background":SURFACE,"borderBottom":f"1px solid {BORDER}",
                  "padding":"16px 28px","display":"flex",
                  "justifyContent":"space-between","alignItems":"center"}),
 
        # Filter bar
        html.Div([
 
            # ── Mode toggle ──
            html.Div([
                html.Label("Filter mode", style={"color":TEXT_SEC,"fontSize":"10px","display":"block",
                                                  "marginBottom":"5px","textTransform":"uppercase","letterSpacing":"0.07em"}),
                dcc.RadioItems(
                    id="date-mode",
                    options=[{"label":" Single day", "value":"single"},
                             {"label":" Date range", "value":"range"}],
                    value="single",
                    inline=True,
                    inputStyle={"marginRight":"4px","accentColor":ACCENT},
                    labelStyle={"marginRight":"18px","fontSize":"13px","color":TEXT_PRI,"cursor":"pointer"},
                ),
            ], style={"marginRight":"24px"}),
 
            # ── Single date picker (shown when mode=single) ──
            html.Div(id="single-picker-wrap", children=[
                html.Label("Select date", style={"color":TEXT_SEC,"fontSize":"10px","display":"block",
                                                  "marginBottom":"5px","textTransform":"uppercase","letterSpacing":"0.07em"}),
                dcc.DatePickerSingle(
                    id="date-picker",
                    min_date_allowed=date.today()-timedelta(days=365),
                    max_date_allowed=date.today()+timedelta(days=16),
                    date=date.today(),
                    display_format="MMM DD YYYY",
                    placeholder="Pick a date",
                ),
            ], style={"marginRight":"24px"}),
 
            # ── Range picker (shown when mode=range) ──
            html.Div(id="range-picker-wrap", children=[
                html.Label("Date range", style={"color":TEXT_SEC,"fontSize":"10px","display":"block",
                                                 "marginBottom":"5px","textTransform":"uppercase","letterSpacing":"0.07em"}),
                dcc.DatePickerRange(
                    id="date-range",
                    min_date_allowed=date.today()-timedelta(days=365),
                    max_date_allowed=date.today()+timedelta(days=16),
                    start_date=date.today()-timedelta(days=1),
                    end_date=date.today()+timedelta(days=6),
                    display_format="MMM DD YYYY",
                ),
            ], style={"marginRight":"24px","display":"none"}),
 
            # ── Risk level filter ──
            html.Div([
                html.Label("Risk level", style={"color":TEXT_SEC,"fontSize":"10px","display":"block",
                                                 "marginBottom":"5px","textTransform":"uppercase","letterSpacing":"0.07em"}),
                dcc.Dropdown(id="risk-filter", clearable=False, value="all",
                    options=[{"label":"All levels","value":"all"},
                             {"label":"Safe","value":"safe"},
                             {"label":"Caution","value":"caution"},
                             {"label":"Dangerous","value":"dangerous"},
                             {"label":"Severe","value":"severe"}],
                    style={"width":"180px","backgroundColor":SURFACE,"color":BG}),
            ], style={"marginRight":"24px"}),
 
            # ── Chart focus ──
            html.Div([
                html.Label("Chart focus", style={"color":TEXT_SEC,"fontSize":"10px","display":"block",
                                                  "marginBottom":"5px","textTransform":"uppercase","letterSpacing":"0.07em"}),
                dcc.Dropdown(id="chart-focus", clearable=False, value="temperature",
                    options=[{"label":"Temperature","value":"temperature"},
                             {"label":"Precipitation","value":"precipitation"},
                             {"label":"Wind","value":"wind"},
                             {"label":"Visibility","value":"visibility"}],
                    style={"width":"175px","backgroundColor":SURFACE,"color":BG}),
            ]),
 
        ], style={"background":SURFACE,"padding":"12px 28px",
                  "borderBottom":f"1px solid {BORDER}",
                  "display":"flex","alignItems":"flex-end","flexWrap":"wrap","gap":"10px"}),
 
        # Main content
        html.Div(style={"padding":"22px 28px"}, children=[
 
            html.Div(id="error-banner", style={"display":"none"}, children=[
                html.Div(id="error-text", style={
                    "background":"#2a0a0a","border":f"1px solid {RISK_COLORS['dangerous']}",
                    "color":"#f4a5a5","borderRadius":"10px","padding":"12px 16px",
                    "fontSize":"12px","marginBottom":"16px","fontFamily":MONO}),
            ]),
 
            html.Div(id="kpi-row", style={
                "display":"grid","gridTemplateColumns":"repeat(auto-fit,minmax(148px,1fr))",
                "gap":"12px","marginBottom":"18px"}),
 
            html.Div([dcc.Graph(id="fig-focus", config={"displayModeBar":False})], style=CARD),
 
            dbc.Row([
                dbc.Col(html.Div([dcc.Graph(id="fig-temp",   config={"displayModeBar":False})], style=CARD), md=7),
                dbc.Col(html.Div([dcc.Graph(id="fig-precip", config={"displayModeBar":False})], style=CARD), md=5),
            ], className="g-3 mb-3"),
 
            dbc.Row([
                dbc.Col(html.Div([dcc.Graph(id="fig-donut",  config={"displayModeBar":False})], style=CARD), md=4),
                dbc.Col(html.Div([dcc.Graph(id="fig-alerts", config={"displayModeBar":False})], style=CARD), md=8),
            ], className="g-3 mb-3"),
 
            dbc.Row([
                dbc.Col(html.Div([dcc.Graph(id="fig-scatter", config={"displayModeBar":False})], style=CARD), md=8),
                dbc.Col(html.Div([dcc.Graph(id="fig-gauge",   config={"displayModeBar":False})], style=CARD), md=4),
            ], className="g-3 mb-3"),
 
            # Recommendations panel
            html.Div([
                html.H4("Driving recommendations", style={
                    "color":TEXT_SEC,"fontSize":"11px","fontWeight":"500",
                    "marginBottom":"14px","textTransform":"uppercase","letterSpacing":"0.08em"}),
                html.Div(id="recommendations"),
            ], style=CARD),
        ]),
 
        html.Div(
            "Open-Meteo API  ·  Louisville, KY (38.25°N 85.76°W)  ·  Natasha Mulenga  ·  v1.0",
            style={"textAlign":"center","color":TEXT_HNT,"fontSize":"10px",
                   "padding":"14px","borderTop":f"1px solid {BORDER}","fontFamily":FONT}),
    ],
)
 
# ─────────────────────────────────────────────
# 11.  TOGGLE PICKER VISIBILITY
# ─────────────────────────────────────────────
@callback(
    Output("single-picker-wrap", "style"),
    Output("range-picker-wrap",  "style"),
    Input("date-mode", "value"),
)
def toggle_pickers(mode):
    show = {"marginRight":"24px","display":"block"}
    hide = {"marginRight":"24px","display":"none"}
    if mode == "single":
        return show, hide
    return hide, show
 
# ─────────────────────────────────────────────
# 12.  MAIN CALLBACK
# ─────────────────────────────────────────────
@callback(
    Output("error-banner",   "style"),
    Output("error-text",     "children"),
    Output("kpi-row",        "children"),
    Output("fig-focus",      "figure"),
    Output("fig-temp",       "figure"),
    Output("fig-precip",     "figure"),
    Output("fig-donut",      "figure"),
    Output("fig-alerts",     "figure"),
    Output("fig-scatter",    "figure"),
    Output("fig-gauge",      "figure"),
    Output("recommendations","children"),
    Input("date-mode",    "value"),
    Input("date-picker",  "date"),
    Input("date-range",   "start_date"),
    Input("date-range",   "end_date"),
    Input("risk-filter",  "value"),
    Input("chart-focus",  "value"),
)
def update(date_mode, single_date, range_start, range_end, risk_filter, chart_focus):
    try:
        forecasts   = safe_load(load_forecasts)
        alerts_sum  = safe_load(load_alerts_summary)
        alert_defs  = safe_load(load_alert_definitions)
        risk_counts = safe_load(load_risk_counts)
 
        err_style = {"display":"none"}
        err_msg   = ""
        if forecasts.empty:
            err_style = {"display":"block"}
            err_msg   = "⚠  No forecast data — check DB connection and ETL pipeline."
 
        # ── Resolve date window ──────────────────────────────────────
        if date_mode == "single" and single_date and not forecasts.empty:
            sel      = pd.to_datetime(single_date).normalize()
            filt_df  = forecasts[forecasts["forecast_date"].dt.normalize() == sel]
            filt_alerts = alerts_sum[alerts_sum["forecast_date"].dt.normalize() == sel] \
                          if not alerts_sum.empty else pd.DataFrame()
            forecast_row = filt_df.iloc[0] if not filt_df.empty else None
            is_single    = True
            date_label   = pd.to_datetime(single_date).strftime("%b %d")
            sel_str      = pd.to_datetime(single_date).strftime("%Y-%m-%d")
 
        elif date_mode == "range" and range_start and range_end and not forecasts.empty:
            s, e     = pd.to_datetime(range_start), pd.to_datetime(range_end)
            filt_df  = forecasts[(forecasts["forecast_date"]>=s)&(forecasts["forecast_date"]<=e)]
            filt_alerts = alerts_sum[(alerts_sum["forecast_date"]>=s)&(alerts_sum["forecast_date"]<=e)] \
                          if not alerts_sum.empty else pd.DataFrame()
            forecast_row = None
            is_single    = False
            date_label   = f"{s.strftime('%b %d')} – {e.strftime('%b %d')}"
            sel_str      = None
 
        else:
            filt_df     = forecasts
            filt_alerts = alerts_sum
            forecast_row = forecasts.iloc[0] if not forecasts.empty else None
            is_single    = True
            date_label   = "All dates"
            sel_str      = None
 
        # ── KPIs ─────────────────────────────────────────────────────
        def _avg(col):
            if not filt_df.empty and col in filt_df.columns:
                v = filt_df[col].mean()
                return round(v, 1) if pd.notna(v) else "—"
            return "—"
 
        def _val_row(col, fmt="{:.0f}", sfx=""):
            if forecast_row is not None and col in forecast_row.index:
                v = forecast_row[col]
                if pd.notna(v):
                    try: return fmt.format(float(v)) + sfx
                    except: pass
            return "—"
 
        if is_single:
            tmax = _val_row("temperature_max", "{:.0f}", "°F")
            wind = _val_row("wind_speed_max",  "{:.1f}", " mph")
            rain = _val_row("precip_prob_max", "{:.0f}", "%")
            vis  = _val_row("visibility",      "{:.1f}", " mi")
            n_days_label = date_label
        else:
            n = len(filt_df)
            tmax = f"{_avg('temperature_max')}°F"
            wind = f"{_avg('wind_speed_max')} mph"
            rain = f"{_avg('precip_prob_max')}%"
            vis  = f"{_avg('visibility')} mi"
            n_days_label = f"{n} day{'s' if n!=1 else ''}"
 
        risk_order_map = {"severe":0,"dangerous":1,"caution":2,"safe":3}
        if not filt_alerts.empty:
            worst  = filt_alerts.sort_values("risk_name",
                         key=lambda s: s.map(risk_order_map).fillna(9))["risk_name"].iloc[0]
            wcolor = RISK_COLORS.get(worst, ACCENT)
        else:
            worst, wcolor = "safe", RISK_COLORS["safe"]
 
        kpis = [
            kpi_card("Period",      n_days_label,  ACCENT,    "selected"),
            kpi_card("High temp",   tmax,           "#e05c5c", "avg" if not is_single else "max"),
            kpi_card("Wind speed",  wind,           "#e0843c", "avg" if not is_single else "max"),
            kpi_card("Rain prob",   rain,           "#5c8ee0", "avg" if not is_single else "prob"),
            kpi_card("Visibility",  vis,            "#3caa6a", "avg" if not is_single else "mi"),
            kpi_card("Peak risk",   worst.capitalize(), wcolor,"highest"),
        ]
 
        # ── Charts ───────────────────────────────────────────────────
        # Charts always show the filtered window
        nf = filt_df if not filt_df.empty else pd.DataFrame()
 
        if chart_focus == "temperature":
            focus = fig_temperature(nf)       if not nf.empty else EMPTY_FIG
        elif chart_focus == "precipitation":
            focus = fig_precip_wind(nf)       if not nf.empty else EMPTY_FIG
        elif chart_focus == "wind":
            focus = fig_focus_wind(nf)        if not nf.empty else EMPTY_FIG
        else:
            focus = fig_focus_visibility(nf)  if not nf.empty else EMPTY_FIG
 
        # Mark selected single day with a vertical line
        if is_single and sel_str and not nf.empty:
            for fig in [focus]:
                fig.add_vline(x=sel_str, line=dict(color=ACCENT, width=1.5, dash="dot"),
                              annotation_text=date_label,
                              annotation_font=dict(color=ACCENT, size=10),
                              annotation_position="top left")
 
        f_temp    = fig_temperature(nf)           if not nf.empty else EMPTY_FIG
        f_precip  = fig_precip_wind(nf)           if not nf.empty else EMPTY_FIG
 
        # Donut and stacked alerts use filtered risk counts
        f_donut  = fig_risk_donut(risk_counts)    if not risk_counts.empty else EMPTY_FIG
        f_alerts = fig_alert_stacked(filt_alerts) if not filt_alerts.empty else EMPTY_FIG
 
        f_scatter = (fig_scatter(nf)
                     if not nf.empty and "precip_sum" in nf.columns and nf["precip_sum"].notna().any()
                     else EMPTY_FIG)
 
        # Gauge: selected day vis (single) or latest day vis (range)
        if not nf.empty and "visibility" in nf.columns and nf["visibility"].notna().any():
            if is_single and forecast_row is not None and pd.notna(forecast_row.get("visibility")):
                vis_val = float(forecast_row["visibility"])
            else:
                vis_val = float(nf["visibility"].dropna().iloc[-1])
        else:
            vis_val = 0.0
        f_gauge = fig_visibility_gauge(vis_val)
 
        # Mark selected day on sub-charts too
        if is_single and sel_str and not nf.empty:
            for fig in [f_temp, f_precip, f_alerts]:
                fig.add_vline(x=sel_str, line=dict(color=ACCENT, width=1.5, dash="dot"))
 
        # ── Recommendations ──────────────────────────────────────────
        if is_single:
            recs = _build_rec_single(forecast_row, alert_defs)
        else:
            recs = _build_rec_range(filt_df, alert_defs)
 
        return (err_style, err_msg, kpis,
                focus, f_temp, f_precip, f_donut, f_alerts, f_scatter, f_gauge, recs)
 
    except Exception as e:
        traceback.print_exc()
        msg = f"CALLBACK CRASH: {e}"
        return (
            {"display":"block"}, msg, [],
            EMPTY_FIG, EMPTY_FIG, EMPTY_FIG,
            EMPTY_FIG, EMPTY_FIG, EMPTY_FIG, EMPTY_FIG,
            html.P(msg, style={"color":"#f4a5a5","fontFamily":MONO}),
        )
 
# ─────────────────────────────────────────────
# 13.  RUN
# ─────────────────────────────────────────────
if __name__ == "__main__":
    app.run(debug=True, host="0.0.0.0", port=8051) 