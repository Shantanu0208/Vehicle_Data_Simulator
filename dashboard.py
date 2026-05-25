"""
Mini Big Loop — Live Telemetry Dashboard
Architecture: [Kafka Topic] → [Consumer Thread] → [Streamlit UI]
"""

import os
import json
import time
import threading
import base64
from pathlib import Path
from collections import deque

from dotenv import load_dotenv
load_dotenv()

import streamlit as st
import pandas as pd
import plotly.graph_objects as go

try:
    from kafka import KafkaConsumer
    from kafka.errors import NoBrokersAvailable, KafkaError
except ImportError:
    st.error("kafka-python not installed. Run: pip install kafka-python")
    st.stop()

Groq = None
_groq_available = False
try:
    from groq import Groq  # type: ignore[assignment]
    _groq_available = True
except ImportError:
    pass

# ── Configuration ──────────────────────────────────────────────────────────────
KAFKA_BROKER         = "localhost:9092"
TOPIC                = "vehicle-telemetry"
CONSUMER_GROUP       = "bigloop-dashboard-v1"
WINDOW_SIZE          = 100
SESSION_LIMIT        = 100
REFRESH_INTERVAL_MS  = 1000
GROQ_API_KEY         = os.environ.get("GROQ_API_KEY", "")
GROQ_MODEL           = "llama-3.3-70b-versatile"
INSIGHT_INTERVAL_SEC = 30


# ── Analytics ──────────────────────────────────────────────────────────────────
def classify_fahrstil(df: pd.DataFrame):
    if len(df) < 10:
        return None
    avg = df["speed_kmh"].mean()
    std = df["speed_kmh"].std()
    if avg < 75 or (avg < 85 and std < 12):
        return ("ECO", "#00cc66", "Energieeffizienter Fahrstil — niedrige Geschwindigkeit, gleichmäßige Fahrweise")
    elif avg > 105 or std > 22:
        return ("SPORT", "#BB0A21", "Dynamischer Fahrstil — hohe Geschwindigkeit, starke Beschleunigungswechsel")
    else:
        return ("NORMAL", "#ffaa33", "Ausgeglichener Fahrstil — moderate Geschwindigkeit, gleichmäßige Fahrweise")


def compute_risikowert(df: pd.DataFrame) -> int:
    if len(df) < 15:
        return 0
    speed_z     = abs((df["speed_kmh"].iloc[-1] - df["speed_kmh"].mean()) / max(df["speed_kmh"].std(), 0.01))
    temp_z      = abs((df["temperature_celsius"].iloc[-1] - df["temperature_celsius"].mean()) / max(df["temperature_celsius"].std(), 0.01))
    avg_drain   = (df["battery_percent"].iloc[0] - df["battery_percent"].iloc[-1]) / len(df)
    rec_drain   = (df["battery_percent"].iloc[-6] - df["battery_percent"].iloc[-1]) / 5 if len(df) >= 6 else avg_drain
    drain_ratio = rec_drain / max(avg_drain, 0.001)
    expected_temp = 25 + (df["speed_kmh"].iloc[-1] / 200) * 45
    temp_delta  = max(0, df["temperature_celsius"].iloc[-1] - expected_temp)
    score = speed_z * 15 + temp_z * 20 + max(0, drain_ratio - 1) * 20 + temp_delta * 1.5
    return min(100, round(score))


def detect_anomalies(df: pd.DataFrame) -> list:
    alerts = []
    if len(df) < 15:
        return alerts
    for col, label, unit in [
        ("speed_kmh", "Geschwindigkeit", "km/h"),
        ("temperature_celsius", "Temperatur", "°C"),
    ]:
        mean, std = df[col].mean(), df[col].std()
        if std < 0.01:
            continue
        z = (df[col].iloc[-1] - mean) / std
        if abs(z) > 2.5:
            alerts.append({
                "metric": label,
                "value":  f"{df[col].iloc[-1]:.1f} {unit}",
                "detail": f"Z-Score {z:+.1f} — {'über' if z > 0 else 'unter'} dem Normalbereich",
            })
    if len(df) >= 10:
        avg_drain = (df["battery_percent"].iloc[0] - df["battery_percent"].iloc[-1]) / len(df)
        rec_drain = (df["battery_percent"].iloc[-6] - df["battery_percent"].iloc[-1]) / 5
        if avg_drain > 0 and rec_drain > avg_drain * 2.0:
            alerts.append({
                "metric": "Batterie-Entlade-Spike",
                "value":  f"{rec_drain * 60:.3f} %/min",
                "detail": f"Aktuelle Entladerate ist {rec_drain / avg_drain:.1f}× des Sitzungsdurchschnitts",
            })
    expected_temp = 25 + (df["speed_kmh"].iloc[-1] / 200) * 45
    actual_temp   = df["temperature_celsius"].iloc[-1]
    if actual_temp > expected_temp + 12:
        alerts.append({
            "metric": "Thermische Anomalie",
            "value":  f"{actual_temp:.1f} °C",
            "detail": f"{actual_temp - expected_temp:.1f}°C über dem Erwartungswert für aktuelle Geschwindigkeit",
        })
    return alerts


def compute_predictions(df: pd.DataFrame):
    if len(df) < 10:
        return None
    time_span = (df["timestamp"].iloc[-1] - df["timestamp"].iloc[0]).total_seconds()
    bat_used  = df["battery_percent"].iloc[0] - df["battery_percent"].iloc[-1]
    dist_km   = df["odometer_km"].iloc[-1] - df["odometer_km"].iloc[0]
    if time_span <= 0 or bat_used <= 0:
        return None
    drain_per_sec = bat_used / time_span
    current_bat   = df["battery_percent"].iloc[-1]
    km_per_pct    = dist_km / bat_used if bat_used > 0 else 0
    return {
        "range_km":       round(km_per_pct * current_bat, 1),
        "mins_to_20":     round((current_bat - 20) / drain_per_sec / 60, 1) if current_bat > 20 else 0,
        "drain_per_hour": round(drain_per_sec * 3600, 3),
        "km_per_pct":     round(km_per_pct, 2),
    }


# ── LLM threads ────────────────────────────────────────────────────────────────
def _fetch_insight_thread(df_snapshot: pd.DataFrame) -> None:
    try:
        bat_used  = df_snapshot["battery_percent"].iloc[0] - df_snapshot["battery_percent"].iloc[-1]
        time_span = (df_snapshot["timestamp"].iloc[-1] - df_snapshot["timestamp"].iloc[0]).total_seconds()
        drain_phr = (bat_used / time_span * 3600) if time_span > 0 else 0
        expected_temp = 25 + (df_snapshot["speed_kmh"].iloc[-1] / 200) * 45
        prompt = f"""Du bist ein Fahrzeugdaten-Ingenieur und analysierst Echtzeit-EV-Telemetrie im FleetStream Flottenüberwachungssystem.

Telemetrie-Zusammenfassung (letzte {len(df_snapshot)} Sekunden):
- Geschwindigkeit: Ø {df_snapshot['speed_kmh'].mean():.1f} km/h, aktuell {df_snapshot['speed_kmh'].iloc[-1]:.1f} km/h, max {df_snapshot['speed_kmh'].max():.1f} km/h
- Batterie: {df_snapshot['battery_percent'].iloc[-1]:.2f}% verbleibend, Entladerate {drain_phr:.3f}%/Std.
- Temperatur: aktuell {df_snapshot['temperature_celsius'].iloc[-1]:.1f}°C, Ø {df_snapshot['temperature_celsius'].mean():.1f}°C (erwartet {expected_temp:.1f}°C bei aktueller Geschwindigkeit)
- Kilometerstand: {df_snapshot['odometer_km'].iloc[-1]:.3f} km diese Sitzung

Gib genau 3 kurze Ingenieur-Erkenntnisse (je 1-2 Sätze) auf Deutsch. Sei spezifisch mit Zahlen. Fokus auf Batterieeffizienz, Thermoverhalten und Fahrmuster. Verwende nummerierte Liste 1. 2. 3."""
        assert Groq is not None
        client = Groq(api_key=GROQ_API_KEY)
        resp   = client.chat.completions.create(
            model=GROQ_MODEL,
            messages=[{"role": "user", "content": prompt}],
            max_tokens=220, temperature=0.4,
        )
        _state["last_insight"]      = (resp.choices[0].message.content or "").strip()
        _state["last_insight_time"] = time.time()
    except Exception as e:
        _state["last_insight"] = f"Insight unavailable: {e}"
    finally:
        _state["insight_loading"] = False


def _fetch_summary_thread(df_snapshot: pd.DataFrame) -> None:
    try:
        bat_used  = df_snapshot["battery_percent"].iloc[0] - df_snapshot["battery_percent"].iloc[-1]
        time_span = (df_snapshot["timestamp"].iloc[-1] - df_snapshot["timestamp"].iloc[0]).total_seconds()
        drain_phr = (bat_used / time_span * 3600) if time_span > 0 else 0
        dist_km   = df_snapshot["odometer_km"].iloc[-1] - df_snapshot["odometer_km"].iloc[0]
        km_per_pct = dist_km / bat_used if bat_used > 0 else 0
        prompt = f"""Du bist ein leitender Fahrzeugdaten-Ingenieur und Teil des FleetStream Flottenintelligenz-Teams. Du hast eine vollständige Telemetrie-Sitzung mit 100 Messungen abgeschlossen.

SITZUNGSBERICHT — EV-001
Dauer: {time_span:.0f} Sekunden | Messungen: {len(df_snapshot)}

GESCHWINDIGKEIT: Ø {df_snapshot['speed_kmh'].mean():.1f} km/h | max {df_snapshot['speed_kmh'].max():.1f} km/h | Std {df_snapshot['speed_kmh'].std():.1f} km/h
BATTERIE:        {df_snapshot['battery_percent'].iloc[0]:.2f}% → {df_snapshot['battery_percent'].iloc[-1]:.2f}% | verbraucht {bat_used:.3f}% | Entladerate {drain_phr:.4f}%/Std.
TEMPERATUR:      Ø {df_snapshot['temperature_celsius'].mean():.1f}°C | max {df_snapshot['temperature_celsius'].max():.1f}°C
DISTANZ:         {dist_km:.3f} km | Effizienz {km_per_pct:.2f} km pro 1% Batterie
REICHWEITE:      ca. {km_per_pct * df_snapshot['battery_percent'].iloc[-1]:.1f} km verbleibend

Schreibe einen professionellen Flottenintelligenz-Bericht auf Deutsch mit 4-5 Sätzen. Behandle: Gesamtbewertung des Fahrprofils, Batteriezustand und Effizienz, thermische Performance, projizierte Gesamtreichweite und eine konkrete Ingenieur-Empfehlung für Fahrer oder Flottenmanager. Verwende präzise Zahlen. Schreibe im Stil eines Flottenintelligenz-Berichts — selbstbewusst, prägnant, technisch."""
        assert Groq is not None
        client = Groq(api_key=GROQ_API_KEY)
        resp   = client.chat.completions.create(
            model=GROQ_MODEL,
            messages=[{"role": "user", "content": prompt}],
            max_tokens=320, temperature=0.3,
        )
        _state["session_summary"] = (resp.choices[0].message.content or "").strip()
    except Exception as e:
        _state["session_summary"] = f"Summary generation failed: {e}"
    finally:
        _state["summary_loading"] = False


# ── Shared state ───────────────────────────────────────────────────────────────
@st.cache_resource
def get_state():
    return {
        "lock":             threading.Lock(),
        "readings":         deque(maxlen=WINDOW_SIZE),
        "msg_count":        0,
        "kafka_status":     "Connecting...",
        "last_error":       "",
        "thread_started":   False,
        "last_insight":     "First insight generates after 30 seconds of data...",
        "last_insight_time": 0.0,
        "insight_loading":  False,
        "session_complete": False,
        "session_summary":  "Generating session report...",
        "summary_loading":  False,
    }

_state = get_state()


def reset_session() -> None:
    with _state["lock"]:
        _state["readings"].clear()
        _state["msg_count"]        = 0
        _state["kafka_status"]     = "Connecting..."
        _state["last_error"]       = ""
        _state["thread_started"]   = False
        _state["last_insight"]     = "First insight generates after 30 seconds of data..."
        _state["last_insight_time"] = 0.0
        _state["insight_loading"]  = False
        _state["session_complete"] = False
        _state["session_summary"]  = "Generating session report..."
        _state["summary_loading"]  = False


# Auto-reset on every fresh page load (st.session_state clears on browser refresh,
# @st.cache_resource does not — this bridges the gap)
if "page_initialized" not in st.session_state:
    st.session_state.page_initialized = True
    reset_session()


def kafka_consumer_thread():
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=[KAFKA_BROKER],
            group_id=None,          # anonymous = always starts from latest offset
            auto_offset_reset="latest",
            enable_auto_commit=False,
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            consumer_timeout_ms=2000,
        )
        _state["kafka_status"] = "Connected"
    except NoBrokersAvailable:
        _state["kafka_status"] = "ERROR: Kafka broker not reachable at localhost:9092"
        _state["last_error"] = "Start Kafka with: docker-compose up -d"
        return
    except Exception as e:
        _state["kafka_status"] = f"ERROR: {type(e).__name__}"
        _state["last_error"] = str(e)
        return

    while True:
        try:
            for msg in consumer:
                with _state["lock"]:
                    _state["readings"].append(msg.value)
                    _state["msg_count"] += 1
                    current_count = _state["msg_count"]
                _state["kafka_status"] = "LIVE"

                if current_count >= SESSION_LIMIT and not _state["session_complete"]:
                    _state["session_complete"] = True
                    _state["summary_loading"]  = True
                    with _state["lock"]:
                        df_final = pd.DataFrame(list(_state["readings"]))
                    df_final["timestamp"] = pd.to_datetime(df_final["timestamp"])
                    threading.Thread(
                        target=_fetch_summary_thread,
                        args=(df_final,), daemon=True,
                    ).start()
                    consumer.close()
                    return
        except KafkaError as e:
            _state["kafka_status"] = f"Reconnecting... ({type(e).__name__})"
            time.sleep(3)
        except Exception:
            time.sleep(3)


if not _state["thread_started"]:
    _state["thread_started"] = True
    threading.Thread(target=kafka_consumer_thread, daemon=True).start()


# ── Page config ────────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="FleetStream — Live Telemetrie",
    page_icon="🔴",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Load R8 background image ───────────────────────────────────────────────────
_r8_path = Path(__file__).parent / "r8.jpg"
_r8_b64 = base64.b64encode(_r8_path.read_bytes()).decode() if _r8_path.exists() else ""
_r8_uri = f"data:image/jpeg;base64,{_r8_b64}" if _r8_b64 else ""

# ── CSS ────────────────────────────────────────────────────────────────────────
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Rajdhani:wght@400;500;600;700&family=Share+Tech+Mono&display=swap');

html, body, [class*="css"], .stApp {
    background-color: #060606 !important;
    background-image:
        radial-gradient(ellipse 120% 60% at 50% -5%, rgba(187,10,33,0.18) 0%, transparent 65%),
        repeating-linear-gradient(45deg,  rgba(255,255,255,0.013) 0, rgba(255,255,255,0.013) 1px, transparent 1px, transparent 9px),
        repeating-linear-gradient(-45deg, rgba(255,255,255,0.013) 0, rgba(255,255,255,0.013) 1px, transparent 1px, transparent 9px);
    color: #e0e0e0;
    font-family: 'Rajdhani', 'Helvetica Neue', Arial, sans-serif;
}

#MainMenu, footer, header { visibility: hidden; }
.block-container { padding-top: 2rem !important; max-width: 100%; padding-left: 2.5rem !important; padding-right: 3rem !important; }
::-webkit-scrollbar { width: 4px; }
::-webkit-scrollbar-thumb { background: #BB0A21; border-radius: 2px; }

/* Top red accent bar */
.stApp::before {
    content: '';
    position: fixed;
    top: 0; left: 0; right: 0; height: 3px;
    background: linear-gradient(90deg, transparent 0%, #BB0A21 30%, #FF2244 50%, #BB0A21 70%, transparent 100%);
    z-index: 9999;
    box-shadow: 0 0 20px rgba(187,10,33,0.6);
}

/* KPI metric cards */
div[data-testid="stMetric"] {
    background: rgba(12,12,12,0.92) !important;
    border: 1px solid rgba(187,10,33,0.25) !important;
    border-top: 2px solid rgba(187,10,33,0.6) !important;
    border-radius: 12px !important;
    padding: 20px 16px !important;
    backdrop-filter: blur(10px);
}
div[data-testid="stMetric"]:hover {
    border-color: rgba(187,10,33,0.5) !important;
    box-shadow: 0 0 20px rgba(187,10,33,0.1);
}
div[data-testid="stMetricLabel"] > div {
    color: #BB0A21 !important;
    font-size: 0.65rem !important;
    letter-spacing: 3px !important;
    text-transform: uppercase !important;
    font-family: 'Rajdhani', sans-serif !important;
    font-weight: 600 !important;
}
div[data-testid="stMetricValue"] > div {
    color: #ffffff !important;
    font-size: 2rem !important;
    font-family: 'Share Tech Mono', monospace !important;
    font-weight: 400 !important;
}

/* Section headers */
.sec-head {
    color: #BB0A21;
    font-size: 0.62rem;
    letter-spacing: 4px;
    text-transform: uppercase;
    margin: 20px 0 14px 0;
    padding-bottom: 8px;
    border-bottom: 1px solid rgba(187,10,33,0.25);
    font-weight: 700;
    font-family: 'Rajdhani', sans-serif;
}

/* Predict cards */
.pred-card {
    background: rgba(10,10,10,0.95);
    border: 1px solid rgba(187,10,33,0.2);
    border-radius: 12px;
    padding: 22px 16px;
    text-align: center;
    transition: all 0.3s ease;
}
.pred-card:hover { border-color: rgba(187,10,33,0.5); box-shadow: 0 4px 20px rgba(187,10,33,0.1); }
.pred-label { font-size: 0.6rem; color: #BB0A21; text-transform: uppercase; letter-spacing: 3px; margin-bottom: 8px; font-weight: 700; }
.pred-value { font-size: 2.4rem; font-weight: 400; color: #fff; font-family: 'Share Tech Mono', monospace; }
.pred-unit  { font-size: 0.7rem; color: #555; margin-top: 6px; letter-spacing: 1px; }

/* Progress bar */
.prog-wrap  { background: rgba(255,255,255,0.05); border-radius: 3px; height: 5px; overflow: hidden; margin: 10px 0 6px 0; }
.prog-fill  { height: 100%; border-radius: 3px; background: linear-gradient(90deg, #7b0016, #BB0A21, #ff2244); box-shadow: 0 0 12px rgba(187,10,33,0.5); transition: width 0.8s ease; }
.prog-label { font-size: 0.62rem; color: #444; letter-spacing: 2px; font-family: 'Share Tech Mono', monospace; }

/* Status badges */
.badge-live {
    background: rgba(0,40,0,0.6); color: #00ff88;
    border: 1px solid rgba(0,255,136,0.25); border-radius: 20px;
    padding: 6px 18px; font-family: 'Share Tech Mono', monospace;
    font-size: 0.8rem; letter-spacing: 2px; display: inline-block;
}
.badge-error {
    background: rgba(50,0,0,0.6); color: #ff4444;
    border: 1px solid rgba(255,68,68,0.25); border-radius: 20px;
    padding: 6px 18px; font-family: 'Share Tech Mono', monospace;
    font-size: 0.8rem; display: inline-block;
}
.badge-done {
    background: rgba(187,10,33,0.15); color: #FF3355;
    border: 1px solid rgba(187,10,33,0.4); border-radius: 20px;
    padding: 6px 18px; font-family: 'Share Tech Mono', monospace;
    font-size: 0.8rem; letter-spacing: 2px; display: inline-block;
}

/* Insight box */
.insight-box {
    background: rgba(8,5,5,0.97);
    border: 1px solid rgba(187,10,33,0.18);
    border-left: 3px solid #BB0A21;
    border-radius: 12px; padding: 24px 28px;
    font-size: 0.95rem; line-height: 1.85; color: #bbb;
    font-family: 'Rajdhani', sans-serif;
}
.insight-head { color: #BB0A21; font-size: 0.6rem; letter-spacing: 4px; text-transform: uppercase; margin-bottom: 14px; font-weight: 700; }
.insight-foot { color: #2a2a2a; font-size: 0.68rem; margin-top: 14px; padding-top: 10px; border-top: 1px solid rgba(255,255,255,0.04); font-family: 'Share Tech Mono', monospace; }

/* Summary screen */
.sum-hero   { text-align: center; padding: 30px 0 24px; }
.sum-title  { font-size: 3.5rem; font-weight: 700; color: #fff; letter-spacing: 8px; text-transform: uppercase; font-family: 'Rajdhani', sans-serif; }
.sum-sub    { color: #BB0A21; font-size: 0.68rem; letter-spacing: 5px; text-transform: uppercase; margin-top: 6px; font-weight: 600; }
.sum-divider{ height: 1px; background: linear-gradient(90deg, transparent, rgba(187,10,33,0.5), transparent); margin: 20px 0; border: none; }
.sum-stat   { background: rgba(187,10,33,0.07); border: 1px solid rgba(187,10,33,0.2); border-radius: 12px; padding: 22px 16px; text-align: center; }
.sum-val    { font-size: 2.6rem; font-weight: 400; color: #BB0A21; font-family: 'Share Tech Mono', monospace; }
.sum-lbl    { font-size: 0.6rem; color: #555; text-transform: uppercase; letter-spacing: 3px; margin-top: 6px; font-weight: 600; }
.sum-report {
    background: rgba(6,4,4,0.98);
    border: 1px solid rgba(187,10,33,0.2);
    border-left: 3px solid #BB0A21;
    border-radius: 14px; padding: 32px 36px;
    font-size: 1.05rem; line-height: 2; color: #ccc;
    font-family: 'Rajdhani', sans-serif;
}
.sum-report-head { color: #BB0A21; font-size: 0.6rem; letter-spacing: 5px; text-transform: uppercase; margin-bottom: 18px; font-weight: 700; }

/* Anomaly & success */
div[data-testid="stAlert"] { border-radius: 10px !important; }

/* Expander */
details summary { color: #444 !important; font-size: 0.78rem !important; letter-spacing: 1px; }

/* Sidebar */
section[data-testid="stSidebar"] {
    background: rgba(4,2,2,0.97) !important;
    border-right: 1px solid rgba(187,10,33,0.18) !important;
    backdrop-filter: blur(20px);
}
section[data-testid="stSidebar"] > div:first-child { padding-top: 0 !important; }
.sb-logo { padding: 28px 20px 16px; border-bottom: 1px solid rgba(187,10,33,0.15); margin-bottom: 20px; }
.sb-title { font-size: 1.15rem; font-weight: 700; letter-spacing: 5px; color: #fff; font-family: 'Rajdhani',sans-serif; margin-top: 10px; }
.sb-sub   { font-size: 0.55rem; color: #444; letter-spacing: 3px; text-transform: uppercase; }
.sb-section-label { font-size: 0.52rem; color: #BB0A21; letter-spacing: 3px; text-transform: uppercase; font-weight: 700; padding: 0 20px; margin-bottom: 8px; }
.sb-info  { padding: 10px 20px 16px; border-bottom: 1px solid rgba(255,255,255,0.04); margin-bottom: 16px; }
.sb-vid   { font-size: 1.05rem; font-weight: 700; color: #fff; font-family: 'Rajdhani',sans-serif; letter-spacing: 2px; }
.sb-detail{ font-size: 0.6rem; color: #333; letter-spacing: 2px; margin-top: 4px; }
.sb-detail span { color: #BB0A21; }
.sb-arch  { padding: 12px 20px; font-family: 'Share Tech Mono',monospace; font-size: 0.6rem; color: #2a2a2a; line-height: 2.2; }
.sb-arch .hi { color: #BB0A21; }

/* Hero header */
.hero-chip {
    display: inline-block;
    background: rgba(187,10,33,0.12);
    border: 1px solid rgba(187,10,33,0.35);
    color: #BB0A21; padding: 5px 16px; border-radius: 4px;
    font-size: 0.68rem; letter-spacing: 2px;
    font-family: 'Share Tech Mono',monospace; margin-bottom: 20px;
}
.hero-title {
    font-size: 2.8rem; font-weight: 700; color: #fff;
    letter-spacing: 3px; font-family: 'Rajdhani',sans-serif;
    margin: 0 0 14px 0; line-height: 1.1;
}
.hero-cursor { color: #BB0A21; animation: blink 1s step-end infinite; }
@keyframes blink { 50% { opacity: 0; } }
.hero-desc {
    font-size: 0.95rem; color: #666; line-height: 1.75;
    max-width: 700px; font-family: 'Rajdhani',sans-serif; margin-bottom: 20px;
}
.tag-chip {
    display: inline-block;
    background: rgba(255,255,255,0.04);
    border: 1px solid rgba(255,255,255,0.1);
    color: #555; padding: 5px 14px; border-radius: 4px;
    font-size: 0.65rem; letter-spacing: 1px;
    font-family: 'Share Tech Mono',monospace; margin: 0 6px 6px 0;
}
.hero-divider { height: 1px; background: linear-gradient(90deg, rgba(187,10,33,0.4), rgba(187,10,33,0.1) 40%, transparent); margin: 24px 0; border: none; }

/* Sidebar reset button */
section[data-testid="stSidebar"] .stButton > button {
    background: rgba(187,10,33,0.12) !important;
    border: 1px solid rgba(187,10,33,0.4) !important;
    color: #BB0A21 !important;
    font-family: 'Share Tech Mono', monospace !important;
    font-size: 0.75rem !important;
    letter-spacing: 2px !important;
    border-radius: 6px !important;
    padding: 10px !important;
    transition: all 0.2s ease !important;
}
section[data-testid="stSidebar"] .stButton > button:hover {
    background: rgba(187,10,33,0.25) !important;
    border-color: #BB0A21 !important;
    color: #fff !important;
}
</style>
""", unsafe_allow_html=True)

if _r8_uri:
    st.markdown(f"""
<style>
html, body, [class*="css"], .stApp {{
    background-image:
        radial-gradient(ellipse 80% 50% at 75% 50%, rgba(187,10,33,0.08) 0%, transparent 70%),
        repeating-linear-gradient(45deg,  rgba(255,255,255,0.012) 0, rgba(255,255,255,0.012) 1px, transparent 1px, transparent 9px),
        repeating-linear-gradient(-45deg, rgba(255,255,255,0.012) 0, rgba(255,255,255,0.012) 1px, transparent 1px, transparent 9px),
        linear-gradient(to right, rgba(4,2,2,0.99) 0%, rgba(4,2,2,0.95) 30%, rgba(4,2,2,0.65) 58%, rgba(4,2,2,0.18) 100%),
        url('{_r8_uri}') !important;
    background-size: auto, 9px 9px, 9px 9px, cover, cover !important;
    background-position: center right, 0 0, 0 0, center, center right !important;
    background-repeat: no-repeat, repeat, repeat, no-repeat, no-repeat !important;
    background-attachment: fixed, fixed, fixed, fixed, fixed !important;
}}
</style>
""", unsafe_allow_html=True)


# ── Brand icon ─────────────────────────────────────────────────────────────────
BRAND_ICON = """
<svg viewBox="0 0 60 48" width="44" style="opacity:0.9;display:inline-block;vertical-align:middle;margin-right:14px;">
  <circle cx="30" cy="24" r="20" fill="none" stroke="rgba(255,255,255,0.7)" stroke-width="2.5"/>
  <circle cx="30" cy="24" r="12" fill="none" stroke="rgba(187,10,33,0.8)" stroke-width="2"/>
  <circle cx="30" cy="24" r="4"  fill="rgba(187,10,33,0.9)"/>
  <line x1="30" y1="4"  x2="30" y2="10" stroke="rgba(255,255,255,0.4)" stroke-width="1.5" stroke-linecap="round"/>
  <line x1="30" y1="38" x2="30" y2="44" stroke="rgba(255,255,255,0.4)" stroke-width="1.5" stroke-linecap="round"/>
  <line x1="10" y1="24" x2="4"  y2="24" stroke="rgba(255,255,255,0.4)" stroke-width="1.5" stroke-linecap="round"/>
  <line x1="50" y1="24" x2="56" y2="24" stroke="rgba(255,255,255,0.4)" stroke-width="1.5" stroke-linecap="round"/>
</svg>"""

# ── Grab state snapshot ────────────────────────────────────────────────────────
with _state["lock"]:
    status        = _state["kafka_status"]
    count         = _state["msg_count"]
    session_done  = _state["session_complete"]
    data_snapshot = list(_state["readings"])

progress_pct = min(count / SESSION_LIMIT * 100, 100)

# ── Sidebar ────────────────────────────────────────────────────────────────────
with st.sidebar:
    if "LIVE" in status:
        badge_html = '<span class="badge-live" style="font-size:0.7rem;padding:5px 14px;">● &nbsp;LIVE</span>'
    elif "ERROR" in status:
        badge_html = f'<span class="badge-error" style="font-size:0.7rem;padding:5px 14px;">✗ &nbsp;ERROR</span>'
    elif session_done:
        badge_html = '<span class="badge-done" style="font-size:0.7rem;padding:5px 14px;">✓ &nbsp;ABGESCHLOSSEN</span>'
    else:
        badge_html = f'<span class="badge-error" style="font-size:0.7rem;padding:5px 14px;">○ &nbsp;{status}</span>'

    st.markdown(f'<div class="sb-logo">{BRAND_ICON}<div class="sb-title">FLEETSTREAM</div><div class="sb-sub">Flottenintelligenz-Plattform</div></div>', unsafe_allow_html=True)

    st.markdown('<div class="sb-section-label">Fahrzeug</div>', unsafe_allow_html=True)
    st.markdown(
        f'<div class="sb-info">'
        f'<div class="sb-vid">EV-001</div>'
        f'<div class="sb-detail">TYP: <span>Elektrofahrzeug</span></div>'
        f'<div class="sb-detail">TOPIC: <span>vehicle-telemetry</span></div>'
        f'<div class="sb-detail">BROKER: <span>{KAFKA_BROKER}</span></div>'
        f'<div style="margin-top:12px;">{badge_html}</div>'
        f'</div>',
        unsafe_allow_html=True,
    )

    st.markdown('<div class="sb-section-label">Datenerfassung</div>', unsafe_allow_html=True)
    st.markdown(
        f'<div class="sb-info">'
        f'<div style="font-size:1.5rem;font-weight:700;color:#fff;font-family:\'Share Tech Mono\',monospace;">'
        f'{count}<span style="font-size:0.75rem;color:#333;"> / {SESSION_LIMIT}</span></div>'
        f'<div class="prog-wrap" style="margin-top:8px;"><div class="prog-fill" style="width:{progress_pct:.1f}%"></div></div>'
        f'<div class="prog-label">{count} / {SESSION_LIMIT} DATENSÄTZE &nbsp;·&nbsp; {progress_pct:.0f}%</div>'
        f'</div>',
        unsafe_allow_html=True,
    )

    st.markdown('<div class="sb-section-label">Architektur</div>', unsafe_allow_html=True)
    st.markdown(
        '<div class="sb-arch">'
        '<span class="hi">ECU</span> → Kafka-Produzent<br>'
        '&nbsp;&nbsp;&nbsp;↓ vehicle-telemetry<br>'
        '<span class="hi">Kafka</span> → Konsument<br>'
        '&nbsp;&nbsp;&nbsp;↓ Anomalieerkennung<br>'
        '<span class="hi">LLaMA 3.3</span> → Erkenntnisse<br>'
        '&nbsp;&nbsp;&nbsp;↓ KPI-Dashboard<br>'
        '<span class="hi">Big Loop</span> ← schließt ←'
        '</div>',
        unsafe_allow_html=True,
    )

    st.markdown('<hr style="border:none;height:1px;background:rgba(187,10,33,0.2);margin:20px 0 16px 0;">', unsafe_allow_html=True)
    if st.button("↺  Neue Sitzung", use_container_width=True):
        reset_session()
        st.rerun()

# ══════════════════════════════════════════════════════════════════════════════
# SESSION COMPLETE SCREEN
# ══════════════════════════════════════════════════════════════════════════════
if session_done:
    st.markdown(f"""
    <div class="sum-hero">
        {BRAND_ICON}
        <div class="sum-title">Auswertung</div>
        <div class="sum-sub">EV-001 &nbsp;·&nbsp; FleetStream Flottenintelligenz &nbsp;·&nbsp; {SESSION_LIMIT} Messungen abgeschlossen</div>
    </div>
    <hr class="sum-divider">
    """, unsafe_allow_html=True)

    if data_snapshot:
        df_f = pd.DataFrame(data_snapshot)
        df_f["timestamp"] = pd.to_datetime(df_f["timestamp"])
        df_f = df_f.sort_values("timestamp").reset_index(drop=True)

        bat_used   = df_f["battery_percent"].iloc[0] - df_f["battery_percent"].iloc[-1]
        time_span  = (df_f["timestamp"].iloc[-1] - df_f["timestamp"].iloc[0]).total_seconds()
        dist_km    = df_f["odometer_km"].iloc[-1] - df_f["odometer_km"].iloc[0]
        km_per_pct = dist_km / bat_used if bat_used > 0 else 0
        drain_phr  = (bat_used / time_span * 3600) if time_span > 0 else 0

        s1, s2, s3, s4, s5 = st.columns(5)
        stats = [
            (s1, f"{df_f['speed_kmh'].mean():.1f}",         "Ø TEMPO km/h"),
            (s2, f"{df_f['battery_percent'].iloc[-1]:.2f}",  "BATTERIE %"),
            (s3, f"{df_f['temperature_celsius'].max():.1f}", "MAX. TEMP. °C"),
            (s4, f"{dist_km:.3f}",                           "DISTANZ km"),
            (s5, f"{km_per_pct:.2f}",                        "km / 1% BATTERIE"),
        ]
        for col, val, lbl in stats:
            with col:
                st.markdown(f'<div class="sum-stat"><div class="sum-val">{val}</div><div class="sum-lbl">{lbl}</div></div>', unsafe_allow_html=True)

        st.markdown("<br>", unsafe_allow_html=True)

        # Final charts (frozen at session end)
        chart_layout = dict(
            paper_bgcolor="#060606", plot_bgcolor="#0a0505",
            font_color="#555", margin=dict(l=10, r=10, t=35, b=10), height=200,
            xaxis=dict(showgrid=False, color="#333"),
            yaxis=dict(gridcolor="#111", color="#333"),
            showlegend=False,
        )
        ch1, ch2, ch3 = st.columns(3)
        with ch1:
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=df_f["timestamp"], y=df_f["speed_kmh"], mode="lines", line=dict(color="#BB0A21", width=2), fill="tozeroy", fillcolor="rgba(187,10,33,0.06)"))
            fig.update_layout(**chart_layout, title="Geschwindigkeit (km/h)", yaxis_range=[0, 200])
            st.plotly_chart(fig, use_container_width=True)
        with ch2:
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=df_f["timestamp"], y=df_f["battery_percent"], mode="lines", line=dict(color="#888", width=2), fill="tozeroy", fillcolor="rgba(136,136,136,0.05)"))
            fig.update_layout(**chart_layout, title="Batterie (%)", yaxis_range=[0, 100])
            st.plotly_chart(fig, use_container_width=True)
        with ch3:
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=df_f["timestamp"], y=df_f["temperature_celsius"], mode="lines", line=dict(color="#ff6600", width=2), fill="tozeroy", fillcolor="rgba(255,102,0,0.05)"))
            fig.update_layout(**chart_layout, title="Temperatur (°C)", yaxis_range=[15, 80])
            st.plotly_chart(fig, use_container_width=True)

    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown('<div class="sec-head">Flottenintelligenz-Bericht — Groq LLaMA 3.3 70B</div>', unsafe_allow_html=True)
    summary  = _state["session_summary"]
    loading  = _state["summary_loading"]
    spinner  = " &nbsp;⟳ Bericht wird erstellt..." if loading else ""
    st.markdown(
        f'<div class="sum-report">'
        f'<div class="sum-report-head">EV-001 &nbsp;·&nbsp; SITZUNGSINTELLIGENZ{spinner}</div>'
        f'{summary}'
        f'</div>',
        unsafe_allow_html=True,
    )
    st.markdown("<br>", unsafe_allow_html=True)
    st.markdown(
        '<p style="text-align:center;color:#222;font-size:0.7rem;letter-spacing:3px;font-family:\'Share Tech Mono\',monospace;">FLEETSTREAM &nbsp;·&nbsp; ECHTZEIT FLOTTENINTELLIGENZ &nbsp;·&nbsp; ↺ NEUE SITZUNG ZUM NEUSTART</p>',
        unsafe_allow_html=True,
    )
    # Only keep refreshing while the LLM summary is still generating
    if _state["summary_loading"]:
        time.sleep(1)
        st.rerun()
    st.stop()


# ══════════════════════════════════════════════════════════════════════════════
# LIVE DASHBOARD
# ══════════════════════════════════════════════════════════════════════════════

# ── Hero Header ────────────────────────────────────────────────────────────────
st.markdown(f"""
<div class="hero-chip">ECHTZEIT FLOTTENINTELLIGENZ</div>
<h1 class="hero-title">FleetStream Telemetrie <span class="hero-cursor">_</span></h1>
<p class="hero-desc">
    Ein Echtzeit-Flottenintelligenz-System — Fahrzeug-ECU-Telemetrie wird über Apache Kafka
    gestreamt, mit statistischer Anomalieerkennung und KI-gestützten Ingenieur-Erkenntnissen verarbeitet.
</p>
<div>
    <span class="tag-chip">Kafka-Streaming</span>
    <span class="tag-chip">Anomalieerkennung</span>
    <span class="tag-chip">Groq LLaMA 3.3</span>
    <span class="tag-chip">Live ECU-Daten</span>
    <span class="tag-chip">Stand: {pd.Timestamp.now().strftime('%d.%m.%Y, %H:%M')} Uhr</span>
</div>
<hr class="hero-divider">
""", unsafe_allow_html=True)

# ── Wait for data ──────────────────────────────────────────────────────────────
if not data_snapshot:
    st.markdown("""
    <div style="text-align:center;padding:60px 0;color:#333;">
        <div style="font-size:3rem;margin-bottom:16px;">◎</div>
        <div style="font-size:0.8rem;letter-spacing:4px;text-transform:uppercase;font-family:'Share Tech Mono',monospace;">Warte auf Telemetriestrom...</div>
        <div style="font-size:0.68rem;color:#222;margin-top:10px;letter-spacing:2px;">Ausführen: python vehicle_simulator.py</div>
    </div>""", unsafe_allow_html=True)
    time.sleep(1)
    st.rerun()

df     = pd.DataFrame(data_snapshot)
df["timestamp"] = pd.to_datetime(df["timestamp"])
df     = df.sort_values("timestamp").reset_index(drop=True)
latest = df.iloc[-1]

# ── KPI Cards ──────────────────────────────────────────────────────────────────
st.markdown('<div class="sec-head">Live-Telemetrie</div>', unsafe_allow_html=True)
c1, c2, c3, c4 = st.columns(4)
with c1:
    d = round(latest["speed_kmh"] - df.iloc[-2]["speed_kmh"], 1) if len(df) > 1 else 0
    st.metric("GESCHWINDIGKEIT", f"{latest['speed_kmh']:.1f} km/h", f"{d:+.1f}")
with c2:
    d = round(latest["battery_percent"] - df.iloc[-2]["battery_percent"], 2) if len(df) > 1 else 0
    st.metric("BATTERIE", f"{latest['battery_percent']:.1f}%", f"{d:+.2f}%", delta_color="inverse")
with c3:
    d = round(latest["temperature_celsius"] - df.iloc[-2]["temperature_celsius"], 1) if len(df) > 1 else 0
    st.metric("TEMPERATUR", f"{latest['temperature_celsius']:.1f} °C", f"{d:+.1f}°C", delta_color="inverse")
with c4:
    st.metric("KILOMETERSTAND", f"{latest['odometer_km']:.3f} km", f"{count} Messungen")

st.markdown("<br>", unsafe_allow_html=True)

# ── Predictive Analytics ───────────────────────────────────────────────────────
st.markdown('<div class="sec-head">Prädiktive Analyse</div>', unsafe_allow_html=True)
preds = compute_predictions(df)
if preds:
    p1, p2, p3, p4 = st.columns(4)
    cards = [
        (p1, "Verbleibende Reichweite", preds["range_km"],       "km bei aktueller Effizienz"),
        (p2, "Zeit bis 20% Batterie",   preds["mins_to_20"],     "Minuten verbleibend"),
        (p3, "Entladerate",             preds["drain_per_hour"],  "% pro Stunde"),
        (p4, "Effizienz",               preds["km_per_pct"],      "km pro 1% Batterie"),
    ]
    for col, lbl, val, unit in cards:
        with col:
            st.markdown(
                f'<div class="pred-card"><div class="pred-label">{lbl}</div>'
                f'<div class="pred-value">{val}</div>'
                f'<div class="pred-unit">{unit}</div></div>',
                unsafe_allow_html=True,
            )
else:
    st.markdown('<p style="color:#333;font-size:0.75rem;letter-spacing:2px;font-family:\'Share Tech Mono\',monospace;">DATEN SAMMELN — PROGNOSEN VERFÜGBAR NACH 10 MESSUNGEN</p>', unsafe_allow_html=True)

st.markdown("<br>", unsafe_allow_html=True)

# ── Anomaly Detection ──────────────────────────────────────────────────────────
st.markdown('<div class="sec-head">Anomalieerkennung</div>', unsafe_allow_html=True)
anomalies = detect_anomalies(df)
if anomalies:
    cols = st.columns(len(anomalies))
    for col, alert in zip(cols, anomalies):
        with col:
            st.error(f"**{alert['metric']}** — {alert['value']}\n\n{alert['detail']}")
else:
    msg = "Alle Signale im normalen Betriebsbereich" if len(df) >= 15 else f"Detektor läuft hoch — noch {15 - len(df)} Messungen erforderlich"
    st.success(msg)

st.markdown("<br>", unsafe_allow_html=True)

# ── Fahrzeuganalyse ────────────────────────────────────────────────────────────
st.markdown('<div class="sec-head">Fahrzeuganalyse</div>', unsafe_allow_html=True)
fa_col, rw_col = st.columns(2)

with fa_col:
    fahrstil = classify_fahrstil(df)
    if fahrstil:
        stil, farbe, beschreibung = fahrstil
        eco_bg   = f"rgba(0,204,102,0.12)"   if stil == "ECO"    else "rgba(255,255,255,0.04)"
        eco_bc   = "#00cc66"                  if stil == "ECO"    else "rgba(255,255,255,0.08)"
        eco_fc   = "#00cc66"                  if stil == "ECO"    else "#2a2a2a"
        nor_bg   = f"rgba(255,170,51,0.12)"   if stil == "NORMAL" else "rgba(255,255,255,0.04)"
        nor_bc   = "#ffaa33"                  if stil == "NORMAL" else "rgba(255,255,255,0.08)"
        nor_fc   = "#ffaa33"                  if stil == "NORMAL" else "#2a2a2a"
        spt_bg   = f"rgba(187,10,33,0.12)"    if stil == "SPORT"  else "rgba(255,255,255,0.04)"
        spt_bc   = "#BB0A21"                  if stil == "SPORT"  else "rgba(255,255,255,0.08)"
        spt_fc   = "#BB0A21"                  if stil == "SPORT"  else "#2a2a2a"
        st.markdown(
            f'<div style="background:rgba(10,10,10,0.92);border:1px solid {farbe}44;border-left:3px solid {farbe};'
            f'border-radius:12px;padding:26px 24px;height:200px;">'
            f'<div style="font-size:0.52rem;color:{farbe};letter-spacing:4px;text-transform:uppercase;font-weight:700;margin-bottom:12px;">Fahrprofil-Klassifikation</div>'
            f'<div style="font-size:2.8rem;font-weight:700;color:{farbe};font-family:\'Rajdhani\',sans-serif;letter-spacing:5px;line-height:1;">{stil}</div>'
            f'<div style="font-size:0.78rem;color:#444;margin-top:10px;font-family:\'Rajdhani\',sans-serif;">{beschreibung}</div>'
            f'<div style="margin-top:16px;display:flex;gap:8px;">'
            f'<span style="background:{eco_bg};border:1px solid {eco_bc};color:{eco_fc};padding:4px 14px;border-radius:4px;font-size:0.62rem;letter-spacing:2px;font-family:\'Share Tech Mono\',monospace;">ECO</span>'
            f'<span style="background:{nor_bg};border:1px solid {nor_bc};color:{nor_fc};padding:4px 14px;border-radius:4px;font-size:0.62rem;letter-spacing:2px;font-family:\'Share Tech Mono\',monospace;">NORMAL</span>'
            f'<span style="background:{spt_bg};border:1px solid {spt_bc};color:{spt_fc};padding:4px 14px;border-radius:4px;font-size:0.62rem;letter-spacing:2px;font-family:\'Share Tech Mono\',monospace;">SPORT</span>'
            f'</div></div>',
            unsafe_allow_html=True,
        )
    else:
        st.markdown('<p style="color:#333;font-size:0.75rem;letter-spacing:2px;font-family:\'Share Tech Mono\',monospace;">DATEN SAMMELN — KLASSIFIKATION NACH 10 MESSUNGEN</p>', unsafe_allow_html=True)

with rw_col:
    risikowert = compute_risikowert(df)
    if len(df) >= 15:
        gauge_color  = "#00cc66" if risikowert < 25 else ("#ffaa33" if risikowert < 55 else "#BB0A21")
        risiko_label = "NIEDRIG" if risikowert < 25 else ("MITTEL"  if risikowert < 55 else "HOCH")
        fig_gauge = go.Figure(go.Indicator(
            mode="gauge+number",
            value=risikowert,
            number={"font": {"color": gauge_color, "family": "Share Tech Mono", "size": 40}},
            gauge={
                "axis": {"range": [0, 100], "tickwidth": 1, "tickcolor": "#222",
                         "tickfont": {"color": "#333", "size": 9}},
                "bar":  {"color": gauge_color, "thickness": 0.22},
                "bgcolor": "#0a0505",
                "borderwidth": 0,
                "steps": [
                    {"range": [0,  25],  "color": "rgba(0,204,102,0.07)"},
                    {"range": [25, 55],  "color": "rgba(255,170,51,0.07)"},
                    {"range": [55, 100], "color": "rgba(187,10,33,0.07)"},
                ],
                "threshold": {"line": {"color": gauge_color, "width": 2},
                              "thickness": 0.78, "value": risikowert},
            },
            title={"text": f"RISIKOWERT  ·  {risiko_label}",
                   "font": {"color": "#444", "size": 10, "family": "Share Tech Mono"}},
        ))
        fig_gauge.update_layout(
            paper_bgcolor="rgba(10,10,10,0)", plot_bgcolor="rgba(0,0,0,0)",
            height=200, margin=dict(l=24, r=24, t=48, b=0),
        )
        st.markdown(
            f'<div style="background:rgba(10,10,10,0.92);border:1px solid {gauge_color}33;'
            f'border-left:3px solid {gauge_color};border-radius:12px;padding:4px 0 0 0;overflow:hidden;">',
            unsafe_allow_html=True,
        )
        st.plotly_chart(fig_gauge, use_container_width=True)
        st.markdown('</div>', unsafe_allow_html=True)
    else:
        st.markdown('<p style="color:#333;font-size:0.75rem;letter-spacing:2px;font-family:\'Share Tech Mono\',monospace;">DATEN SAMMELN — RISIKOWERT NACH 15 MESSUNGEN</p>', unsafe_allow_html=True)

st.markdown("<br>", unsafe_allow_html=True)

# ── Live Charts ────────────────────────────────────────────────────────────────
st.markdown('<div class="sec-head">Signalverlauf — Rollendes 60s-Fenster</div>', unsafe_allow_html=True)
chart_layout = dict(
    paper_bgcolor="#060606", plot_bgcolor="#0b0505",
    font_color="#444", margin=dict(l=10, r=10, t=30, b=10), height=210,
    xaxis=dict(showgrid=False, color="#333"),
    yaxis=dict(gridcolor="#111", color="#333"),
    showlegend=False,
)
ch1, ch2, ch3 = st.columns(3)
with ch1:
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df["timestamp"], y=df["speed_kmh"], mode="lines", line=dict(color="#BB0A21", width=2), fill="tozeroy", fillcolor="rgba(187,10,33,0.07)"))
    fig.update_layout(**chart_layout, title="GESCHWINDIGKEIT  km/h", yaxis_range=[0, 200])
    st.plotly_chart(fig, use_container_width=True)
with ch2:
    bat_color = "#00ff88" if latest["battery_percent"] > 30 else "#ff4444"
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df["timestamp"], y=df["battery_percent"], mode="lines", line=dict(color=bat_color, width=2), fill="tozeroy", fillcolor="rgba(0,255,136,0.05)"))
    fig.update_layout(**chart_layout, title="BATTERIE  %", yaxis_range=[0, 100])
    st.plotly_chart(fig, use_container_width=True)
with ch3:
    temp_color = "#ff6600" if latest["temperature_celsius"] > 55 else "#ffaa33"
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=df["timestamp"], y=df["temperature_celsius"], mode="lines", line=dict(color=temp_color, width=2), fill="tozeroy", fillcolor="rgba(255,102,0,0.06)"))
    fig.update_layout(**chart_layout, title="TEMPERATUR  °C", yaxis_range=[15, 80])
    st.plotly_chart(fig, use_container_width=True)

# ── AI Insight Engine ──────────────────────────────────────────────────────────
st.markdown('<div class="sec-head">KI-Analyse-Engine — Groq LLaMA 3.3 70B</div>', unsafe_allow_html=True)
if not _groq_available:
    st.warning("groq package not installed. Run: `pip install groq`")
elif not GROQ_API_KEY:
    st.warning("Set GROQ_API_KEY environment variable and restart.")
else:
    now        = time.time()
    secs_since = now - _state["last_insight_time"]
    if not _state["insight_loading"] and secs_since >= INSIGHT_INTERVAL_SEC and len(df) >= 10:
        _state["insight_loading"] = True
        threading.Thread(target=_fetch_insight_thread, args=(df.copy(),), daemon=True).start()
    updated    = f"Aktualisiert vor {int(secs_since)}s" if _state["last_insight_time"] > 0 else "Ausstehend..."
    spinner    = " &nbsp;⟳ Wird erstellt..." if _state["insight_loading"] else ""
    st.markdown(
        f'<div class="insight-box">'
        f'<div class="insight-head">Flottenintelligenz{spinner}</div>'
        f'{_state["last_insight"]}'
        f'<div class="insight-foot">MODELL: {GROQ_MODEL} &nbsp;·&nbsp; {updated} &nbsp;·&nbsp; AKTUALISIERT ALLE {INSIGHT_INTERVAL_SEC}s</div>'
        f'</div>',
        unsafe_allow_html=True,
    )

st.markdown("<br>", unsafe_allow_html=True)

# ── Raw data table ─────────────────────────────────────────────────────────────
with st.expander("Rohe Telemetrie-Nachrichten (letzte 5)", expanded=False):
    st.dataframe(
        df[["timestamp","vehicle_id","speed_kmh","battery_percent","temperature_celsius","odometer_km"]].tail(5).sort_values("timestamp", ascending=False),
        use_container_width=True, hide_index=True,
    )

time.sleep(REFRESH_INTERVAL_MS / 1000)
st.rerun()
