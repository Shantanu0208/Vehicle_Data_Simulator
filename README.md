# Mini Big Loop

A local replica of Audi's Big Loop data architecture — vehicle telemetry streamed through Kafka, processed in real time, and visualised with AI-powered insights on a live dashboard.

Built this to understand how fleet data actually moves from a vehicle's ECU to a monitoring layer. The architecture is the same as production; just running on one machine instead of thousands.

---

## What it does

A Python script simulates an Audi e-tron GT's onboard sensors — speed, battery state, motor temperature, odometer — and publishes one reading per second to a local Kafka topic. A Streamlit dashboard consumes that stream, runs anomaly detection and predictive analytics, and calls a Groq LLaMA 3.3 model every 30 seconds for engineering insights. After 100 readings it generates a full session report.

```
vehicle_simulator.py          dashboard.py
  (ECU / Gateway)    →  Kafka  →  (Consumer + Streamlit UI)
                     topic:
                  vehicle-telemetry
```

The simulator models real physics — speed follows a sine wave with Gaussian sensor noise, battery drain scales with aerodynamic drag (v²), temperature uses a first-order thermal lag model. Not random numbers.

---

## Stack

- **Apache Kafka** (KRaft mode — no Zookeeper) via Docker
- **kafka-python** for producer and consumer
- **Streamlit** for the dashboard UI
- **Plotly** for live charts
- **Groq API** (LLaMA 3.3 70B) for real-time fleet insights
- **pandas** for telemetry processing

---

## Running it

You need Docker Desktop and Python 3.10+.

**1. Start Kafka**
```powershell
docker-compose up -d
```
Wait about 15 seconds. KRaft starts faster than the old Zookeeper setup.

**2. Install dependencies**
```powershell
pip install -r requirements.txt
```

**3. Start the simulator** (Terminal 1)
```powershell
python vehicle_simulator.py
```

**4. Start the dashboard** (Terminal 2)
```powershell
python -m streamlit run dashboard.py
```

Open `http://localhost:8501` — the dashboard connects automatically and starts showing live data.

**5. Stop everything**
```powershell
# Ctrl+C in both terminals
docker-compose down
```

For a new session: restart the simulator, then click **↺ Neue Sitzung** in the dashboard sidebar.

---

## Dashboard features

- **Live-Telemetrie** — speed, battery, temperature, odometer updating every second
- **Prädiktive Analyse** — range remaining, ETA to 20% battery, drain rate, efficiency
- **Anomalieerkennung** — Z-score detection across all signals, flags deviations > 2.5σ
- **Fahrprofil-Klassifikation** — classifies driving style as ECO / NORMAL / SPORT in real time
- **Risikowert** — composite risk score 0–100 combining all anomaly signals into one gauge
- **KI-Analyse-Engine** — Groq LLaMA 3.3 insights every 30 seconds in German
- **Auswertung** — full session report with LLM summary after 100 readings

---

## Why KRaft instead of Zookeeper

Kafka used Zookeeper for cluster metadata management since the beginning. From Kafka 3.3 onwards, KRaft (Kafka Raft) replaces it with a consensus protocol built directly into the broker — one less moving part, faster startup, and where the ecosystem is heading. This project uses KRaft mode for that reason.

---

## Files

| File | What it does |
|---|---|
| `docker-compose.yml` | Single Kafka broker in KRaft mode |
| `vehicle_simulator.py` | Physics-based telemetry producer |
| `dashboard.py` | Kafka consumer + full dashboard UI |
| `requirements.txt` | Python dependencies |
| `r8.jpg` | Background image (downloaded on first setup) |

---

## Troubleshooting

**`NoBrokersAvailable`** — Kafka isn't ready yet. Run `docker-compose up -d` and wait 15 seconds.

**Dashboard shows "Warte auf Telemetriestrom..."** — The simulator isn't running. Start `vehicle_simulator.py` in a separate terminal.

**Session already complete on load** — Click **↺ Neue Sitzung** in the sidebar. This resets the state and starts a fresh 100-reading session.

**`ModuleNotFoundError`** — Run `pip install -r requirements.txt`.
