[![HospitalFlow CI and deployment](https://github.com/violathadtanone/IDS706-Major-Assignment-Apache-Kafka-Real-Time-Streaming/actions/workflows/deploy.yml/badge.svg)](https://github.com/violathadtanone/IDS706-Major-Assignment-Apache-Kafka-Real-Time-Streaming/actions/workflows/deploy.yml)

# IDS706 Major Assignment: Apache Kafka Real Time Streaming - 7 Dec 2026

## Project Overview

HospitalFlow is a real-time data streaming application that simulates emergency department (ED) patient flow and transforms continuous patient events into operational insights using Python, Apache Kafka, PostgreSQL, and Streamlit.

The application monitors patient waiting times, treatment-bed utilization, emergency department throughput, congestion alerts, and short-term waiting-time forecasts.

All patient data is synthetically generated. No real patient information or external data APIs are used.

**Live Dashboard:** https://hospitalflow-viola.streamlit.app/

## Project Structure

```text
IDS706-Major-Assignment-Apache-Kafka-Real-Time-Streaming
├── .github/                  # GitHub Actions CI/CD
├── .streamlit/               # Dashboard configuration
├── app/
│   └── dashboard.py          # Streamlit application
├── db/                       # Database schema and migrations
├── deploy/                   # Production configuration
├── docs/                     # Supporting documentation
├── hospitalflow/
│   ├── producer.py           # Kafka producer
│   ├── consumer.py           # Raw-event consumer
│   ├── analytics_consumer.py # Stream processing
│   └── forecasting.py        # Sequential modeling
├── images/                   # Architecture and interface
├── scripts/                  # Testing and deployment
├── tests/                    # Unit and integration tests
├── .env.example
├── docker-compose.yml
├── compose.production.yml
├── Dockerfile
├── requirements.txt
└── README.md
```

## Setup and Execution

**Prerequisites:** Git, Docker Desktop or Docker Engine with Docker Compose, and approximately 4 GB of available memory.

Clone the repository and prepare the environment:

```bash
git clone https://github.com/violathadtanone/IDS706-Major-Assignment-Apache-Kafka-Real-Time-Streaming.git && \
cd IDS706-Major-Assignment-Apache-Kafka-Real-Time-Streaming && \
cp .env.example .env
```

Set a local `POSTGRES_PASSWORD` in `.env`. Never commit actual credentials.

Start the entire streaming pipeline with one command:

```bash
docker compose \
  --profile simulator \
  --profile storage \
  --profile analytics \
  --profile dashboard \
  --profile ops \
  up --build -d
```

The producer continuously generates events until stopped. Run the pipeline for at least five minutes to demonstrate continuous streaming.

**Local Dashboard:** http://localhost:8501

Check running services:

```bash
docker compose --profile "*" ps
```

Stop the application while preserving stored data:

```bash
docker compose --profile "*" down
```

## Overall Pipeline and Architecture

![HospitalFlow Real-Time Patient Flow Architecture](images/HospitalFlow%20Real-Time%20Patient%20Flow%20Architecture.png)

| Component | Responsibility |
|---|---|
| Python | Synthetic patient event generation |
| Apache Kafka | Real-time event streaming |
| Storage Consumer | Raw-event persistence |
| Analytics Consumer | Stream processing, KPIs, and alerts |
| PostgreSQL | Raw events, derived metrics, and forecasts |
| Streamlit and Plotly | Interactive dashboard and visualization |

The storage and analytics consumers independently receive events directly from Kafka using separate consumer groups.

## Synthetic Data Producer

The simulator continuously generates patient journeys through an emergency department:

**ARRIVED → TRIAGED → WAITING → IN_TREATMENT → ADMITTED / DISCHARGED**

The default simulation uses six treatment beds, an accelerated clock of one simulated minute per real second, and three configurable demand scenarios: `normal`, `busy`, and `surge`.

Each patient status transition produces a JSON event containing 12 fields:

| Field | Description |
|---|---|
| `event_id` | Unique event identifier |
| `patient_id` | Synthetic patient identifier |
| `emitted_at_utc` | Actual emission timestamp |
| `simulated_at` | Simulated event timestamp |
| `event_type` | Event category |
| `age_group` | Patient age category |
| `department` | Hospital department |
| `triage_level` | Numeric priority level (1–5) |
| `previous_status` | Previous patient status |
| `current_status` | Current patient status |
| `arrival_time_simulated` | Simulated arrival timestamp |
| `wait_time_minutes` | Patient waiting time |

## Kafka and Database

Apache Kafka operates in KRaft mode using the topic `hospital-patient-events` with one partition.

The `patient_id` is used as the Kafka message key to ensure events belonging to the same patient journey are consistently routed to the same partition, preserving their relative order.

Two independent consumer groups process the stream:

- `hospital-storage`: validates and persists original events.
- `hospital-analytics`: calculates and persists derived results.

PostgreSQL stores the raw events and processed results separately.

| Table | Purpose |
|---|---|
| `raw_events` | Original patient events |
| `processed_events` | Event deduplication |
| `analytics_state` | Current patient state |
| `metrics_snapshots` | Derived KPIs and congestion alerts |
| `wait_forecasts` | Predictions and evaluation results |

Kafka offsets are committed after successful database transactions. Unique event identifiers prevent duplicate persisted effects during replay.

Persistent Docker volumes preserve Kafka, PostgreSQL, and simulator state across restarts.

## Real-Time Stream Processing

The independent analytics consumer maintains patient state and calculates:

- Active patients and waiting-room population.
- Rolling average waiting time.
- Treatment-bed occupancy and utilization.
- Admissions, discharges, and throughput.
- Congestion and capacity alerts.

The default rolling window is 60 simulated minutes. Derived results are persisted in `metrics_snapshots` and displayed on the dashboard.

## Sequential Modeling (Bonus)

Holt's linear trend method forecasts average patient waiting time at +15 and +30 simulated minutes using observations sampled every five simulated minutes.

Predictions are compared against a last-observation naive baseline using chronological out-of-sample evaluation.

| Horizon | Model | MAE | RMSE |
|---|---|---:|---:|
| +15 min | Holt | 411.32 | 687.46 |
| +15 min | Naive | 293.97 | 536.92 |
| +30 min | Holt | 620.29 | 1,005.14 |
| +30 min | Naive | 480.12 | 797.40 |

In this historical synthetic-data evaluation, the naive baseline performed better than Holt. Both models and their evaluation results are persisted in PostgreSQL and displayed on the dashboard.

## Streamlit Dashboard

![HospitalFlow Dashboard](images/interface.png)

The interactive dashboard includes:

- Six operational KPI cards.
- Four charts covering patient flow, patient status, bed utilization, and admissions/discharges.
- Waiting-time forecasts and model evaluation.
- Recent patient events and congestion alerts.
- Automatic refresh and data freshness monitoring.

KPIs refresh every 3 seconds, recent events every 5 seconds, and operational and forecasting charts every 90 seconds.

## Cloud Deployment

The streaming backend runs on Google Compute Engine using Docker Compose, while the public dashboard is hosted independently on Streamlit Community Cloud.

GitHub Actions automates testing, image publication to GitHub Container Registry, backend deployment, and service verification.

Production security includes private Kafka networking, PostgreSQL TLS encryption, restricted firewall access, read-only dashboard credentials, and managed deployment secrets.

## Testing

```bash
python3.11 -m venv .venv && \
source .venv/bin/activate && \
python -m pip install -r requirements.txt && \
python -m pytest -q tests/unit
```

The project also includes integration tests and an isolated end-to-end smoke test through GitHub Actions.