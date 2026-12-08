[![HospitalFlow CI and deployment](https://github.com/violathadtanone/IDS706-Major-Assignment-Apache-Kafka-Real-Time-Streaming/actions/workflows/deploy.yml/badge.svg)](https://github.com/violathadtanone/IDS706-Major-Assignment-Apache-Kafka-Real-Time-Streaming/actions/workflows/deploy.yml)

# IDS706 Major Assignment: Apache Kafka Real Time Streaming - 7 Dec 2026

## 1. Project Overview

HospitalFlow is an end-to-end real-time data streaming system designed to simulate emergency department (ED) patient flow and transform continuous patient events into actionable operational insights.

The project demonstrates how Apache Kafka, Python, PostgreSQL, and Streamlit can be integrated to support real-time data ingestion, stream processing, persistent storage, operational monitoring, and short-term predictive analytics.

The system enables users to monitor:

- Active patients and waiting-room congestion.
- Average patient waiting time.
- Treatment-bed occupancy and utilization.
- Patient admissions, discharges, and throughput.
- Operational capacity alerts.
- Short-term waiting-time forecasts.

All patient records are synthetically generated. No real patient information, external datasets, or third-party data APIs are used.

### Live Dashboard

https://hospitalflow-viola.streamlit.app/

---

## 2. Project Structure

```text
.
├── .github/
│   └── workflows/deploy.yml       # Automated CI/CD pipeline
├── .streamlit/                    # Dashboard configuration
├── app/
│   └── dashboard.py              # Streamlit dashboard
├── db/
│   ├── init/                     # PostgreSQL initialization
│   └── migrations/               # Database schema migrations
├── deploy/                       # Production configuration templates
├── docs/                         # Architecture, requirements, and progress
├── hospitalflow/
│   ├── producer.py               # Kafka event producer
│   ├── consumer.py               # Raw-event storage consumer
│   ├── analytics_consumer.py     # Real-time analytics consumer
│   └── forecasting.py            # Sequential forecasting models
├── scripts/                      # Testing and deployment automation
├── tests/
│   ├── unit/
│   └── integration/
├── images/                       # Supporting images for README.md
├── .env.example                  # Local environment template
├── docker-compose.yml            # Local application stack
├── compose.production.yml        # Production backend stack
├── Dockerfile                     # Application container
├── requirements.txt             # Python dependencies
└── README.md
```

---

## 3. Setup and Execution

### Prerequisites

- Git
- Docker Desktop or Docker Engine with Docker Compose
- At least 4 GB of available memory
- Python 3.11 (optional, for host-side testing)

Docker provides a reproducible environment containing all application services and dependencies. Kafka and PostgreSQL do not need to be installed separately.

### Step 1 — Clone the Repository

```bash
git clone https://github.com/violathadtanone/IDS706-Major-Assignment-Apache-Kafka-Real-Time-Streaming.git

cd IDS706-Major-Assignment-Apache-Kafka-Real-Time-Streaming
```

### Step 2 — Configure Environment Variables

```bash
cp .env.example .env
```

Update `POSTGRES_PASSWORD` in `.env` with a local password before starting the application.

The environment file also provides configurable simulation, Kafka, database, analytics, and retention settings.

| Configuration | Default |
|---|---|
| Simulation scenario | `normal` |
| Treatment-bed capacity | 6 |
| Simulation speed | 1 simulated minute per real second |
| Kafka topic | `hospital-patient-events` |
| Analytics rolling window | 60 simulated minutes |
| Dashboard port | 8501 |

Never commit the completed `.env` file or production credentials.

### Step 3 — Start the Complete Pipeline

Run the following command from the repository root:

```bash
docker compose \
  --profile simulator \
  --profile storage \
  --profile analytics \
  --profile dashboard \
  --profile ops \
  up --build -d
```

This command initializes and starts:

- Apache Kafka broker and topic initialization.
- PostgreSQL database and schema migrations.
- Synthetic patient event producer.
- Raw-event storage consumer.
- Real-time analytics and forecasting.
- Streamlit dashboard.

The producer continuously generates patient events until the application is stopped. Allow the pipeline to run for at least five real minutes to demonstrate continuous event generation.

### Step 4 — Access the Dashboard

Open the following URL in a browser:

**Local dashboard:** http://localhost:8501

The dashboard automatically refreshes as new events are generated and processed.

### Step 5 — Verify Application Services

```bash
docker compose --profile "*" ps
```

Monitor the producer and consumers:

```bash
docker compose logs --tail=50 simulator storage analytics
```

Verify that Streamlit is running:

```bash
curl http://localhost:8501/_stcore/health
```

Expected response:

```text
ok
```

### Step 6 — Verify Database Persistence

```bash
docker compose exec postgres \
  psql -U hospitalflow -d hospitalflow \
  -c "SELECT
        (SELECT COUNT(*) FROM raw_events) AS raw_events,
        (SELECT COUNT(*) FROM metrics_snapshots) AS metrics_snapshots;"
```

Both counts should increase as the pipeline processes new patient events.

### Step 7 — Stop the Application

```bash
docker compose --profile "*" down
```

Persistent Kafka, PostgreSQL, and simulator data are preserved.

Do not use `--volumes` unless you intentionally want to delete all persisted application data.

---

## 4. Overall Pipeline and System Architecture

### Architecture Diagram

![HospitalFlow Real-Time Patient Flow Architecture](images/HospitalFlow%20Real-Time%20Patient%20Flow%20Architecture.png)

HospitalFlow follows an event-driven architecture that separates data generation, event streaming, storage, stream processing, and visualization.

```mermaid
flowchart LR
    A["Python Patient Simulator"]
    B["Apache Kafka"]
    C["Storage Consumer"]
    D["Analytics Consumer"]
    E[("PostgreSQL Raw Events")]
    F[("PostgreSQL Derived Metrics")]
    G["Holt and Naive Forecasting"]
    H[("PostgreSQL Forecasts")]
    I["Streamlit Dashboard"]

    A -->|JSON events| B
    B --> C
    B --> D
    C --> E
    D --> F
    F --> G
    G --> H
    E --> I
    F --> I
    H --> I
```

### Pipeline Components

| Stage | Component | Responsibility |
|---|---|---|
| 1. Data generation | Python simulator | Generate continuous synthetic patient events |
| 2. Event streaming | Apache Kafka | Transport and retain patient events |
| 3. Raw-data persistence | Storage consumer | Validate and store original events |
| 4. Stream processing | Analytics consumer | Calculate real-time metrics and alerts |
| 5. Predictive analytics | Holt and naive models | Forecast short-term patient waiting times |
| 6. Data storage | PostgreSQL | Persist raw events, derived metrics, and forecasts |
| 7. Visualization | Streamlit and Plotly | Present operational intelligence through an interactive dashboard |

The storage and analytics consumers operate independently using separate Kafka consumer groups. Both receive events directly from Kafka, allowing raw-data persistence and real-time processing to operate independently.

### Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Simulation, event processing, and forecasting |
| Apache Kafka 4.4.0 | Real-time event streaming in KRaft mode |
| Confluent Kafka Python Client | Kafka producer and consumer interfaces |
| PostgreSQL 17 | Persistent raw and processed data storage |
| Psycopg | PostgreSQL connectivity and transactions |
| Streamlit | Interactive web application |
| Plotly | Operational and forecasting visualizations |
| Docker and Docker Compose | Containerization and reproducible environments |
| pytest | Automated testing |
| GitHub Actions | Continuous integration and deployment |
| GitHub Container Registry | Application image distribution |
| Google Compute Engine | Production backend infrastructure |
| Streamlit Community Cloud | Public dashboard hosting |

---

## 5. Synthetic Data Generation

The Python producer simulates patient journeys through an emergency department with limited treatment capacity.

### Patient Lifecycle

```mermaid
flowchart LR
    A[ARRIVED] --> B[TRIAGED]
    B --> C[WAITING]
    C --> D[IN_TREATMENT]
    D --> E[ADMITTED]
    D --> F[DISCHARGED]
```

Every patient status transition generates a structured Kafka event.

Patients are prioritized according to triage severity and arrival time. When all treatment beds are occupied, patients remain in the waiting room until capacity becomes available.

Both admission and discharge represent the completion of an emergency department visit and release the occupied treatment bed.

### Simulation Scenarios

| Scenario | Description |
|---|---|
| `normal` | Repeating normal-demand, peak-demand, and recovery periods |
| `busy` | 10 arrivals per simulated hour |
| `surge` | 20 arrivals per simulated hour |

The default treatment capacity is six beds. Arrival rates, patient characteristics, triage levels, treatment durations, and outcomes are generated synthetically.

An accelerated simulation clock allows several hours of emergency department activity to be observed within minutes.

### Event Schema

Each event contains 12 structured fields and is serialized as JSON before publication to Kafka.

| Field | Description |
|---|---|
| `event_id` | Unique event identifier |
| `patient_id` | Synthetic patient visit identifier |
| `emitted_at_utc` | Actual event emission timestamp |
| `simulated_at` | Simulated event timestamp |
| `event_type` | Type of patient event |
| `age_group` | Synthetic patient age category |
| `department` | Hospital department |
| `triage_level` | Patient priority level from 1 to 5 |
| `previous_status` | Previous patient status |
| `current_status` | Current patient status |
| `arrival_time_simulated` | Simulated arrival timestamp |
| `wait_time_minutes` | Recorded simulated waiting time |

The `patient_id` is used as the Kafka message key to ensure that events belonging to the same patient journey are consistently routed to the same partition, preserving their relative order. The `event_id` supports event deduplication.

The simulator also maintains a persistent SQLite checkpoint and event outbox to support restart recovery.

---

## 6. Apache Kafka Streaming

Apache Kafka serves as the central event-streaming platform connecting the producer to independent downstream consumers.

The broker operates in KRaft mode without requiring ZooKeeper.

### Kafka Configuration

| Parameter | Configuration |
|---|---|
| Topic | `hospital-patient-events` |
| Partitions | 1 |
| Replication factor | 1 |
| Message format | JSON |
| Message key | `patient_id` |
| Time-based retention | 72 hours |
| Size-based retention | 512 MiB per partition |
| Automatic topic creation | Disabled |

### Independent Consumer Groups

| Consumer Group | Responsibility |
|---|---|
| `hospital-storage` | Persist validated raw patient events |
| `hospital-analytics` | Calculate and persist derived operational metrics |

Separate consumer groups ensure that both consumers receive the event stream independently.

Kafka offsets are committed after successful database transactions. If processing fails before an offset is committed, the consumer can replay the event.

Unique event identifiers and idempotent database writes prevent duplicate persisted effects during replay.

This design provides at-least-once delivery with idempotent persistence rather than claiming end-to-end exactly-once processing.

---

## 7. PostgreSQL Data Storage

PostgreSQL provides persistent storage for both original patient events and the results of real-time stream processing.

### Main Database Tables

| Table | Purpose |
|---|---|
| `raw_events` | Original validated patient events and JSON payloads |
| `processed_events` | Analytics event tracking and deduplication |
| `analytics_state` | Latest patient state |
| `metrics_snapshots` | Persisted operational metrics and alerts |
| `forecast_model_state` | Sequential forecasting model state |
| `forecast_observations` | Historical waiting-time observations |
| `wait_forecasts` | Predictions, observed outcomes, and evaluation errors |
| `schema_migrations` | Applied database schema versions |

The storage consumer writes original events to `raw_events`, while the independent analytics consumer writes derived results to separate analytics tables.

This separation allows the dashboard to access processed metrics without recalculating the entire event history.

### Persistence and Data Retention

Kafka, PostgreSQL, and simulator state are stored in persistent Docker volumes.

Configurable retention policies limit storage growth:

- Raw events: 30 days.
- Analytics deduplication records: 7 days.
- Metric snapshots and forecasts: 30 days.
- Completed patient states: 30 days.
- Active patient states: retained until completion.

Database initialization and versioned migrations support reproducible deployments and consistent schema management.

---

## 8. Real-Time Stream Processing

The analytics consumer processes incoming Kafka events, maintains the latest patient state, and calculates operational indicators.

Derived results are persisted in PostgreSQL's `metrics_snapshots` table.

### Key Performance Indicators

| Metric | Definition |
|---|---|
| Active patients | Patients currently within the emergency department |
| Waiting-room count | Patients waiting for treatment |
| Average waiting time | Average recorded waiting time during the rolling analysis window |
| Bed utilization | Occupied treatment beds divided by configured capacity |
| ED throughput | Admissions and discharges during the rolling analysis window |
| Oldest waiting time | Elapsed waiting time of the longest-waiting patient |
| Forecasted waiting time | Predicted future average waiting time |

The default rolling analysis window is 60 simulated minutes.

### Congestion and Capacity Alerts

The analytics pipeline identifies operational pressure when:

- All treatment beds are occupied.
- The waiting-room population reaches its configured congestion threshold.
- The oldest patient wait reaches the configured maximum waiting-time threshold.

Alert conditions and their supporting metrics are persisted alongside the derived snapshots and displayed on the dashboard.

---

## 9. Sequential Modeling and Forecasting

HospitalFlow includes an optional sequential modeling component that forecasts short-term emergency department waiting times.

### Forecasting Method

Holt's linear trend method is used to model both the current level and evolving trend of average waiting time.

The forecasting configuration includes:

| Parameter | Value |
|---|---|
| Observation interval | 5 simulated minutes |
| Forecast horizons | +15 and +30 simulated minutes |
| Minimum historical observations | 6 |
| Level smoothing parameter | 0.3 |
| Trend smoothing parameter | 0.1 |
| Comparison model | Last-observation naive baseline |

The forecast worker operates separately from mandatory event analytics, preventing forecasting failures from interrupting the primary stream-processing pipeline.

### Model Evaluation

Forecast accuracy is evaluated using chronological walk-forward comparisons between predicted and subsequently observed waiting times.

Two evaluation metrics are used:

- **MAE:** Mean Absolute Error.
- **RMSE:** Root Mean Squared Error.

Both models are evaluated against matched out-of-sample observations.

### Historical Evaluation Results

| Horizon | Model | MAE | RMSE |
|---|---|---:|---:|
| +15 minutes | Holt linear trend | 411.32 | 687.46 |
| +15 minutes | Naive baseline | 293.97 | 536.92 |
| +30 minutes | Holt linear trend | 620.29 | 1,005.14 |
| +30 minutes | Naive baseline | 480.12 | 797.40 |

All error values are expressed in simulated minutes.

In this historical synthetic-data evaluation, the naive baseline outperformed Holt's linear trend model at both forecast horizons.

These results demonstrate the importance of evaluating predictive models against simple baselines rather than assuming that a more complex model provides better performance.

Forecasts, observations, and evaluation results are persisted in PostgreSQL and displayed on the dashboard. The live evaluation may differ as additional observations become available.

This component demonstrates sequential modeling and predictive analytics rather than validated clinical forecasting.

---

## 10. Interactive Dashboard

The Streamlit dashboard provides a centralized view of emergency department operations using persisted PostgreSQL data.

It does not consume Kafka events directly.

### Dashboard Preview

<!-- PLACEHOLDER: Insert a screenshot of the verified public dashboard. -->

<!-- ![HospitalFlow Dashboard](docs/images/hospitalflow-dashboard.png) -->

### Dashboard Features

**Operational Overview**

- Active patients.
- Waiting-room population.
- Rolling average waiting time.
- Treatment-bed utilization.
- Emergency department throughput.
- Forecasted waiting time.

**Operational Visualizations**

- Active and waiting patient trends.
- Patient status distribution.
- Treatment-bed utilization.
- Admissions and discharges.

**Predictive Analytics**

- Historical waiting-time observations.
- Holt and naive forecasts.
- +15 and +30 minute forecast horizons.
- MAE and RMSE model comparisons.

**Real-Time Monitoring**

- Recent synthetic patient events.
- Capacity and congestion alerts.
- Data freshness and pipeline latency.
- Actual and simulated timestamps.
- Automatic refresh with pause/resume control.

### Refresh Configuration

| Dashboard Section | Refresh Interval |
|---|---:|
| Operational overview and KPIs | 3 seconds |
| Recent event feed | 5 seconds |
| Operational and forecasting charts | 90 seconds |

The dashboard distinguishes between live, stale, awaiting-data, and offline states rather than presenting misleading fallback metrics when data is unavailable.

---

## 11. Cloud Deployment and CI/CD

HospitalFlow uses a distributed deployment architecture that separates the persistent streaming backend from the public web application.

### Backend — Google Compute Engine

The persistent backend is configured on a Google Cloud virtual machine.

| Component | Configuration |
|---|---|
| Operating system | Ubuntu 24.04 LTS |
| Machine type | e2-standard-2 |
| CPU | 2 vCPU |
| Memory | 8 GB |
| Persistent storage | 50 GB |
| Container runtime | Docker Engine and Docker Compose |
| Network | Static external IPv4 with restricted firewall rules |

The VM hosts Kafka, PostgreSQL, the simulator, and the storage and analytics consumers.

### Frontend — Streamlit Community Cloud

The public dashboard is designed to run independently on Streamlit Community Cloud.

| Setting | Configuration |
|---|---|
| Repository branch | `main` |
| Application entry point | `app/dashboard.py` |
| Python version | 3.11 |
| Database connection | PostgreSQL over verified TLS |
| Database permissions | Read-only dashboard role |

Separating the dashboard from the streaming backend allows the backend to continue processing events independently of dashboard sessions.

### Continuous Integration and Deployment

GitHub Actions automates the following workflow:

1. Run Python unit tests.
2. Build the Docker application image.
3. Execute an isolated end-to-end smoke test.
4. Publish the commit-specific image to GitHub Container Registry.
5. Deploy the verified image to Google Compute Engine when deployment is enabled.
6. Verify backend service health and data freshness.

Deployment uses immutable commit-specific image tags, verified SSH host authentication, and rollback safeguards.

### Security

Production security measures include:

- Private Kafka networking.
- PostgreSQL TLS encryption and server certificate verification.
- Firewall restrictions for dashboard database access.
- Separate read-only database credentials for Streamlit.
- SSH key authentication with root and password login disabled.
- GitHub Actions secrets and Streamlit secrets management.
- Restricted production environment file permissions.
- Synthetic-only patient information.

The deployment is intended for a temporary academic demonstration. Cloud resources will be removed after grading or within the planned 30-day hosting period.

**Deployment status:** The streaming backend is successfully deployed on Google Compute Engine through GitHub Actions. The public dashboard is hosted on Streamlit Community Cloud, with final end-to-end verification in progress.

---

## 12. Testing and Validation

The project uses automated unit tests, integration tests, and isolated end-to-end smoke tests to validate application functionality and reliability.

### Run Unit Tests

```bash
python3.11 -m venv .venv

source .venv/bin/activate

python -m pip install -r requirements.txt

python -m pytest -q tests/unit
```

### Run End-to-End Smoke Tests

```bash
docker build -t hospitalflow-app:local-test . && \
HOSPITALFLOW_APP_IMAGE=hospitalflow-app:local-test \
bash scripts/ci_smoke.sh
```

The smoke test creates an isolated Docker environment and removes its own disposable resources after execution.