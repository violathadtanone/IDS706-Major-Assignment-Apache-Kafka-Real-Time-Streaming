# HospitalFlow Architecture

## Scope and status

This document records the approved architecture and verified implementation state. Phase 0 began as a design-only phase; later implementation phases are tracked in `docs/progress.md`.

## System architecture

```mermaid
flowchart LR
    SIM["Stateful synthetic patient simulator<br/>accelerated clinical clock"]
    PROD["Python Kafka producer<br/>key = patient_id"]
    KAFKA["Apache Kafka, single-node KRaft<br/>hospital-patient-events"]
    STORE["Raw-event storage consumer<br/>independent consumer group"]
    ANALYTICS["Stream analytics consumer<br/>independent consumer group"]
    PG[("PostgreSQL<br/>raw_events")]
    STATE[("PostgreSQL<br/>analytics_state + processed_events")]
    METRICS[("PostgreSQL<br/>metrics_snapshots")]
    FORECAST["Regular-grid Holt trend forecaster<br/>15- and 30-minute horizons"]
    FORECASTS[("PostgreSQL<br/>forecast observations + forecasts")]
    DASH["Streamlit + Plotly dashboard<br/>automatic refresh"]
    FRESH["Data freshness indicator<br/>and stale-data warning"]

    SIM -->|"status transition JSON"| PROD
    PROD -->|"event key: patient_id"| KAFKA
    KAFKA -->|"group: hospitalflow-storage"| STORE
    KAFKA -->|"group: hospitalflow-analytics"| ANALYTICS
    STORE -->|"idempotent insert; commit after write"| PG
    ANALYTICS -->|"transactional state + dedupe"| STATE
    ANALYTICS -->|"derived metric snapshots"| METRICS
    METRICS -->|"5-minute simulated-time observations"| FORECAST
    FORECAST -->|"persist model state, forecasts, and evaluations"| FORECASTS
    PG --> DASH
    METRICS --> DASH
    FORECASTS --> DASH
    DASH --> FRESH
```

Local development will use Docker Compose: the broker, PostgreSQL, producer, both consumers, and dashboard share a private Compose network. Only the dashboard is intended to be publicly reachable in a cloud deployment. Kafka and PostgreSQL will not be exposed publicly. PostgreSQL data will use persistent storage.

## Data flow and reliability

1. The simulator advances an accelerated **simulation clock** and creates patient status transitions.
2. The producer adds the actual UTC **emission timestamp**, serializes the event as JSON, and publishes it to `hospital-patient-events`, using `patient_id` as the Kafka message key.
3. Independent consumer groups read the topic. The storage consumer inserts the complete event into `raw_events`; the analytics consumer updates persistent patient/processing state and writes metric snapshots.
4. Each database write is replay-safe using a unique event ID and transactional deduplication. Consumers commit Kafka offsets only after the corresponding database transaction succeeds.
5. The analytics consumer records mandatory metrics before attempting optional forecasting. Forecast failures are logged and retried without interrupting event processing.
6. Forecast observations are sampled at regular five-simulated-minute intervals from persisted snapshots. Holt's linear trend and a last-observation baseline produce 15- and 30-minute predictions; forecasts are evaluated only after their target observation is available.
7. The dashboard reads raw, derived, and forecast tables, refreshes automatically, and displays the age of the latest successfully processed event. It will show a visible warning when data is older than a documented configurable threshold.

This is an at-least-once delivery design with idempotent database effects, not a claim of end-to-end exactly-once processing.

## Event contract

Each Kafka value is a JSON object with the following fields. `emitted_at_utc` is the actual UTC time the producer emits the event and is used to measure pipeline freshness/latency. `simulated_at` is the accelerated clinical time and is used for patient wait and stay calculations; it must not be mistaken for wall-clock emission time.

| Field | Type | Meaning |
|---|---|---|
| `event_id` | string (UUID) | Stable unique identity for replay-safe persistence. |
| `patient_id` | string | Synthetic identifier; also the Kafka message key. |
| `emitted_at_utc` | string (ISO 8601 UTC) | Real wall-clock time at producer emission. |
| `simulated_at` | string (ISO 8601 with UTC offset) | Accelerated simulation time of this transition. |
| `event_type` | string | Transition category; initially `STATUS_TRANSITION`. |
| `age_group` | string | Synthetic age band, not a date of birth. |
| `department` | string | Synthetic destination/department label. |
| `triage_level` | integer | Synthetic triage priority, defined consistently by the simulator. |
| `previous_status` | string or null | Status before this transition; null for arrival. |
| `current_status` | string | Status after this transition. |
| `arrival_time_simulated` | string (ISO 8601 with UTC offset) | Simulation-clock arrival time for this visit. |
| `wait_time_minutes` | number or null | Simulated minutes waited before treatment starts; null when not yet known/not applicable. |

The schema has more than the minimum six structured fields. The schema and definitions will be shared by producer and consumers rather than independently redefined.

## Patient lifecycle and capacity rules

The expected lifecycle is:

```text
ARRIVED → TRIAGED → WAITING → IN_TREATMENT → ADMITTED
                                           ↘ DISCHARGED
```

- Every status transition emits one event.
- Treatment beds are finite and configurable. A patient can enter `IN_TREATMENT` only when a bed is available.
- The simulator models arrival variability, triage-priority scheduling, and severity-related treatment durations. Waits and treatment durations use accelerated simulation time.
- `ADMITTED` means the patient leaves the emergency department (ED) for inpatient care. Both `ADMITTED` and `DISCHARGED` are terminal for the ED visit: either transition releases the ED treatment bed and removes the patient from the active ED population.
- The simulation is continuous by default until stopped. A configurable finite-duration mode supports tests and demonstrations, including runs of at least five real minutes.
- All patient data is generated locally. No real patient information, external data source, API, or API key is needed.

## Database design

The initial design uses one PostgreSQL database and logically separate tables:

| Table | Purpose |
|---|---|
| `raw_events` | Append-only event history, unique on `event_id`, retaining queryable fields and/or the original JSON payload. |
| `analytics_state` | Current ED status and simulated arrival/treatment details per patient, persisted so analytics can resume after restart. |
| `processed_events` | Event IDs applied to analytics state, enabling deduplication and replay safety. |
| `metrics_snapshots` | Timestamped derived metric values for dashboard queries and historical charts. |
| `forecast_model_state` | Persisted Holt level, trend, observation count, and update time for incremental forecasts. |
| `forecast_observations` | Regular-grid simulated-time wait observations, including carried-forward markers and source snapshots. |
| `wait_forecasts` | Holt and naive predictions, target times, observed values, and out-of-sample absolute/squared errors. |

The storage consumer and analytics consumer use independent Kafka consumer groups. The analytics consumer records state, processed event IDs, and affected snapshots transactionally. Forecast state and results persist in PostgreSQL separately; forecast processing is isolated from mandatory metrics.

## Derived metrics and dashboard

The following initial definitions make the planned analytics observable and testable; exact window lengths and alert thresholds will be configurable and documented with the implementation.

| Metric | Initial definition |
|---|---|
| Active patient count | Patients currently in `ARRIVED`, `TRIAGED`, `WAITING`, or `IN_TREATMENT`; terminal ED statuses are excluded. |
| Rolling average waiting time | Average simulated wait of patients starting `IN_TREATMENT` within a trailing simulation-time window. |
| Treatment bed occupancy | Current patients in `IN_TREATMENT`, shown as occupied beds / configured ED treatment beds and as a percentage. |
| Patient throughput | ED visits reaching `ADMITTED` or `DISCHARGED` within a trailing simulation-time window. |
| Waiting-room congestion | Current number of patients in `WAITING`, displayed alongside treatment-bed capacity and oldest simulated wait. |
| Capacity alerts | Alert when configured occupancy or oldest-wait threshold is reached; clear when the condition no longer holds. |
| Data freshness | Real elapsed time since the most recently processed event, measured from `emitted_at_utc`; show a stale-data warning after a configurable threshold. |

### Optional sequential forecasting

The bonus forecaster uses Holt's linear trend exponential smoothing on five-minute, regular-grid observations sampled from historical analytics snapshots. It requires six non-null observations by default, persists incremental model state, and produces nonnegative predictions 15 and 30 simulated minutes ahead. A last-observed-value baseline is stored alongside Holt predictions. MAE and RMSE are computed from chronological out-of-sample forecasts only, after matching target observations become available. Forecast processing failures do not block mandatory analytics.

The Streamlit dashboard will automatically refresh, show at least three summary metrics, at least three meaningful charts, and persisted derived stream-processing results. These are future implementation requirements, not completed features.

## Deployment options

**Preferred — complete stack on an always-on cloud host:** Run the Compose stack on a persistent VM/host. Keep Kafka and PostgreSQL on a private network, retain the PostgreSQL data volume, and publish only Streamlit behind HTTPS at a fixed hostname. Configure workers with restart policies so producer and consumers persist across dashboard/browser sessions and restart after host/service restarts. A provider, budget, domain/DNS, TLS setup, and hostname remain undecided; no resources have been provisioned.

**Alternative — Streamlit Community Cloud dashboard:** Deploy only the Streamlit frontend there, while Kafka, PostgreSQL, and persistent producer/consumer workers remain on an always-on host. Secure dashboard-to-database connectivity with TLS and deployment secrets; do not make Kafka public. This option has more networking and availability dependencies.

## Proposed repository layout

```text
app/dashboard.py
docs/architecture.md
docs/progress.md
docs/requirements.md
hospitalflow/config.py
hospitalflow/events.py
hospitalflow/simulator.py
hospitalflow/producer.py
hospitalflow/storage_consumer.py
hospitalflow/analytics_consumer.py
tests/unit/
tests/integration/
.env.example
Dockerfile
docker-compose.yml
requirements.txt
README.md
```

This is a target layout, not a list of files already implemented. Use a simple pinned `requirements.txt`; do not add a package manager or dependency until implementation needs it.
