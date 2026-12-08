# HospitalFlow — Real-Time Hospital Patient Flow and Capacity Monitoring

> **Public dashboard (planned):** `https://<fixed-dashboard-hostname>/` — not deployed yet.

HospitalFlow is a university project proposal for a real-time streaming pipeline that simulates emergency department patient journeys and monitors patient flow, waiting times, treatment-bed utilization, throughput, and congestion. It uses synthetic data only; no external APIs, API keys, or real patient information are required.

## Proposed architecture

Python 3.11 services in Docker Compose will connect to a single-node Apache Kafka broker in KRaft mode and PostgreSQL. A stateful simulator and Kafka producer publish JSON patient status transitions to `hospital-patient-events`, keyed by `patient_id`. Independent consumer groups persist raw events and calculate/persist derived stream metrics. A Streamlit and Plotly dashboard reads the resulting tables and will show data freshness and a stale-data warning.

See [docs/architecture.md](docs/architecture.md) for the architecture diagram, event schema, lifecycle rules, and metric definitions.

## Implementation status

**Phase 0 — Architecture and project setup: in progress.** Architecture, grading-requirement traceability, and phase acceptance criteria are being documented. No Kafka infrastructure, simulator, consumers, dashboard, or deployment has been implemented. See [docs/progress.md](docs/progress.md) for status and blockers.

## Planned repository structure

```text
.
├── app/
│   └── dashboard.py                 # Streamlit/Plotly dashboard
├── docs/
│   ├── architecture.md              # Architecture, event contract, and metrics
│   ├── progress.md                  # Phase tracker and acceptance criteria
│   └── requirements.md              # Grading-requirement traceability
├── hospitalflow/
│   ├── config.py                    # Environment-based configuration
│   ├── events.py                    # Shared event schema/validation
│   ├── simulator.py                 # Stateful synthetic patient journeys
│   ├── producer.py                  # Kafka event producer
│   ├── storage_consumer.py          # Raw-event PostgreSQL consumer
│   └── analytics_consumer.py        # Independent metrics consumer
├── tests/
│   ├── unit/
│   └── integration/
├── .env.example                     # Safe configuration template
├── Dockerfile
├── docker-compose.yml
├── requirements.txt                 # Pinned Python dependencies
└── README.md
```

This is a proposed layout; most listed files do not exist yet.

## Prerequisites and planned local setup

Docker Desktop is the current local-environment prerequisite. It must be installed and running on the development machine before the Docker Compose infrastructure phase; it is not currently available in the inspected environment. Python 3.11 will run inside the application containers. No system software was installed during Phase 0.

After infrastructure is implemented, the intended local workflow is one command to start the Compose stack and a documented command to start the producer. The producer will run continuously until stopped by default, with a configurable finite-duration mode for tests. Exact commands will be added when those components exist.

Credentials will be supplied through local environment configuration or deployment secrets, never committed. `.env.example` will contain placeholders only.

## Deployment plan

Preferred: deploy the complete Compose stack, including persistent producer/consumer workers and PostgreSQL storage, to an always-on cloud host. Publish Streamlit at a fixed HTTPS hostname; keep Kafka and PostgreSQL private and expose only the dashboard through HTTPS. Cloud provisioning, DNS, TLS, and the final public URL are not part of Phase 0.

Alternative: host the Streamlit dashboard on Streamlit Community Cloud and run Kafka, PostgreSQL, and persistent workers on a separate always-on host. This requires securely connecting the dashboard to the separately hosted database. Streamlit Community Cloud is not the home for the persistent Kafka workers.

## Documentation

- [Architecture](docs/architecture.md)
- [Grading requirement traceability](docs/requirements.md)
- [Progress, acceptance criteria, risks, and blockers](docs/progress.md)
