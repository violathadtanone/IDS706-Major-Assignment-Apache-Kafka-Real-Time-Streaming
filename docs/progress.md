# HospitalFlow Progress Tracker

## Current status

**Current phase: Phase 6D.3 — Streamlit and single-VM backend compatibility**

**Phase status: implementation and isolated runtime verification complete; cloud deployment setup remains pending.**

**Overall implementation: Phases 0–5 complete; Phase 6C.3 CI accepted; no cloud resources provisioned.**

The analytics consumer was restarted in isolation after repeated Kafka GroupCoordinator timeouts; no offsets or database state were reset. Afterwards both storage and analytics groups were Stable with one member and zero Kafka lag. The latest integrity query observed 25,847 raw events, processed events, and snapshots, with zero unmatched raw events; analytics logs showed continuing commits and no recent coordinator errors. No reproducible application-code defect was found.

Phase 6D.3 supports optional `verify-ca`/`verify-full` PostgreSQL connections (including inline PEM CA secrets), a constrained read-only dashboard role, TLS-only production PostgreSQL access, and backend-only production Compose. Runtime validation passed: unit tests (**60 passed**), both Compose configurations, and the full isolated CI smoke test. The smoke-test readiness bound is six minutes to tolerate local Docker startup latency. An isolated production test exposed and fixed PostgreSQL's inaccessible published port on the internal-only network by adding a dedicated PostgreSQL ingress network; TLS IP-SAN verification, hostname/CA rejection, migration/role setup, read-only permissions, and non-TLS rejection were then verified. Deployment verification now supplies the database password for SCRAM-authenticated local `psql` checks.

The normal simulator profile now cycles through six hours at 4 arrivals/hour, one bounded peak hour at 10/hour, and one recovery hour at 2/hour. SQLite checkpoint/outbox writes persist patient state and stable event IDs before Kafka publication. Startup imported 1,171 still-active legacy patients from raw history into the existing checkpoint; existing Kafka and PostgreSQL volumes were preserved.

The primary failure was reproduced from live logs: analytics repeatedly crashed when legacy state reached 11 occupied beds against a configured capacity of six. Utilization now reports genuine over-capacity values instead of terminating analytics. Four focused test modules passed (**20 passed**). The prior retention integration test passed and migrations 002/003 were already applied to the existing database.

The consolidated live check exercised an actual 15-second storage-consumer outage. Storage lag grew from zero to 13 messages while the producer advanced Kafka's log end and analytics progressed independently from offset 13,389 to 14,061. After storage restarted, it caught up to log end with zero lag; at the final integrity query, all 18,154 raw-event IDs were unique. A graceful simulator restart retained run ID `a88659c764be411bbf8c99ed3a8c2593`, continued event sequence 1,341→1,365, kept its outbox empty, and continued publishing. Both consumer groups subsequently caught up to the topic (lag zero).

At 09:03 UTC, the newest persisted snapshot measured **0.065 seconds** pipeline latency, with 1,046 active patients, 1,039 waiting, and 6/6 treatment beds occupied. The dashboard health endpoint returned HTTP 200 / `ok`; its accepted KPI and event refreshes remain three and five seconds. Existing legacy congestion is still visible and is not capped or altered. Forecast backfill had 3,477 pending snapshots; tuning the separate worker to batches of 100 with a one-second retry reduced this to two, with the newest forecast observation within five simulated minutes of the current snapshot. Evaluation remains genuine: naive MAE/RMSE were 293.97/536.92 minutes at 15 minutes and 480.12/797.40 at 30 minutes, beating Holt's 411.32/687.46 and 620.29/1,005.14 across 2,852/2,849 evaluated observations.

Backend-only production Compose, SHA-tagged GHCR CI/CD, migration, TLS, read-only-role, health-check, and rollback configuration are prepared. Deployment did not run: no host, TLS certificate, Streamlit secrets, or deployment secrets have been configured. README remains unchanged as requested.

## Implementation phases and acceptance criteria

| Phase | Scope | Acceptance criteria | Status |
|---|---|---|---|
| 0. Architecture and project setup | Architecture, requirements traceability, repository plan, setup/deployment plan | `README.md`, `docs/architecture.md`, `docs/requirements.md`, and this tracker document the approved design, all provided grading requirements, phase criteria, risks, blockers, and repository layout. No future-phase code or infrastructure is introduced. | Complete — approved |
| 1. Kafka and database infrastructure | Compose services, single-node KRaft broker, PostgreSQL, topic and health/readiness | Docker Desktop runs the stack from documented commands; Kafka topic `hospital-patient-events` is available; PostgreSQL is healthy with persistent data; Kafka/PostgreSQL are private to the Compose network. | Complete — Compose healthy; Kafka round-trip passed; schema and restart persistence verified; Python image built |
| 2. Synthetic patient simulator and producer | Stateful local simulator and Python Kafka producer | One documented command starts continuous publishing until stopped; configurable finite-duration mode supports tests; a run lasting at least five real minutes emits structured JSON transition events; each patient message is keyed by `patient_id`; simulated timestamps and real UTC emission timestamps are distinct. | Complete — 12 unit tests and 2 live Kafka tests passed; five-minute run verified |
| 3. Kafka consumer and raw event storage | Independent storage consumer and PostgreSQL raw table | Storage consumer has a group independent of analytics; consumes events and stores all required event data; unique event IDs make replay idempotent; database writes happen before offset commits. | Complete — 17 unit tests and targeted Kafka/PostgreSQL integration passed; restart recovery and Compose simulator coexistence verified |
| 4. Stream processing and derived metrics | Independent analytics consumer, persistent state, metric snapshots, integrated forecasting bonus | Analytics independently consumes and deduplicates events, persists patient state and exact metric snapshots transactionally, recovers offsets/state after restart, and records regular-grid Holt/naive forecasts with chronological out-of-sample evaluation. Forecast failure cannot block mandatory metrics. | Complete — migration idempotence, 34 unit tests, isolated integration/restart checks, and Compose co-run passed |
| 5. Streamlit dashboard | Auto-refresh UI, summaries, charts, freshness display | Dashboard shows six persisted KPIs, four operational charts, alerts, event feed, both forecast horizons, matched evaluation results, and refreshes automatically. | Complete — seven focused tests passed; browser, HTTP health, live data, and refresh verified |
| 6. Integration testing and deployment | End-to-end tests, persistent host, public HTTPS endpoint | A reproducible end-to-end run demonstrates event generation, raw storage, analytics, dashboard data, and restart/replay safety. Always-on deployment exposes a working fixed HTTPS dashboard URL while keeping Kafka private and workers persistent. | Phase 6C.3 CI accepted. Phase 6D.3 runtime verification complete. GCE and Streamlit Community Cloud setup remains manual; deployment stays gated. |
| 7. Documentation and submission | Reproducibility and handoff | README, architecture diagram, setup/run instructions, tracker, and requirement evidence are accurate; no credentials or real patient data are committed; public URL is recorded after deployment. | Not started |
| 8. Optional bonus sequential modeling | Bonus is included in Phase 4 per updated scope | No separate phase; forecasting remains optional to mandatory event processing and is exposed through persisted tables for Phase 5. | Integrated into Phase 4 |

## Phase 0 acceptance review

| Criterion | Result |
|---|---|
| Architecture and data flow documented, including Mermaid diagram | Prepared in `docs/architecture.md`; not runtime-validated |
| Event fields and UTC-versus-simulation-time semantics documented | Prepared in `docs/architecture.md` |
| ED lifecycle, terminal behavior, bed release, and metric definitions documented | Prepared in `docs/architecture.md` |
| Traceability matrix covers the grading requirements supplied by the user | Prepared in `docs/requirements.md`; no additional professor requirements inferred |
| Proposed repository structure and Docker Desktop prerequisite documented | Prepared in README and architecture documentation |
| Deployment options, persistent workers, future freshness/stale-data behavior documented | Prepared in README and architecture documentation; no cloud resources provisioned |
| README identifies project, overview, architecture, status, and future URL placeholder at top | Prepared; deployment remains incomplete |
| Phase 0 only; no future phases implemented | Met by scope: documentation only |
| Existing `.gitignore` edits preserved | Met: no `.gitignore` modifications made during Phase 0 |

Phase 0 was approved. No tests were applicable to its documentation-only scope.

## Risks, assumptions, and blockers

| Item | Impact / response |
|---|---|
| Docker CLI is not on the session's default PATH | Docker Desktop's bundled CLI works when its `Resources/bin` directory is temporarily added to PATH; no system settings were changed. |
| Cloud provider, budget, domain, and fixed hostname are not selected | Blocks provisioning and publishing the required public HTTPS dashboard URL. Decide before deployment; no resources have been provisioned. |
| Always-on hosting and persistent storage incur availability/cost considerations | Choose a host with durable storage and persistent background services; test restart recovery and disclose any free-tier limitations. |
| Metric windows and alert thresholds need concrete values | Architecture defines intended behavior but leaves window sizes and thresholds configurable; select documented defaults and test boundary cases during analytics implementation. |
| Legacy database contains a large active waiting backlog | The simulator recovered 1,171 active patients and the latest snapshot showed 1,075 waiting with all six treatment beds occupied. This genuine legacy backlog remains visible; the sustainable default profile supplies normal, peak, and recovery periods and no records or metrics were changed to improve appearance. |
| Single-node Kafka has no broker redundancy | Appropriate for a minimal educational/demo setup, not production high availability. |
| Temporary Kafka coordinator timeouts | The running analytics group recovered after a targeted consumer restart, without changing offsets or database state. Both groups are now Stable and caught up; continue monitoring after deployment. |
| University grading details beyond the requirements provided are unknown | Traceability is limited to the explicit requirements in the approved task; review against any separate rubric when available. |
| Synthetic population and event volumes are demonstration-scale | Tune arrival rates, clock acceleration, and finite bed capacity to make five-minute demonstrations visibly useful without pretending to represent real hospital operations. |

## Next action

Before enabling deployment, provision the temporary GCE VM, install its TLS certificate and restricted firewall rules, configure Streamlit secrets and GitHub SSH deployment secrets, then verify the public dashboard. Keep deployment disabled and README unchanged until that setup is complete.
