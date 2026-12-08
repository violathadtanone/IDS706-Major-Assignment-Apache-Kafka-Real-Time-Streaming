# HospitalFlow Progress Tracker

## Current status

**Current phase: Phase 5 — Streamlit Dashboard**  
**Phase status: Complete — local dashboard, live refresh, analytics, and forecasting verified.**  
**Overall implementation: Phases 0–5 complete; public deployment remains.**

The 300-second normal run delivered 102 events for 22 patients; 15 journeys completed, maximum occupancy was six beds, and all 102 Kafka deliveries were acknowledged. Temporary integration topics were removed.

The `hospital-storage` consumer validates events, persists raw rows transactionally, and commits Kafka offsets only after database commits. Its isolated integration test stored three rows from three distinct events plus a duplicate, then verified committed-offset recovery after restart. The Compose simulator/storage check persisted all 53 observed events; test rows, temporary topics, and worker containers were removed. The raw table is empty after cleanup.

The approved stack is Python 3.11 in Docker, single-node Kafka in KRaft mode, PostgreSQL, Docker Compose, `confluent-kafka`, Streamlit, and Plotly. Dependencies will use a simple pinned `requirements.txt`. The simulator is planned to run continuously by default, with configurable finite duration, and to distinguish UTC event-emission time from accelerated simulation time.

Phase 4 adds the independent `hospital-analytics` consumer, transactional patient-state/metric snapshots, and an isolated optional Holt-trend forecaster with a naive baseline. The additive migration re-applied twice successfully to the existing PostgreSQL volume. The 34-test unit suite and isolated Kafka/PostgreSQL integration test passed. The integration test verified replay deduplication, separate consumer groups, restart/offset recovery, exact deterministic metrics, persisted 15/30-minute forecasts, and out-of-sample evaluation. A balanced 37.5-second Compose co-run delivered and stored all 17 events, wrote 17 snapshots, and shut down cleanly; generated rows and its temporary topic were removed.

Phase 5 adds a read-only Streamlit dashboard with the navy/blue light theme, six persisted KPIs, alerts, four operational charts, matched Holt/naive forecast comparisons, and a recent event feed. Seven focused tests passed. Browser verification confirmed the app renders and refreshes without manual reload; the emitted-event timestamp advanced during a five-second check. The dashboard health endpoint returned `ok`, and all six Compose services remained running. A live database sample showed 46 active patients, 37 waiting, 49.14 simulated minutes rolling average wait, 6/6 occupied beds, and 6 visits throughput. At simulated forecast origin 19:25 UTC, the +15/+30-minute Holt predictions were 18.17/12.67 minutes and the naive predictions were 35.62/35.62 minutes. Persisted evaluation covered 193 matched 15-minute and 190 matched 30-minute observations per model; latest 15-minute MAE/RMSE were 6.97/10.59 minutes for Holt and 4.66/7.54 for naive, while 30-minute values were 11.02/16.42 for Holt and 7.88/11.80 for naive. The dashboard uses `PYTHONPATH=/app` so its Streamlit script can import the project package. A focused UI refinement separates summary (3s), event (5s), operations (9s), and forecast (12s) refreshes in stable container slots. Fresh-browser verification showed all five charts, populated event rows, live metrics and forecasts across repeated refreshes; a Plotly count briefly rose to nine once during chart replacement and settled back to five, without accumulation, and Zoom/scroll remained usable. The busy simulation currently produces waits exceeding 56 simulated hours; values were not capped, and sustainable default arrival/clock settings should be selected during Phase 6.

The final UI refinement replaces external fragment slots with two direct refresh fragments: live status/KPIs/alerts every three seconds, and all charts, forecasts, and the event table every 18 seconds. Twelve focused dashboard tests passed. A fresh browser check across two chart refresh cycles showed exactly five charts visible at every sample; Plotly temporarily retained hidden replacement nodes (up to ten DOM plot elements), then settled to five. Zoom remained available, the operational heading stayed at the same scroll position, pausing held the last-event timestamp, and resuming advanced it. Nine recent event rows had nine distinct stable `PT-` display tokens; event tables label simulated time separately from received UTC. Executive, operational, and predictive screenshots were captured. One Plotly/NumPy serializer exception appeared once during initial startup after image recreation; it did not recur during subsequent refresh cycles.

## Implementation phases and acceptance criteria

| Phase | Scope | Acceptance criteria | Status |
|---|---|---|---|
| 0. Architecture and project setup | Architecture, requirements traceability, repository plan, setup/deployment plan | `README.md`, `docs/architecture.md`, `docs/requirements.md`, and this tracker document the approved design, all provided grading requirements, phase criteria, risks, blockers, and repository layout. No future-phase code or infrastructure is introduced. | Complete — approved |
| 1. Kafka and database infrastructure | Compose services, single-node KRaft broker, PostgreSQL, topic and health/readiness | Docker Desktop runs the stack from documented commands; Kafka topic `hospital-patient-events` is available; PostgreSQL is healthy with persistent data; Kafka/PostgreSQL are private to the Compose network. | Complete — Compose healthy; Kafka round-trip passed; schema and restart persistence verified; Python image built |
| 2. Synthetic patient simulator and producer | Stateful local simulator and Python Kafka producer | One documented command starts continuous publishing until stopped; configurable finite-duration mode supports tests; a run lasting at least five real minutes emits structured JSON transition events; each patient message is keyed by `patient_id`; simulated timestamps and real UTC emission timestamps are distinct. | Complete — 12 unit tests and 2 live Kafka tests passed; five-minute run verified |
| 3. Kafka consumer and raw event storage | Independent storage consumer and PostgreSQL raw table | Storage consumer has a group independent of analytics; consumes events and stores all required event data; unique event IDs make replay idempotent; database writes happen before offset commits. | Complete — 17 unit tests and targeted Kafka/PostgreSQL integration passed; restart recovery and Compose simulator coexistence verified |
| 4. Stream processing and derived metrics | Independent analytics consumer, persistent state, metric snapshots, integrated forecasting bonus | Analytics independently consumes and deduplicates events, persists patient state and exact metric snapshots transactionally, recovers offsets/state after restart, and records regular-grid Holt/naive forecasts with chronological out-of-sample evaluation. Forecast failure cannot block mandatory metrics. | Complete — migration idempotence, 34 unit tests, isolated integration/restart checks, and Compose co-run passed |
| 5. Streamlit dashboard | Auto-refresh UI, summaries, charts, freshness display | Dashboard shows six persisted KPIs, four operational charts, alerts, event feed, both forecast horizons, matched evaluation results, and refreshes automatically. | Complete — seven focused tests passed; browser, HTTP health, live data, and refresh verified |
| 6. Integration testing and deployment | End-to-end tests, persistent host, public HTTPS endpoint | A reproducible end-to-end run demonstrates event generation, raw storage, analytics, dashboard data, and restart/replay safety. Always-on deployment exposes a working fixed HTTPS dashboard URL while keeping Kafka/database private and workers persistent. | Not started |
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
| Extreme surge at 60 simulated minutes per real second exceeded single-process analytics throughput in an exploratory co-run | Produced events accumulated faster than analytics snapshots were written. Test rows and the isolated topic were removed; a balanced busy scenario at 1 simulated minute per real second drained all 17 produced events. Use balanced settings for demonstrations and tune rates if testing extreme surge. |
| Single-node Kafka has no broker redundancy | Appropriate for a minimal educational/demo setup, not production high availability. |
| University grading details beyond the requirements provided are unknown | Traceability is limited to the explicit requirements in the approved task; review against any separate rubric when available. |
| Synthetic population and event volumes are demonstration-scale | Tune arrival rates, clock acceleration, and finite bed capacity to make five-minute demonstrations visibly useful without pretending to represent real hospital operations. |

## Next action

Phase 5 is complete. The local dashboard and full Compose stack are running for inspection. Await approval before starting Phase 6 (integration testing and deployment). Keep README unchanged until Phase 7.
