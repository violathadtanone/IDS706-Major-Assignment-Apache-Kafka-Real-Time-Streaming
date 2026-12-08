from datetime import datetime, timedelta, timezone

from hospitalflow.events import ALLOWED_TRANSITIONS
from hospitalflow.simulator import PatientSimulator, _Patient


START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _run_five_simulated_hours(scenario: str) -> PatientSimulator:
    simulator = PatientSimulator(
        scenario=scenario,
        seed=42,
        start_time=START,
        run_id=f"test-{scenario}",
    )
    simulator.advance_to(START + timedelta(hours=5))
    return simulator


def test_seeded_normal_scenario_emits_valid_lifecycle_and_completes_visits() -> None:
    simulator = PatientSimulator(
        scenario="normal", seed=42, start_time=START, run_id="normal-test"
    )
    transitions = simulator.advance_to(START + timedelta(hours=5))
    last_status: dict[str, str] = {}
    event_ids: set[str] = set()

    for transition in transitions:
        assert transition.event_id not in event_ids
        event_ids.add(transition.event_id)
        assert transition.current_status in ALLOWED_TRANSITIONS[
            last_status.get(transition.patient_id)
        ]
        assert transition.previous_status == last_status.get(transition.patient_id)
        assert transition.simulated_at >= transition.arrival_time_simulated
        if transition.wait_time_minutes is not None:
            assert transition.wait_time_minutes >= 0
        last_status[transition.patient_id] = transition.current_status

    assert simulator.patients_started > 0
    assert simulator.completed_journeys > 0
    assert simulator.max_beds_occupied <= simulator.bed_capacity
    assert {"ARRIVED", "TRIAGED", "WAITING", "IN_TREATMENT"} <= set(
        simulator.event_counts
    )


def test_surge_is_more_congested_than_normal() -> None:
    normal = _run_five_simulated_hours("normal")
    surge = _run_five_simulated_hours("surge")

    assert normal.completed_journeys > 0
    assert surge.waiting_patient_count > normal.waiting_patient_count
    assert surge.max_beds_occupied == surge.bed_capacity


def test_waiting_queue_selects_highest_acuity_before_fifo() -> None:
    simulator = PatientSimulator(
        scenario="normal", bed_capacity=1, seed=1, start_time=START
    )
    lower_acuity = _Patient(
        patient_id="lower",
        age_group="18-64",
        triage_level=5,
        arrival_time=START,
        arrival_order=1,
        status="WAITING",
        next_transition_at=None,
    )
    higher_acuity = _Patient(
        patient_id="higher",
        age_group="18-64",
        triage_level=1,
        arrival_time=START + timedelta(minutes=1),
        arrival_order=2,
        status="WAITING",
        next_transition_at=None,
    )
    simulator._patients = {"lower": lower_acuity, "higher": higher_acuity}

    started = simulator._assign_beds(START + timedelta(minutes=3))

    assert started[0].patient_id == "higher"
    assert started[0].wait_time_minutes == 2
    assert simulator.beds_occupied == 1
    assert simulator.waiting_patient_count == 1


def test_terminal_events_release_beds_for_admissions_and_discharges() -> None:
    simulator = PatientSimulator(
        scenario="normal", seed=42, start_time=START, run_id="terminal-test"
    )
    transitions = simulator.advance_to(START + timedelta(hours=5))
    occupied: set[str] = set()
    terminal_statuses: set[str] = set()

    for transition in transitions:
        if transition.current_status == "IN_TREATMENT":
            assert transition.patient_id not in occupied
            occupied.add(transition.patient_id)
        elif transition.current_status in {"ADMITTED", "DISCHARGED"}:
            assert transition.patient_id in occupied
            occupied.remove(transition.patient_id)
            terminal_statuses.add(transition.current_status)
        assert len(occupied) <= simulator.bed_capacity

    assert terminal_statuses == {"ADMITTED", "DISCHARGED"}


def test_simulation_clock_cannot_move_backwards() -> None:
    simulator = PatientSimulator(start_time=START)

    try:
        simulator.advance_to(START - timedelta(seconds=1))
    except ValueError as error:
        assert "cannot move backwards" in str(error)
    else:
        raise AssertionError("backwards clock movement should be rejected")
