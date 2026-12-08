from __future__ import annotations

import random
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from hospitalflow.events import PatientTransition


@dataclass(frozen=True, slots=True)
class Scenario:
    arrivals_per_simulated_hour: float
    demand_phases: tuple[tuple[float, float], ...] | None = None


@dataclass(frozen=True, slots=True)
class RecoveredPatient:
    patient_id: str
    age_group: str
    department: str
    triage_level: int
    arrival_time: datetime
    simulated_at: datetime
    status: str
    wait_time_minutes: float | None


SCENARIOS = {
    "normal": Scenario(
        arrivals_per_simulated_hour=4.0,
        demand_phases=((6.0, 4.0), (1.0, 10.0), (1.0, 2.0)),
    ),
    "busy": Scenario(arrivals_per_simulated_hour=10.0),
    "surge": Scenario(arrivals_per_simulated_hour=20.0),
}

TRIAGE_WEIGHTS = (5, 15, 35, 30, 15)
TRIAGE_DELAYS_MINUTES = {
    1: (1.0, 3.0),
    2: (2.0, 5.0),
    3: (4.0, 8.0),
    4: (6.0, 10.0),
    5: (8.0, 12.0),
}
TREATMENT_DURATIONS_MINUTES = {
    1: (45.0, 90.0),
    2: (40.0, 80.0),
    3: (35.0, 70.0),
    4: (25.0, 55.0),
    5: (20.0, 45.0),
}
ADMISSION_PROBABILITIES = {1: 0.75, 2: 0.55, 3: 0.30, 4: 0.15, 5: 0.08}
AGE_GROUPS = ("0-17", "18-64", "65+")
AGE_GROUP_WEIGHTS = (0.18, 0.62, 0.20)
DEPARTMENT = "Emergency"


@dataclass(slots=True)
class _Patient:
    patient_id: str
    age_group: str
    triage_level: int
    arrival_time: datetime
    arrival_order: int
    status: str
    next_transition_at: datetime | None
    wait_time_minutes: float | None = None
    department: str = DEPARTMENT


class PatientSimulator:
    def __init__(
        self,
        scenario: str = "normal",
        bed_capacity: int = 6,
        seed: int | None = None,
        start_time: datetime | None = None,
        run_id: str | None = None,
    ) -> None:
        if scenario not in SCENARIOS:
            raise ValueError(f"Unknown scenario: {scenario}")
        if bed_capacity < 1:
            raise ValueError("bed_capacity must be at least one")

        self.scenario_name = scenario
        self.scenario = SCENARIOS[scenario]
        self.bed_capacity = bed_capacity
        self.start_time = start_time or datetime.now(timezone.utc)
        self._validate_time(self.start_time)
        self.run_id = run_id or uuid.uuid4().hex
        self._rng = random.Random(seed)
        self._patients: dict[str, _Patient] = {}
        self._last_simulated_time = self.start_time
        self._next_arrival_at = self._next_arrival_after(self.start_time)
        self._arrival_sequence = 0
        self._event_sequence = 0
        self.patients_started = 0
        self.completed_journeys = 0
        self.max_beds_occupied = 0
        self.event_counts: Counter[str] = Counter()
        self._recovered_over_capacity = 0
        self._legacy_state_imported = False

    @staticmethod
    def _validate_time(value: datetime) -> None:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("simulation times must be timezone-aware")

    def _arrival_rate_and_phase_seconds(
        self, at: datetime
    ) -> tuple[float, float | None]:
        phases = self.scenario.demand_phases
        if phases is None:
            return self.scenario.arrivals_per_simulated_hour, None

        elapsed_seconds = max(0.0, (at - self.start_time).total_seconds())
        cycle_seconds = sum(duration * 3600.0 for duration, _ in phases)
        position = elapsed_seconds % cycle_seconds
        phase_start = 0.0
        for duration_hours, rate in phases:
            phase_seconds = duration_hours * 3600.0
            phase_end = phase_start + phase_seconds
            if position < phase_end:
                return rate, phase_end - position
            phase_start = phase_end
        return phases[-1][1], cycle_seconds - position

    def _next_arrival_after(self, at: datetime) -> datetime:
        remaining_hazard = self._rng.expovariate(1.0)
        cursor = at
        while True:
            rate, phase_seconds = self._arrival_rate_and_phase_seconds(cursor)
            rate_per_second = rate / 3600.0
            if phase_seconds is None:
                return cursor + timedelta(seconds=remaining_hazard / rate_per_second)

            phase_hazard = rate_per_second * phase_seconds
            if remaining_hazard < phase_hazard:
                return cursor + timedelta(seconds=remaining_hazard / rate_per_second)
            remaining_hazard -= phase_hazard
            cursor += timedelta(seconds=phase_seconds)

    @property
    def simulated_time(self) -> datetime:
        return self._last_simulated_time

    def to_checkpoint(self) -> dict[str, Any]:
        return {
            "version": 1,
            "scenario_name": self.scenario_name,
            "bed_capacity": self.bed_capacity,
            "start_time": self.start_time.isoformat(),
            "run_id": self.run_id,
            "last_simulated_time": self._last_simulated_time.isoformat(),
            "next_arrival_at": self._next_arrival_at.isoformat(),
            "arrival_sequence": self._arrival_sequence,
            "event_sequence": self._event_sequence,
            "patients_started": self.patients_started,
            "completed_journeys": self.completed_journeys,
            "max_beds_occupied": self.max_beds_occupied,
            "recovered_over_capacity": self._recovered_over_capacity,
            "legacy_state_imported": self._legacy_state_imported,
            "event_counts": dict(self.event_counts),
            "rng_state": self._rng.getstate(),
            "patients": [
                {
                    "patient_id": patient.patient_id,
                    "age_group": patient.age_group,
                    "department": patient.department,
                    "triage_level": patient.triage_level,
                    "arrival_time": patient.arrival_time.isoformat(),
                    "arrival_order": patient.arrival_order,
                    "status": patient.status,
                    "next_transition_at": (
                        patient.next_transition_at.isoformat()
                        if patient.next_transition_at is not None
                        else None
                    ),
                    "wait_time_minutes": patient.wait_time_minutes,
                }
                for patient in sorted(
                    self._patients.values(), key=lambda item: item.arrival_order
                )
            ],
        }

    @classmethod
    def from_checkpoint(
        cls,
        checkpoint: dict[str, Any],
        scenario: str | None = None,
        bed_capacity: int | None = None,
    ) -> PatientSimulator:
        if checkpoint.get("version") != 1:
            raise ValueError("Unsupported simulator checkpoint version")

        def parse_time(key: str) -> datetime:
            value = datetime.fromisoformat(str(checkpoint[key]))
            cls._validate_time(value)
            return value

        simulator = cls(
            scenario=str(checkpoint["scenario_name"]),
            bed_capacity=int(checkpoint["bed_capacity"]),
            seed=0,
            start_time=parse_time("start_time"),
            run_id=str(checkpoint["run_id"]),
        )
        simulator._last_simulated_time = parse_time("last_simulated_time")
        simulator._next_arrival_at = parse_time("next_arrival_at")
        simulator._arrival_sequence = int(checkpoint["arrival_sequence"])
        simulator._event_sequence = int(checkpoint["event_sequence"])
        simulator.patients_started = int(checkpoint["patients_started"])
        simulator.completed_journeys = int(checkpoint["completed_journeys"])
        simulator.max_beds_occupied = int(checkpoint["max_beds_occupied"])
        simulator.event_counts = Counter(
            {str(key): int(value) for key, value in checkpoint["event_counts"].items()}
        )
        simulator._rng.setstate(_tuple_tree(checkpoint["rng_state"]))
        simulator._patients = {
            str(item["patient_id"]): _Patient(
                patient_id=str(item["patient_id"]),
                age_group=str(item["age_group"]),
                department=str(item.get("department", DEPARTMENT)),
                triage_level=int(item["triage_level"]),
                arrival_time=datetime.fromisoformat(str(item["arrival_time"])),
                arrival_order=int(item["arrival_order"]),
                status=str(item["status"]),
                next_transition_at=(
                    datetime.fromisoformat(str(item["next_transition_at"]))
                    if item["next_transition_at"] is not None
                    else None
                ),
                wait_time_minutes=(
                    float(item["wait_time_minutes"])
                    if item["wait_time_minutes"] is not None
                    else None
                ),
            )
            for item in checkpoint["patients"]
        }
        simulator._recovered_over_capacity = int(
            checkpoint.get(
                "recovered_over_capacity",
                max(0, simulator.beds_occupied - simulator.bed_capacity),
            )
        )
        simulator._legacy_state_imported = bool(
            checkpoint.get("legacy_state_imported", False)
        )

        selected_scenario = scenario or simulator.scenario_name
        selected_capacity = (
            bed_capacity if bed_capacity is not None else simulator.bed_capacity
        )
        simulator.reconfigure(selected_scenario, selected_capacity)
        simulator._assert_invariants()
        return simulator

    def reconfigure(self, scenario: str, bed_capacity: int) -> None:
        if scenario not in SCENARIOS:
            raise ValueError(f"Unknown scenario: {scenario}")
        if bed_capacity < 1:
            raise ValueError("bed_capacity must be at least one")
        if bed_capacity != self.bed_capacity and self.beds_occupied > bed_capacity:
            raise ValueError(
                "bed_capacity cannot be lower than the currently occupied beds"
            )

        scenario_changed = scenario != self.scenario_name
        self.scenario_name = scenario
        self.scenario = SCENARIOS[scenario]
        self.bed_capacity = bed_capacity
        self._recovered_over_capacity = max(0, self.beds_occupied - bed_capacity)
        if scenario_changed:
            self._next_arrival_at = self._next_arrival_after(
                self._last_simulated_time
            )

    @property
    def legacy_state_imported(self) -> bool:
        return self._legacy_state_imported

    def mark_legacy_state_imported(self) -> None:
        self._legacy_state_imported = True

    def adopt_active_patients(
        self,
        patients: list[RecoveredPatient],
        simulated_now: datetime,
    ) -> list[PatientTransition]:
        self._validate_time(simulated_now)
        if simulated_now < self._last_simulated_time:
            raise ValueError("recovery time cannot precede the simulator checkpoint")

        self._last_simulated_time = simulated_now
        self._next_arrival_at = self._next_arrival_after(simulated_now)
        arrival_order = self._arrival_sequence
        adopted = 0
        for recovered in patients:
            if recovered.patient_id in self._patients:
                continue
            if recovered.status not in {
                "ARRIVED",
                "TRIAGED",
                "WAITING",
                "IN_TREATMENT",
            }:
                raise ValueError(
                    f"Cannot recover non-active patient status {recovered.status}"
                )
            for value in (recovered.arrival_time, recovered.simulated_at):
                self._validate_time(value)
            if recovered.triage_level not in TRIAGE_DELAYS_MINUTES:
                raise ValueError("recovered patient has an invalid triage level")
            if not recovered.patient_id or not recovered.age_group or not recovered.department:
                raise ValueError("recovered patient is missing required attributes")

            arrival_order += 1
            if recovered.status == "ARRIVED":
                next_transition_at = max(
                    simulated_now,
                    recovered.simulated_at
                    + timedelta(
                        minutes=self._rng.uniform(
                            *TRIAGE_DELAYS_MINUTES[recovered.triage_level]
                        )
                    ),
                )
            elif recovered.status == "TRIAGED":
                next_transition_at = max(
                    simulated_now,
                    recovered.simulated_at + timedelta(minutes=1),
                )
            elif recovered.status == "IN_TREATMENT":
                next_transition_at = max(
                    simulated_now,
                    recovered.simulated_at
                    + timedelta(
                        minutes=self._rng.uniform(
                            *TREATMENT_DURATIONS_MINUTES[recovered.triage_level]
                        )
                    ),
                )
            else:
                next_transition_at = None

            self._patients[recovered.patient_id] = _Patient(
                patient_id=recovered.patient_id,
                age_group=recovered.age_group,
                department=recovered.department,
                triage_level=recovered.triage_level,
                arrival_time=recovered.arrival_time,
                arrival_order=arrival_order,
                status=recovered.status,
                next_transition_at=next_transition_at,
                wait_time_minutes=recovered.wait_time_minutes,
            )
            adopted += 1

        self._arrival_sequence = arrival_order
        self.patients_started += adopted
        self.max_beds_occupied = max(self.max_beds_occupied, self.beds_occupied)
        self._recovered_over_capacity = max(
            0, self.beds_occupied - self.bed_capacity
        )
        transitions = self._assign_beds(simulated_now)
        self._assert_invariants()
        return transitions

    @property
    def beds_occupied(self) -> int:
        return sum(
            patient.status == "IN_TREATMENT"
            for patient in self._patients.values()
        )

    @property
    def waiting_patient_count(self) -> int:
        return sum(patient.status == "WAITING" for patient in self._patients.values())

    @property
    def active_patient_count(self) -> int:
        return len(self._patients)

    def advance_to(self, simulated_now: datetime) -> list[PatientTransition]:
        self._validate_time(simulated_now)
        if simulated_now < self._last_simulated_time:
            raise ValueError("simulation clock cannot move backwards")

        transitions: list[PatientTransition] = []
        while True:
            due_patient = min(
                (
                    patient
                    for patient in self._patients.values()
                    if patient.next_transition_at is not None
                ),
                key=lambda patient: (
                    patient.next_transition_at,
                    patient.arrival_order,
                ),
                default=None,
            )
            patient_due_at = (
                due_patient.next_transition_at if due_patient is not None else None
            )

            if (
                self._next_arrival_at <= simulated_now
                and (
                    patient_due_at is None
                    or self._next_arrival_at <= patient_due_at
                )
            ):
                transitions.append(self._arrive(self._next_arrival_at))
                self._next_arrival_at = self._next_arrival_after(
                    self._next_arrival_at
                )
            elif patient_due_at is not None and patient_due_at <= simulated_now:
                transitions.extend(self._advance_patient(due_patient, patient_due_at))
            else:
                break

        self._last_simulated_time = simulated_now
        self._assert_invariants()
        return transitions

    def _new_event_id(self) -> str:
        self._event_sequence += 1
        return f"{self.run_id}-event-{self._event_sequence:08d}"

    def _transition(
        self, patient: _Patient, at: datetime, previous_status: str | None
    ) -> PatientTransition:
        transition = PatientTransition(
            event_id=self._new_event_id(),
            patient_id=patient.patient_id,
            simulated_at=at,
            age_group=patient.age_group,
            department=patient.department,
            triage_level=patient.triage_level,
            previous_status=previous_status,
            current_status=patient.status,
            arrival_time_simulated=patient.arrival_time,
            wait_time_minutes=patient.wait_time_minutes,
        )
        self.event_counts[patient.status] += 1
        return transition

    def _arrive(self, at: datetime) -> PatientTransition:
        self._arrival_sequence += 1
        patient_id = f"{self.run_id}-patient-{self._arrival_sequence:06d}"
        triage_level = self._rng.choices(
            (1, 2, 3, 4, 5), weights=TRIAGE_WEIGHTS, k=1
        )[0]
        age_group = self._rng.choices(
            AGE_GROUPS, weights=AGE_GROUP_WEIGHTS, k=1
        )[0]
        triage_delay = self._rng.uniform(*TRIAGE_DELAYS_MINUTES[triage_level])
        patient = _Patient(
            patient_id=patient_id,
            age_group=age_group,
            triage_level=triage_level,
            arrival_time=at,
            arrival_order=self._arrival_sequence,
            status="ARRIVED",
            next_transition_at=at + timedelta(minutes=triage_delay),
        )
        self._patients[patient_id] = patient
        self.patients_started += 1
        return self._transition(patient, at, previous_status=None)

    def _advance_patient(
        self, patient: _Patient, at: datetime
    ) -> list[PatientTransition]:
        previous_status = patient.status
        if patient.status == "ARRIVED":
            patient.status = "TRIAGED"
            patient.next_transition_at = at + timedelta(minutes=1)
            return [self._transition(patient, at, previous_status)]

        if patient.status == "TRIAGED":
            patient.status = "WAITING"
            patient.next_transition_at = None
            transitions = [self._transition(patient, at, previous_status)]
            transitions.extend(self._assign_beds(at))
            return transitions

        if patient.status == "IN_TREATMENT":
            outcome = (
                "ADMITTED"
                if self._rng.random()
                < ADMISSION_PROBABILITIES[patient.triage_level]
                else "DISCHARGED"
            )
            patient.status = outcome
            patient.next_transition_at = None
            terminal_transition = self._transition(patient, at, previous_status)
            del self._patients[patient.patient_id]
            self.completed_journeys += 1
            self._recovered_over_capacity = max(
                0, self.beds_occupied - self.bed_capacity
            )
            return [terminal_transition, *self._assign_beds(at)]

        raise RuntimeError(f"Unexpected scheduled patient status: {patient.status}")

    def _assign_beds(self, at: datetime) -> list[PatientTransition]:
        transitions: list[PatientTransition] = []
        while self.beds_occupied < self.bed_capacity:
            waiting = [
                patient
                for patient in self._patients.values()
                if patient.status == "WAITING"
            ]
            if not waiting:
                break
            patient = min(
                waiting,
                key=lambda candidate: (
                    candidate.triage_level,
                    candidate.arrival_time,
                    candidate.arrival_order,
                ),
            )
            previous_status = patient.status
            patient.status = "IN_TREATMENT"
            patient.wait_time_minutes = max(
                0.0, (at - patient.arrival_time).total_seconds() / 60.0
            )
            duration = self._rng.uniform(
                *TREATMENT_DURATIONS_MINUTES[patient.triage_level]
            )
            patient.next_transition_at = at + timedelta(minutes=duration)
            transitions.append(self._transition(patient, at, previous_status))
            self.max_beds_occupied = max(self.max_beds_occupied, self.beds_occupied)
        return transitions

    def _assert_invariants(self) -> None:
        occupied = self.beds_occupied
        if occupied > self.bed_capacity + self._recovered_over_capacity:
            raise RuntimeError("treatment bed capacity exceeded")
        if occupied < 0:
            raise RuntimeError("treatment bed occupancy cannot be negative")


def _tuple_tree(value: Any) -> Any:
    if isinstance(value, list):
        return tuple(_tuple_tree(item) for item in value)
    return value
