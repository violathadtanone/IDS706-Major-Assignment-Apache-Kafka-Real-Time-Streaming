from __future__ import annotations

import random
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from hospitalflow.events import PatientTransition


@dataclass(frozen=True, slots=True)
class Scenario:
    arrivals_per_simulated_hour: float


SCENARIOS = {
    "normal": Scenario(arrivals_per_simulated_hour=4.0),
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
        self._next_arrival_at = self.start_time + self._next_arrival_delay()
        self._arrival_sequence = 0
        self._event_sequence = 0
        self.patients_started = 0
        self.completed_journeys = 0
        self.max_beds_occupied = 0
        self.event_counts: Counter[str] = Counter()

    @staticmethod
    def _validate_time(value: datetime) -> None:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("simulation times must be timezone-aware")

    def _next_arrival_delay(self) -> timedelta:
        rate_per_second = self.scenario.arrivals_per_simulated_hour / 3600.0
        return timedelta(seconds=self._rng.expovariate(rate_per_second))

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
                self._next_arrival_at += self._next_arrival_delay()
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
            department=DEPARTMENT,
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
        if occupied > self.bed_capacity:
            raise RuntimeError("treatment bed capacity exceeded")
        if occupied < 0:
            raise RuntimeError("treatment bed occupancy cannot be negative")
