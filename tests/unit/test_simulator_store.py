import pytest

from hospitalflow.simulator_store import PendingEvent, SimulatorOutbox


def test_outbox_replays_pending_events_until_explicitly_acknowledged(tmp_path) -> None:
    path = str(tmp_path / "simulator.sqlite")
    checkpoint = {"version": 1, "event_sequence": 1}
    pending = PendingEvent("run-event-1", "run-patient-1", '{"event_id":"run-event-1"}')

    store = SimulatorOutbox(path)
    store.save_checkpoint_and_events(checkpoint, [pending])
    store.close()

    restarted = SimulatorOutbox(path)
    assert restarted.load_checkpoint() == checkpoint
    assert restarted.pending_events() == [pending]
    restarted.acknowledge([pending.event_id])
    restarted.close()

    reopened = SimulatorOutbox(path)
    assert reopened.pending_events() == []
    reopened.close()


def test_conflicting_replay_rolls_back_checkpoint_and_outbox(tmp_path) -> None:
    store = SimulatorOutbox(str(tmp_path / "simulator.sqlite"))
    original_checkpoint = {"version": 1, "event_sequence": 1}
    original_event = PendingEvent("stable-event", "patient-1", '{"value":1}')
    store.save_checkpoint_and_events(original_checkpoint, [original_event])

    with pytest.raises(ValueError, match="conflicts"):
        store.save_checkpoint_and_events(
            {"version": 1, "event_sequence": 2},
            [PendingEvent("stable-event", "patient-1", '{"value":2}')],
        )

    assert store.load_checkpoint() == original_checkpoint
    assert store.pending_events() == [original_event]
    store.close()
