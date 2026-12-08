from datetime import datetime, timedelta, timezone

import pytest

from hospitalflow.dashboard_data import classify_freshness


NOW = datetime(2026, 12, 7, 12, tzinfo=timezone.utc)


def test_missing_event_timestamp_reports_awaiting() -> None:
    freshness = classify_freshness(None, NOW, stale_after_seconds=30)

    assert freshness.state == "awaiting"
    assert freshness.age_seconds is None


def test_event_inside_staleness_threshold_is_live() -> None:
    freshness = classify_freshness(
        NOW - timedelta(seconds=30),
        NOW,
        stale_after_seconds=30,
    )

    assert freshness.state == "live"
    assert freshness.age_seconds == 30


def test_event_older_than_threshold_is_stale() -> None:
    freshness = classify_freshness(
        NOW - timedelta(seconds=31),
        NOW,
        stale_after_seconds=30,
    )

    assert freshness.state == "stale"
    assert freshness.age_seconds == 31


def test_future_emission_timestamp_is_not_reported_as_negative_age() -> None:
    freshness = classify_freshness(
        NOW + timedelta(seconds=10),
        NOW,
        stale_after_seconds=30,
    )

    assert freshness.state == "live"
    assert freshness.age_seconds == 0


@pytest.mark.parametrize(
    ("event_time", "now", "threshold", "message"),
    [
        (None, datetime(2026, 12, 7), 30, "now_utc"),
        (datetime(2026, 12, 7), NOW, 30, "last_event_emitted_at_utc"),
        (NOW, NOW, 0, "stale_after_seconds"),
    ],
)
def test_freshness_rejects_invalid_time_inputs(
    event_time: datetime | None,
    now: datetime,
    threshold: int,
    message: str,
) -> None:
    with pytest.raises(ValueError, match=message):
        classify_freshness(event_time, now, threshold)
