import pytest

from hospitalflow.forecasting import (
    ForecastSettings,
    HoltLinearTrend,
    walk_forward_evaluate,
    walk_forward_naive_evaluate,
)


def test_holt_linear_trend_predicts_increasing_series_incrementally() -> None:
    model = HoltLinearTrend(alpha=1, beta=1, minimum_history=3)
    for observation in (10, 12, 14):
        model.update(observation)

    assert model.predict(3) == 20
    assert model.predict(6) == 26


def test_forecast_is_nonnegative_and_waits_for_sufficient_history() -> None:
    model = HoltLinearTrend(alpha=1, beta=1, minimum_history=3)
    model.update(10)
    model.update(5)
    assert model.predict(3) is None
    model.update(0)

    assert model.predict(6) == 0


def test_walk_forward_evaluation_does_not_train_on_future_values() -> None:
    observations = [float(value * 2) for value in range(20)]

    holt = walk_forward_evaluate(
        observations,
        horizon_steps=3,
        alpha=1,
        beta=1,
        minimum_history=6,
    )
    naive = walk_forward_naive_evaluate(
        observations,
        horizon_steps=3,
        minimum_history=6,
    )

    assert holt.count == 12
    assert holt.mae == pytest.approx(0)
    assert holt.rmse == pytest.approx(0)
    assert naive.count == 12
    assert naive.mae == pytest.approx(6)
    assert naive.rmse == pytest.approx(6)


def test_evaluation_returns_empty_result_without_enough_data() -> None:
    result = walk_forward_evaluate(
        [10.0, 12.0, 14.0],
        horizon_steps=6,
        minimum_history=6,
    )

    assert result.count == 0
    assert result.mae is None
    assert result.rmse is None


def test_forecast_settings_validate_regular_horizons() -> None:
    with pytest.raises(ValueError, match="evenly divide"):
        ForecastSettings(interval_minutes=7)
