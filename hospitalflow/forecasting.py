from __future__ import annotations

import math
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Sequence

import psycopg


MODEL_NAME = "holt_linear_wait_v1"
NAIVE_MODEL_SUFFIX = "_naive"
FORECAST_HORIZONS_MINUTES = (15, 30)


@dataclass(frozen=True, slots=True)
class ForecastSettings:
    model_name: str = MODEL_NAME
    interval_minutes: int = 5
    minimum_history: int = 6
    alpha: float = 0.3
    beta: float = 0.1
    first_snapshot_id: int = 1

    @classmethod
    def from_env(cls) -> ForecastSettings:
        return cls(
            model_name=os.getenv("HOSPITALFLOW_FORECAST_MODEL_NAME", MODEL_NAME),
            interval_minutes=int(
                os.getenv("HOSPITALFLOW_FORECAST_INTERVAL_MINUTES", "5")
            ),
            minimum_history=int(
                os.getenv("HOSPITALFLOW_FORECAST_MINIMUM_HISTORY", "6")
            ),
            alpha=float(os.getenv("HOSPITALFLOW_FORECAST_ALPHA", "0.3")),
            beta=float(os.getenv("HOSPITALFLOW_FORECAST_BETA", "0.1")),
            first_snapshot_id=int(
                os.getenv("HOSPITALFLOW_FORECAST_FROM_SNAPSHOT_ID", "1")
            ),
        )

    def __post_init__(self) -> None:
        if not self.model_name:
            raise ValueError("model_name must be non-empty")
        if self.interval_minutes < 1:
            raise ValueError("interval_minutes must be at least one")
        if self.minimum_history < 2:
            raise ValueError("minimum_history must be at least two")
        if self.first_snapshot_id < 1:
            raise ValueError("first_snapshot_id must be at least one")
        if any(horizon % self.interval_minutes for horizon in FORECAST_HORIZONS_MINUTES):
            raise ValueError("forecast interval must evenly divide each horizon")
        if not 0 < self.alpha <= 1 or not 0 < self.beta <= 1:
            raise ValueError("alpha and beta must be in (0, 1]")


@dataclass(slots=True)
class HoltLinearTrend:
    alpha: float = 0.3
    beta: float = 0.1
    minimum_history: int = 6
    level: float | None = None
    trend: float = 0.0
    observation_count: int = 0

    def update(self, observation: float) -> None:
        if not math.isfinite(observation) or observation < 0:
            raise ValueError("observations must be finite and nonnegative")
        if self.observation_count == 0:
            self.level = observation
        elif self.observation_count == 1:
            previous_level = self.level
            self.level = observation
            self.trend = observation - previous_level
        else:
            previous_level = self.level
            updated_level = self.alpha * observation + (1 - self.alpha) * (
                previous_level + self.trend
            )
            self.trend = self.beta * (updated_level - previous_level) + (
                1 - self.beta
            ) * self.trend
            self.level = updated_level
        self.observation_count += 1

    def predict(self, horizon_steps: int) -> float | None:
        if self.observation_count < self.minimum_history or self.level is None:
            return None
        if horizon_steps < 1:
            raise ValueError("horizon_steps must be at least one")
        return max(0.0, self.level + horizon_steps * self.trend)


@dataclass(frozen=True, slots=True)
class ForecastEvaluation:
    count: int
    mae: float | None
    rmse: float | None


def walk_forward_evaluate(
    observations: Sequence[float],
    horizon_steps: int,
    alpha: float = 0.3,
    beta: float = 0.1,
    minimum_history: int = 6,
) -> ForecastEvaluation:
    if horizon_steps < 1:
        raise ValueError("horizon_steps must be at least one")
    model = HoltLinearTrend(alpha, beta, minimum_history)
    absolute_errors: list[float] = []
    squared_errors: list[float] = []
    for origin, value in enumerate(observations):
        model.update(value)
        target = origin + horizon_steps
        prediction = model.predict(horizon_steps)
        if prediction is not None and target < len(observations):
            error = prediction - observations[target]
            absolute_errors.append(abs(error))
            squared_errors.append(error * error)
    if not absolute_errors:
        return ForecastEvaluation(count=0, mae=None, rmse=None)
    count = len(absolute_errors)
    return ForecastEvaluation(
        count=count,
        mae=sum(absolute_errors) / count,
        rmse=math.sqrt(sum(squared_errors) / count),
    )


def walk_forward_naive_evaluate(
    observations: Sequence[float],
    horizon_steps: int,
    minimum_history: int = 6,
) -> ForecastEvaluation:
    if horizon_steps < 1:
        raise ValueError("horizon_steps must be at least one")
    absolute_errors: list[float] = []
    squared_errors: list[float] = []
    for origin in range(minimum_history - 1, len(observations) - horizon_steps):
        prediction = observations[origin]
        actual = observations[origin + horizon_steps]
        error = prediction - actual
        absolute_errors.append(abs(error))
        squared_errors.append(error * error)
    if not absolute_errors:
        return ForecastEvaluation(count=0, mae=None, rmse=None)
    count = len(absolute_errors)
    return ForecastEvaluation(
        count=count,
        mae=sum(absolute_errors) / count,
        rmse=math.sqrt(sum(squared_errors) / count),
    )


def _floor_to_grid(value: datetime, interval_minutes: int) -> datetime:
    interval_seconds = interval_minutes * 60
    floored = math.floor(value.timestamp() / interval_seconds) * interval_seconds
    return datetime.fromtimestamp(floored, tz=value.tzinfo)


def _load_model(
    connection: psycopg.Connection, settings: ForecastSettings
) -> HoltLinearTrend:
    row = connection.execute(
        """
        SELECT level, trend, observation_count
        FROM forecast_model_state
        WHERE model_name = %s
        FOR UPDATE
        """,
        (settings.model_name,),
    ).fetchone()
    if row is None:
        return HoltLinearTrend(
            alpha=settings.alpha,
            beta=settings.beta,
            minimum_history=settings.minimum_history,
        )
    return HoltLinearTrend(
        alpha=settings.alpha,
        beta=settings.beta,
        minimum_history=settings.minimum_history,
        level=float(row[0]),
        trend=float(row[1]),
        observation_count=row[2],
    )


def _save_model(
    connection: psycopg.Connection,
    settings: ForecastSettings,
    model: HoltLinearTrend,
    observed_at: datetime,
    recorded_at_utc: datetime,
) -> None:
    connection.execute(
        """
        INSERT INTO forecast_model_state (
            model_name, level, trend, observation_count,
            last_observation_at_simulated, updated_at_utc
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (model_name) DO UPDATE SET
            level = EXCLUDED.level,
            trend = EXCLUDED.trend,
            observation_count = EXCLUDED.observation_count,
            last_observation_at_simulated =
                EXCLUDED.last_observation_at_simulated,
            updated_at_utc = EXCLUDED.updated_at_utc
        """,
        (
            settings.model_name,
            model.level,
            model.trend,
            model.observation_count,
            observed_at,
            recorded_at_utc,
        ),
    )


def _evaluate_target(
    connection: psycopg.Connection,
    model_name: str,
    observed_at: datetime,
    value: float,
    recorded_at_utc: datetime,
) -> None:
    connection.execute(
        """
        UPDATE wait_forecasts
        SET actual_wait_minutes = %s,
            absolute_error = ABS(predicted_wait_minutes - %s),
            squared_error = POWER(predicted_wait_minutes - %s, 2),
            evaluated_at_utc = %s
        WHERE model_name = %s
          AND target_simulated_at = %s
          AND actual_wait_minutes IS NULL
        """,
        (
            value,
            value,
            value,
            recorded_at_utc,
            model_name,
            observed_at,
        ),
    )


def _insert_predictions(
    connection: psycopg.Connection,
    settings: ForecastSettings,
    model: HoltLinearTrend,
    origin: datetime,
    origin_snapshot_id: int | None,
    recorded_at_utc: datetime,
    latest_value: float,
) -> None:
    baseline_model_name = settings.model_name + NAIVE_MODEL_SUFFIX
    for horizon_minutes in FORECAST_HORIZONS_MINUTES:
        horizon_steps = horizon_minutes // settings.interval_minutes
        prediction = model.predict(horizon_steps)
        target = origin + timedelta(minutes=horizon_minutes)
        if prediction is not None:
            connection.execute(
                """
                INSERT INTO wait_forecasts (
                    model_name, origin_simulated_at, target_simulated_at,
                    horizon_minutes, predicted_wait_minutes, origin_snapshot_id,
                    created_at_utc
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (model_name, origin_simulated_at, horizon_minutes)
                DO NOTHING
                """,
                (
                    settings.model_name,
                    origin,
                    target,
                    horizon_minutes,
                    prediction,
                    origin_snapshot_id,
                    recorded_at_utc,
                ),
            )
        if model.observation_count >= settings.minimum_history:
            connection.execute(
                """
                INSERT INTO wait_forecasts (
                    model_name, origin_simulated_at, target_simulated_at,
                    horizon_minutes, predicted_wait_minutes, origin_snapshot_id,
                    created_at_utc
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (model_name, origin_simulated_at, horizon_minutes)
                DO NOTHING
                """,
                (
                    baseline_model_name,
                    origin,
                    target,
                    horizon_minutes,
                    latest_value,
                    origin_snapshot_id,
                    recorded_at_utc,
                ),
            )


def _record_observation(
    connection: psycopg.Connection,
    settings: ForecastSettings,
    observed_at: datetime,
    value: float | None,
    carried_forward: bool,
    source_snapshot_id: int | None,
    recorded_at_utc: datetime,
) -> None:
    inserted = connection.execute(
        """
        INSERT INTO forecast_observations (
            model_name, observed_at_simulated, average_wait_minutes,
            is_carried_forward, source_snapshot_id, recorded_at_utc
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (model_name, observed_at_simulated) DO NOTHING
        RETURNING observed_at_simulated
        """,
        (
            settings.model_name,
            observed_at,
            value,
            carried_forward,
            source_snapshot_id,
            recorded_at_utc,
        ),
    ).fetchone()
    if inserted is None or value is None:
        return

    _evaluate_target(
        connection, settings.model_name, observed_at, value, recorded_at_utc
    )
    _evaluate_target(
        connection,
        settings.model_name + NAIVE_MODEL_SUFFIX,
        observed_at,
        value,
        recorded_at_utc,
    )
    model = _load_model(connection, settings)
    model.update(value)
    _save_model(connection, settings, model, observed_at, recorded_at_utc)
    _insert_predictions(
        connection,
        settings,
        model,
        observed_at,
        source_snapshot_id,
        recorded_at_utc,
        value,
    )


def process_pending_forecasts(
    connection: psycopg.Connection,
    settings: ForecastSettings,
    recorded_at_utc: datetime | None = None,
    limit: int = 100,
) -> int:
    recorded_at = recorded_at_utc or datetime.now(timezone.utc)
    if recorded_at.tzinfo is None or recorded_at.utcoffset() is None:
        raise ValueError("recorded_at_utc must be timezone-aware")
    if limit < 1:
        raise ValueError("limit must be at least one")

    processed = 0
    with connection.transaction():
        pending = connection.execute(
            """
            SELECT snapshot_id
            FROM metrics_snapshots
            WHERE forecast_processed_at_utc IS NULL
              AND simulated_at IS NOT NULL
              AND snapshot_id >= %s
            ORDER BY simulated_at, snapshot_id
            LIMIT %s
            """,
            (settings.first_snapshot_id, limit),
        ).fetchall()
        for (snapshot_id,) in pending:
            snapshot = connection.execute(
                """
                SELECT simulated_at, rolling_average_wait_minutes,
                       forecast_processed_at_utc
                FROM metrics_snapshots
                WHERE snapshot_id = %s
                FOR UPDATE
                """,
                (snapshot_id,),
            ).fetchone()
            if snapshot is None or snapshot[2] is not None:
                continue
            simulated_at = snapshot[0]
            last_observation = connection.execute(
                """
                SELECT observed_at_simulated, average_wait_minutes,
                       source_snapshot_id
                FROM forecast_observations
                WHERE model_name = %s
                ORDER BY observed_at_simulated DESC
                LIMIT 1
                """,
                (settings.model_name,),
            ).fetchone()
            if last_observation is None:
                next_observation_at = _floor_to_grid(
                    simulated_at, settings.interval_minutes
                )
            else:
                next_observation_at = last_observation[0] + timedelta(
                    minutes=settings.interval_minutes
                )

            while next_observation_at < simulated_at:
                source = connection.execute(
                    """
                    SELECT snapshot_id, simulated_at,
                           rolling_average_wait_minutes
                    FROM metrics_snapshots
                    WHERE simulated_at <= %s
                      AND snapshot_id >= %s
                    ORDER BY simulated_at DESC, snapshot_id DESC
                    LIMIT 1
                    """,
                    (next_observation_at, settings.first_snapshot_id),
                ).fetchone()
                previous = connection.execute(
                    """
                    SELECT average_wait_minutes, source_snapshot_id
                    FROM forecast_observations
                    WHERE model_name = %s
                    ORDER BY observed_at_simulated DESC
                    LIMIT 1
                    """,
                    (settings.model_name,),
                ).fetchone()
                source_id = source[0] if source is not None else None
                if source is not None and source[2] is not None:
                    value = float(source[2])
                    carried_forward = source[1] < next_observation_at
                elif previous is not None and previous[0] is not None:
                    value = float(previous[0])
                    carried_forward = True
                    if source_id is None:
                        source_id = previous[1]
                else:
                    value = None
                    carried_forward = False

                _record_observation(
                    connection,
                    settings,
                    next_observation_at,
                    value,
                    carried_forward,
                    source_id,
                    recorded_at,
                )
                next_observation_at += timedelta(
                    minutes=settings.interval_minutes
                )

            connection.execute(
                """
                UPDATE metrics_snapshots
                SET forecast_processed_at_utc = %s
                WHERE snapshot_id = %s
                """,
                (recorded_at, snapshot_id),
            )
            processed += 1
    return processed


def evaluation_metrics(
    connection: psycopg.Connection, model_name: str = MODEL_NAME
) -> dict[int, ForecastEvaluation]:
    rows = connection.execute(
        """
        SELECT horizon_minutes,
               COUNT(*)::INTEGER,
               AVG(absolute_error),
               SQRT(AVG(squared_error))
        FROM wait_forecasts
        WHERE model_name = %s AND actual_wait_minutes IS NOT NULL
        GROUP BY horizon_minutes
        """,
        (model_name,),
    ).fetchall()
    result = {
        horizon: ForecastEvaluation(
            count=count,
            mae=float(mae) if mae is not None else None,
            rmse=float(rmse) if rmse is not None else None,
        )
        for horizon, count, mae, rmse in rows
    }
    return {
        horizon: result.get(horizon, ForecastEvaluation(0, None, None))
        for horizon in FORECAST_HORIZONS_MINUTES
    }
