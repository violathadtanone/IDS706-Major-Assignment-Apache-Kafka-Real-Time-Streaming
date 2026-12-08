CREATE INDEX IF NOT EXISTS processed_events_retention_idx
    ON processed_events (processed_at_utc);

CREATE INDEX IF NOT EXISTS analytics_state_retention_idx
    ON analytics_state (updated_at_utc)
    WHERE current_status IN ('ADMITTED', 'DISCHARGED');

CREATE INDEX IF NOT EXISTS forecast_observations_retention_idx
    ON forecast_observations (recorded_at_utc);

CREATE INDEX IF NOT EXISTS wait_forecasts_retention_idx
    ON wait_forecasts (created_at_utc);
