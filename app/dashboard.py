from __future__ import annotations

import logging
import os
import sys
from html import escape
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

# Prime Plotly's lazily imported array checks before concurrent Streamlit sessions.
import numpy as np
import numpy.ma
import pandas as pd
import plotly.graph_objects as go
import psycopg
import streamlit as st

from hospitalflow.dashboard_data import (
    DashboardData,
    DashboardSection,
    Freshness,
    classify_freshness,
    format_patient_display_id,
    format_wait_minutes,
    load_dashboard_data,
)
from hospitalflow.forecasting import MODEL_NAME
from hospitalflow.storage import StorageSettings, connect_database


LOGGER = logging.getLogger("hospitalflow.dashboard")
LOGGER.setLevel(logging.INFO)
CHART_HEIGHT = 280
FORECAST_CHART_HEIGHT = 350
BLUE_PALETTE = ("#012169", "#00539B", "#0577B1", "#64748B")
STATUS_LABELS = {
    "ARRIVED": "Arrived",
    "TRIAGED": "Triaged",
    "WAITING": "Waiting",
    "IN_TREATMENT": "In treatment",
}
ALERT_MESSAGES = {
    "treatment_beds_full": "All emergency treatment beds are occupied.",
    "waiting_room_congestion": "The waiting room has reached its configured congestion threshold.",
    "oldest_wait_exceeded": "The oldest waiting patient has exceeded the configured wait threshold.",
}

st.set_page_config(
    page_title="HospitalFlow | ED Operations Intelligence",
    layout="wide",
    initial_sidebar_state="collapsed",
)

st.markdown(
    """
    <style>
    .stApp { background: #F5F7FA; color: #1E293B; }
    .block-container {
        max-width: 1320px;
        padding: 2.55rem 1.4rem 1.5rem;
    }
    h2, h3, [data-testid="stMarkdownContainer"] h2 {
        color: #012169;
        font-size: 1.12rem !important;
        font-weight: 700 !important;
        margin-top: 1rem !important;
        margin-bottom: 0.55rem !important;
    }
    .hf-brand {
        display: flex;
        align-items: center;
        gap: 12px;
        padding: 6px 0 2px;
    }
    .hf-brand-icon {
        width: 42px;
        height: 42px;
        display: grid;
        place-items: center;
        flex: 0 0 42px;
        border-radius: 8px;
        background: #012169;
    }
    .hf-brand-icon svg { width: 25px; height: 25px; }
    .hf-title {
        color: #012169;
        font-size: 31px;
        font-weight: 750;
        line-height: 1.08;
        margin: 0;
    }
    .hf-subtitle {
        color: #64748B;
        font-size: 14px;
        line-height: 1.3;
        margin: 4px 0 0;
    }
    .hf-header-status {
        display: flex;
        align-items: center;
        gap: 7px;
        min-height: 34px;
        padding: 0 10px;
        border: 1px solid #E2E8F0;
        border-radius: 8px;
        background: #FFFFFF;
        color: #1E293B;
        font-size: 11px;
        font-weight: 700;
        white-space: nowrap;
    }
    .hf-meta {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        gap: 8px 22px;
        min-height: 40px;
        padding: 7px 12px;
        margin: 3px 0 12px;
        border: 1px solid #E2E8F0;
        border-radius: 8px;
        background: #FFFFFF;
        color: #64748B;
        font-size: 12px;
    }
    .hf-meta-item { white-space: nowrap; }
    .hf-meta strong { color: #1E293B; font-weight: 650; }
    .hf-live-state {
        display: inline-flex;
        align-items: center;
        gap: 6px;
        color: #1E293B;
        font-weight: 700;
    }
    .hf-status-dot {
        width: 8px;
        height: 8px;
        border-radius: 50%;
        background: #0577B1;
    }
    .hf-status-stale .hf-status-dot { background: #D97706; }
    .hf-status-offline .hf-status-dot { background: #DC2626; }
    .hf-status-awaiting .hf-status-dot { background: #64748B; }
    .hf-kpi-card {
        box-sizing: border-box;
        min-height: 112px;
        height: 100%;
        padding: 14px 16px;
        border: 1px solid #E2E8F0;
        border-radius: 8px;
        background: #FFFFFF;
    }
    .hf-chart-title {
        margin: 3px 2px 5px;
        color: #012169;
        font-size: 15px;
        font-weight: 700;
        line-height: 1.25;
    }
    .hf-kpi-label {
        color: #64748B;
        font-size: 13px;
        font-weight: 650;
        line-height: 1.2;
    }
    .hf-kpi-value {
        margin-top: 7px;
        color: #012169;
        font-size: 31px;
        font-weight: 750;
        line-height: 1.12;
        letter-spacing: -0.02em;
    }
    .hf-kpi-caption {
        overflow: hidden;
        margin-top: 5px;
        color: #64748B;
        font-size: 12px;
        line-height: 1.25;
        text-overflow: ellipsis;
        white-space: nowrap;
    }
    .hf-alerts, .hf-forecast-card, .hf-chart-card, .hf-events-card {
        border: 1px solid #E2E8F0;
        border-radius: 8px;
        background: #FFFFFF;
    }
    .hf-alerts {
        padding: 12px 16px;
        margin-top: 12px;
    }
    .hf-alert-line {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        gap: 6px 12px;
        color: #1E293B;
        font-size: 13px;
        font-weight: 650;
    }
    .hf-alert-copy {
        margin-top: 4px;
        color: #64748B;
        font-size: 12px;
        line-height: 1.35;
    }
    .hf-alerts.warning { border-left: 4px solid #D97706; }
    .hf-alerts.critical { border-left: 4px solid #DC2626; }
    .hf-alerts.quiet { border-left: 4px solid #0577B1; }
    .hf-chart-card, .hf-forecast-card, .hf-events-card {
        padding: 8px 12px 4px;
    }
    .hf-prediction {
        min-height: 65px;
        padding: 10px 12px;
        border: 1px solid #E2E8F0;
        border-radius: 8px;
        background: #F5F7FA;
    }
    .hf-prediction-label {
        color: #64748B;
        font-size: 12px;
        font-weight: 650;
    }
    .hf-prediction-value {
        margin-top: 4px;
        color: #012169;
        font-size: 22px;
        font-weight: 750;
        line-height: 1.15;
    }
    .hf-prediction-baseline {
        margin-top: 2px;
        color: #64748B;
        font-size: 11px;
    }
    .hf-model-note {
        margin: 8px 0 6px;
        color: #52647C;
        font-size: 12px;
        line-height: 1.4;
    }
    [data-testid="stDataFrame"] { border-radius: 6px; }
    [data-testid="stToggle"] label { color: #1E293B; font-weight: 650; }
    div[data-testid="stVerticalBlockBorderWrapper"] {
        border-color: #E2E8F0;
        border-radius: 8px;
        background: #FFFFFF;
    }
    @media (max-width: 700px) {
        .block-container { padding: 0.45rem 0.75rem 1rem; }
        .hf-title { font-size: 25px; }
        .hf-brand-icon { width: 36px; height: 36px; flex-basis: 36px; }
        .hf-kpi-card { min-height: 104px; padding: 12px; }
        .hf-kpi-value { font-size: 26px; }
        .hf-meta { gap: 7px 12px; }
        .hf-kpi-caption { white-space: normal; }
    }
    </style>
    """,
    unsafe_allow_html=True,
)


def _format_timestamp(value: datetime | None, label: str) -> str:
    if value is None:
        return "Unavailable"
    if label == "UTC":
        return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    return value.strftime("%Y-%m-%d %H:%M:%S")


def _freshness_status(freshness: Freshness) -> tuple[str, str]:
    if freshness.state == "live":
        return "Live", "live"
    if freshness.state == "stale":
        return "Stale", "stale"
    return "Awaiting data", "awaiting"


def _render_system_status(
    data: DashboardData | None,
    freshness: Freshness | None,
    error: str | None = None,
    header_status: Any | None = None,
) -> None:
    latest = data.latest_snapshot if data is not None else None
    if error is not None:
        label, css_state = "Offline", "offline"
    elif latest is None or freshness is None:
        label, css_state = "Awaiting data", "awaiting"
    else:
        label, css_state = _freshness_status(freshness)

    if header_status is not None:
        header_status.markdown(
            f"""
            <div class="hf-header-status hf-status-{css_state}">
              <span class="hf-status-dot"></span>{escape(label.upper())}
            </div>
            """,
            unsafe_allow_html=True,
        )

    last_event = (
        _format_timestamp(latest["latest_event_emitted_at_utc"], "UTC")
        if latest is not None
        else "Unavailable"
    )
    latency = latest["pipeline_latency_seconds"] if latest is not None else None
    latency_display = (
        f"{float(latency):.2f} sec"
        if latency is not None and float(latency) >= 0
        else "Unavailable"
    )
    simulated_at = (
        _format_timestamp(latest["simulated_at"], "simulated")
        if latest is not None
        else "Unavailable"
    )
    st.markdown(
        f"""
        <div class="hf-meta">
          <span class="hf-meta-item"><strong>Synthetic data</strong></span>
          <span class="hf-meta-item"><strong>Last updated · UTC</strong> {last_event}</span>
          <span class="hf-meta-item"><strong>Pipeline latency</strong> {latency_display}</span>
          <span class="hf-meta-item"><strong>Simulated time</strong> {simulated_at}</span>
        </div>
        """,
        unsafe_allow_html=True,
    )
    if error is not None:
        st.caption("Live metrics are temporarily unavailable; no fallback values are shown.")


def _metric_value(value: Any, suffix: str = "") -> str:
    if value is None or value is np.ma.core.masked or value is pd.NA:
        return "—"
    if isinstance(value, int):
        return f"{value:,}{suffix}"
    return f"{float(value):,.1f}{suffix}"


def _render_kpis(data: DashboardData) -> None:
    latest = data.latest_snapshot
    rolling_window = int(os.getenv("HOSPITALFLOW_ROLLING_WINDOW_MINUTES", "60"))
    if latest is None:
        values: list[tuple[str, str, str]] = [
            ("Active patients", "—", "Currently in the ED"),
            ("Waiting room", "—", "Awaiting treatment"),
            ("Average wait", "—", "Arrival to treatment"),
            ("Bed utilization", "—", "Occupied / configured beds"),
            ("ED throughput", "—", f"Admissions + discharges · {rolling_window} sim min"),
            ("Predicted wait · +30 min", "—", "Holt estimate · simulated time"),
        ]
    else:
        forecast_model_name = os.getenv(
            "HOSPITALFLOW_FORECAST_MODEL_NAME", MODEL_NAME
        )
        thirty_minute_forecast = next(
            (
                row["predicted_wait_minutes"]
                for row in data.forecasts
                if row["model_name"] == forecast_model_name
                and row["horizon_minutes"] == 30
            ),
            None,
        )
        values = [
            (
                "Active patients",
                _metric_value(latest["active_patient_count"]),
                "Currently in the ED",
            ),
            (
                "Waiting room",
                _metric_value(latest["waiting_patient_count"]),
                "Awaiting treatment",
            ),
            (
                f"Average wait · {rolling_window} min",
                format_wait_minutes(latest["rolling_average_wait_minutes"]),
                "Arrival to treatment · simulated time",
            ),
            (
                "Bed utilization",
                f"{float(latest['treatment_bed_utilization_percent']):.0f}%",
                (
                    f"{latest['treatment_beds_occupied']:,} of "
                    f"{latest['treatment_bed_capacity']:,} beds occupied"
                ),
            ),
            (
                "ED throughput",
                _metric_value(latest["throughput_count"], " visits"),
                f"Admissions + discharges · {rolling_window} sim min",
            ),
            (
                "Predicted wait · +30 min",
                format_wait_minutes(thirty_minute_forecast),
                "Holt estimate · simulated time",
            ),
        ]

    for row_start in (0, 3):
        columns = st.columns(3, gap="small")
        for column, metric in zip(columns, values[row_start : row_start + 3]):
            label, value, context = metric
            with column:
                st.markdown(
                    f"""
                    <div class="hf-kpi-card" role="group" aria-label="{escape(label)}">
                      <div class="hf-kpi-label">{escape(label)}</div>
                      <div class="hf-kpi-value">{escape(value)}</div>
                      <div class="hf-kpi-caption">{escape(context)}</div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )


def _render_alerts(data: DashboardData) -> None:
    latest = data.latest_snapshot
    if latest is None:
        state, summary, detail = "quiet", "Operational alerts", "Awaiting analytics data."
    else:
        reasons = latest["alert_reasons"] or []
        if not reasons:
            state, summary, detail = (
                "quiet",
                "No active operational alerts",
                "Current persisted snapshot is within configured thresholds.",
            )
        else:
            state = "critical" if latest["capacity_alert"] else "warning"
            names = ", ".join(escape(reason.replace("_", " ").title()) for reason in reasons)
            details = [
                ALERT_MESSAGES.get(reason, "An operational alert was recorded.")
                for reason in reasons
            ]
            oldest_wait = latest["oldest_wait_minutes"]
            if oldest_wait is not None:
                details.append(
                    f"Oldest current wait: {format_wait_minutes(oldest_wait)}."
                )
            summary = f"{len(reasons)} active alert{'s' if len(reasons) != 1 else ''} · {names}"
            detail = " ".join(details)
    st.markdown(
        f"""
        <div class="hf-alerts {state}">
          <div class="hf-alert-line"><span>Operational alerts</span><span>{summary}</span></div>
          <div class="hf-alert-copy">{escape(detail)}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def _base_figure(y_title: str, height: int = CHART_HEIGHT) -> go.Figure:
    figure = go.Figure()
    figure.update_layout(
        height=height,
        margin={"l": 54, "r": 16, "t": 18, "b": 66},
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",
        font={"family": "Arial, sans-serif", "color": "#1E293B", "size": 12},
        legend={
            "orientation": "h",
            "y": -0.29,
            "yanchor": "top",
            "x": 0,
            "font": {"size": 11, "color": "#1E293B"},
        },
        hovermode="x unified",
        uirevision="hospitalflow-charts",
    )
    figure.update_xaxes(
        showgrid=True,
        gridcolor="#E2E8F0",
        title_text="Simulated time",
        title_font={"size": 12},
        tickfont={"size": 11},
        nticks=6,
        tickformat="%H:%M",
    )
    figure.update_yaxes(
        title_text=y_title,
        gridcolor="#E2E8F0",
        zeroline=False,
        title_font={"size": 12},
        tickfont={"size": 11},
    )
    return figure


def _render_chart_card(title: str, figure: go.Figure, key: str) -> None:
    with st.container(border=True):
        st.markdown(
            f'<div class="hf-chart-title">{escape(title)}</div>',
            unsafe_allow_html=True,
        )
        st.plotly_chart(
            figure,
            width="stretch",
            key=key,
            on_select="ignore",
        )


def _render_operational_charts(data: DashboardData) -> None:
    if not data.trend:
        st.info("Operational charts will appear when analytics history is available.")
        return

    first_row = st.columns(2, gap="small")
    active_figure = _base_figure("Patients")
    active_figure.add_trace(
        go.Scatter(
            x=[row["simulated_at"] for row in data.trend],
            y=[row["active_patient_count"] for row in data.trend],
            name="Active ED",
            mode="lines",
            line={"color": BLUE_PALETTE[0], "width": 2.5},
        )
    )
    active_figure.add_trace(
        go.Scatter(
            x=[row["simulated_at"] for row in data.trend],
            y=[row["waiting_patient_count"] for row in data.trend],
            name="Waiting",
            mode="lines",
            line={"color": BLUE_PALETTE[2], "width": 2},
        )
    )
    with first_row[0]:
        _render_chart_card(
            "Active vs waiting population", active_figure, "active-waiting-chart"
        )

    distribution = data.status_distribution
    with first_row[1]:
        if distribution:
            status_figure = go.Figure(
                go.Bar(
                    x=[row["patient_count"] for row in distribution],
                    y=[
                        STATUS_LABELS.get(row["current_status"], row["current_status"])
                        for row in distribution
                    ],
                    orientation="h",
                    marker={"color": list(BLUE_PALETTE[: len(distribution)])},
                    text=[row["patient_count"] for row in distribution],
                    textposition="outside",
                    cliponaxis=False,
                )
            )
            status_figure.update_layout(
                height=CHART_HEIGHT,
                margin={"l": 125, "r": 34, "t": 12, "b": 62},
                paper_bgcolor="#FFFFFF",
                plot_bgcolor="#FFFFFF",
                font={"family": "Arial, sans-serif", "color": "#1E293B", "size": 12},
                showlegend=False,
                uirevision="hospitalflow-status",
            )
            status_figure.update_xaxes(
                title_text="Patients",
                showgrid=True,
                gridcolor="#E2E8F0",
                zeroline=False,
                tickfont={"size": 11},
                nticks=5,
            )
            status_figure.update_yaxes(
                autorange="reversed",
                automargin=True,
                showgrid=False,
                tickfont={"size": 12},
            )
            with first_row[1]:
                _render_chart_card(
                    "Current patient status",
                    status_figure,
                    "status-distribution-chart",
                )
        else:
            with first_row[1]:
                st.info("No active patients are represented in analytics state.")

    second_row = st.columns(2, gap="small")
    utilization_figure = _base_figure("Utilization (%)")
    utilization_figure.add_trace(
        go.Scatter(
            x=[row["simulated_at"] for row in data.trend],
            y=[float(row["treatment_bed_utilization_percent"]) for row in data.trend],
            name="Bed utilization",
            mode="lines",
            fill="tozeroy",
            fillcolor="rgba(5, 119, 177, 0.10)",
            line={"color": BLUE_PALETTE[1], "width": 2.5},
        )
    )
    with second_row[0]:
        _render_chart_card(
            "Treatment bed utilization",
            utilization_figure,
            "bed-utilization-chart",
        )

    throughput_figure = _base_figure("Visits")
    throughput_figure.add_trace(
        go.Scatter(
            x=[row["simulated_at"] for row in data.trend],
            y=[row["admission_count"] for row in data.trend],
            name="Admissions",
            mode="lines",
            line={"color": BLUE_PALETTE[0], "width": 2.5},
        )
    )
    throughput_figure.add_trace(
        go.Scatter(
            x=[row["simulated_at"] for row in data.trend],
            y=[row["discharge_count"] for row in data.trend],
            name="Discharges",
            mode="lines",
            line={"color": BLUE_PALETTE[2], "width": 2.5},
        )
    )
    with second_row[1]:
        _render_chart_card(
            "Admissions vs discharges",
            throughput_figure,
            "throughput-chart",
        )


def _render_forecasts(data: DashboardData) -> None:
    model_name = os.getenv("HOSPITALFLOW_FORECAST_MODEL_NAME", MODEL_NAME)
    naive_model_name = model_name + "_naive"

    def prediction(model: str, horizon: int) -> dict[str, Any] | None:
        return next(
            (
                row
                for row in data.forecasts
                if row["model_name"] == model
                and row["horizon_minutes"] == horizon
            ),
            None,
        )

    with st.container(border=True):
        st.markdown(
            '<div class="hf-chart-title">Observed and forecast waiting time</div>',
            unsafe_allow_html=True,
        )
        prediction_columns = st.columns(2, gap="small")
        for column, horizon in zip(prediction_columns, (15, 30)):
            holt = prediction(model_name, horizon)
            naive = prediction(naive_model_name, horizon)
            holt_value = (
                format_wait_minutes(holt["predicted_wait_minutes"])
                if holt is not None
                else "Unavailable"
            )
            naive_value = (
                format_wait_minutes(naive["predicted_wait_minutes"])
                if naive is not None
                else "Unavailable"
            )
            with column:
                st.markdown(
                    f"""
                    <div class="hf-prediction">
                      <div class="hf-prediction-label">+{horizon} simulated minutes</div>
                      <div class="hf-prediction-value">{escape(holt_value)}</div>
                      <div class="hf-prediction-baseline">Holt · Naive baseline {escape(naive_value)}</div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

        if data.forecast_history:
            figure = _base_figure(
                "Waiting time (simulated minutes)",
                FORECAST_CHART_HEIGHT,
            )
            history_x = [
                row["observed_at_simulated"] for row in data.forecast_history
            ]
            history_y = [
                float(row["average_wait_minutes"])
                for row in data.forecast_history
            ]
            figure.add_trace(
                go.Scatter(
                    x=history_x,
                    y=history_y,
                    name="Observed",
                    mode="lines+markers",
                    line={"color": "#012169", "width": 2.6},
                    marker={"size": 4},
                )
            )
            if data.forecasts:
                origin = data.forecasts[0]["origin_simulated_at"]
                matching_history = [
                    row
                    for row in data.forecast_history
                    if row["observed_at_simulated"] <= origin
                ]
                origin_value = (
                    float(matching_history[-1]["average_wait_minutes"])
                    if matching_history
                    else None
                )
                forecast_rows = [
                    row
                    for row in data.forecasts
                    if row["horizon_minutes"] in (15, 30)
                ]
                future_end = max(
                    row["target_simulated_at"] for row in forecast_rows
                )
                figure.add_vrect(
                    x0=origin,
                    x1=future_end,
                    fillcolor="#0577B1",
                    opacity=0.08,
                    line_width=0,
                    layer="below",
                )
                figure.add_vline(
                    x=origin,
                    line_dash="dot",
                    line_color="#64748B",
                    line_width=1,
                )
                for name, model, color, dash in (
                    ("Holt", model_name, "#00539B", "dash"),
                    ("Naive baseline", naive_model_name, "#64748B", "dot"),
                ):
                    model_rows = sorted(
                        (
                            row
                            for row in forecast_rows
                            if row["model_name"] == model
                        ),
                        key=lambda row: row["target_simulated_at"],
                    )
                    if not model_rows:
                        continue
                    x_values = [row["target_simulated_at"] for row in model_rows]
                    y_values = [
                        float(row["predicted_wait_minutes"])
                        for row in model_rows
                    ]
                    if origin_value is not None:
                        x_values.insert(0, origin)
                        y_values.insert(0, origin_value)
                    figure.add_trace(
                        go.Scatter(
                            x=x_values,
                            y=y_values,
                            name=name,
                            mode="lines+markers",
                            line={"color": color, "width": 2.5, "dash": dash},
                            marker={"size": 6},
                        )
                    )
            figure.update_xaxes(title_text="Simulated time")
            figure.update_layout(
                legend={
                    "orientation": "h",
                    "y": 1.08,
                    "yanchor": "bottom",
                    "x": 0,
                    "font": {"size": 11, "color": "#1E293B"},
                },
                margin={"l": 60, "r": 18, "t": 28, "b": 54},
            )
            st.plotly_chart(
                figure,
                width="stretch",
                key="wait-forecast-chart",
                on_select="ignore",
            )
        else:
            st.info(
                "Waiting-time observations will appear when forecast history is persisted."
            )

        if data.evaluation:
            evaluation_rows = [
                {
                    "Horizon": f"+{row['horizon_minutes']} simulated min",
                    "Holt MAE (min)": (
                        f"{float(row['holt_mae']):.2f}"
                        if row["holt_mae"] is not None
                        else "—"
                    ),
                    "Holt RMSE (min)": (
                        f"{float(row['holt_rmse']):.2f}"
                        if row["holt_rmse"] is not None
                        else "—"
                    ),
                    "Naive MAE (min)": (
                        f"{float(row['naive_mae']):.2f}"
                        if row["naive_mae"] is not None
                        else "—"
                    ),
                    "Naive RMSE (min)": (
                        f"{float(row['naive_rmse']):.2f}"
                        if row["naive_rmse"] is not None
                        else "—"
                    ),
                    "MAE lead": _evaluation_leader(row, "mae"),
                    "RMSE lead": _evaluation_leader(row, "rmse"),
                    "Matched n": row["sample_count"],
                }
                for row in data.evaluation
            ]
            interpretation = " · ".join(
                f"+{row['horizon_minutes']} min: MAE {_evaluation_leader(row, 'mae')}, "
                f"RMSE {_evaluation_leader(row, 'rmse')} (n={row['sample_count']})"
                for row in data.evaluation
            )
            st.markdown(
                f'<p class="hf-model-note">Live matched out-of-sample results · '
                f'lower error is better · {escape(interpretation)}.</p>',
                unsafe_allow_html=True,
            )
            st.dataframe(
                evaluation_rows,
                hide_index=True,
                width="stretch",
                height=112,
                key="forecast-evaluation-table",
            )
        else:
            st.caption(
                "Live model evaluation will appear when forecast targets have persisted observations."
            )


def _evaluation_leader(row: dict[str, Any], metric: str) -> str:
    holt_value = row[f"holt_{metric}"]
    naive_value = row[f"naive_{metric}"]
    if holt_value is None or naive_value is None:
        return "Unavailable"
    if float(holt_value) == float(naive_value):
        return "Tie"
    return "Holt" if float(holt_value) < float(naive_value) else "Naive"


def _render_event_feed(data: DashboardData) -> None:
    with st.container(border=True):
        st.markdown(
            '<div class="hf-chart-title">Recent synthetic patient events</div>',
            unsafe_allow_html=True,
        )
        if not data.event_feed:
            st.caption("No raw events have been persisted yet.")
            return
        rows = [
            {
                "Patient ID": format_patient_display_id(str(row["patient_id"])),
                "Triage": row["triage_level"],
                "Transition": (
                    f"{STATUS_LABELS.get(row['previous_status'], row['previous_status'] or '—')} "
                    f"→ {STATUS_LABELS.get(row['current_status'], row['current_status'])}"
                ),
                "Simulated time": _format_timestamp(
                    row["simulated_at"], "simulated"
                ),
                "Received UTC": _format_timestamp(row["emitted_at_utc"], "UTC"),
                "Wait (sim min)": (
                    format_wait_minutes(row["wait_time_minutes"])
                    if row["wait_time_minutes"] is not None
                    else "—"
                ),
            }
            for row in data.event_feed
        ]
        st.dataframe(
            rows,
            hide_index=True,
            width="stretch",
            height=300,
            key="recent-event-feed",
        )


def _load_dashboard_section(section: DashboardSection) -> tuple[DashboardData, float]:
    started = perf_counter()
    connection = connect_database(StorageSettings.from_env())
    try:
        data = load_dashboard_data(
            connection,
            model_name=os.getenv("HOSPITALFLOW_FORECAST_MODEL_NAME", MODEL_NAME),
            trend_limit=180,
            section=section,
        )
    finally:
        connection.close()
    return data, perf_counter() - started


header = st.columns([5, 1.25, 1.35], gap="small")
with header[0]:
    st.markdown(
        """
        <div class="hf-brand">
          <div class="hf-brand-icon" aria-hidden="true">
            <svg viewBox="0 0 24 24" fill="none">
              <path d="M2 12h5l2.2-6 4.1 12 2.4-7H22"
                stroke="white" stroke-width="2" stroke-linecap="round"
                stroke-linejoin="round"/>
            </svg>
          </div>
          <div>
            <p class="hf-title">HospitalFlow</p>
            <p class="hf-subtitle">Emergency department operations</p>
          </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with header[1]:
    st.markdown("<div style='height:10px'></div>", unsafe_allow_html=True)
    header_status = st.empty()
with header[2]:
    st.markdown("<div style='height:10px'></div>", unsafe_allow_html=True)
    live_updates = st.toggle(
        "Auto-refresh",
        value=True,
        key="live-updates-toggle",
        help="Pause automatic refresh while exploring charts and tables.",
    )

def _report_refresh_timing(section: str, query_seconds: float, started: float) -> None:
    render_seconds = perf_counter() - started
    if query_seconds >= 1 or render_seconds >= 1:
        LOGGER.warning(
            "Slow dashboard %s refresh: query %.3fs; render %.3fs",
            section,
            query_seconds,
            render_seconds,
        )


@st.fragment(run_every=3 if live_updates else None)
def _refresh_overview() -> None:
    try:
        data, query_seconds = _load_dashboard_section("summary")
    except (psycopg.Error, ValueError):
        LOGGER.exception("Dashboard overview refresh failed")
        _render_system_status(
            None,
            None,
            error="database",
            header_status=header_status,
        )
        st.caption("Live metrics are temporarily unavailable; no fallback values are shown.")
        return

    try:
        stale_after = int(os.getenv("HOSPITALFLOW_STALE_AFTER_SECONDS", "30"))
        latest = data.latest_snapshot
        freshness = classify_freshness(
            latest["latest_event_emitted_at_utc"] if latest is not None else None,
            datetime.now(timezone.utc),
            stale_after,
        )
    except ValueError:
        LOGGER.exception("Dashboard freshness configuration is invalid")
        _render_system_status(
            None,
            None,
            error="database",
            header_status=header_status,
        )
        st.caption("Dashboard freshness configuration is invalid.")
        return

    render_started = perf_counter()
    _render_system_status(data, freshness, header_status=header_status)
    st.subheader("Key metrics")
    _render_kpis(data)
    _render_alerts(data)
    _report_refresh_timing("overview", query_seconds, render_started)


@st.fragment(run_every=90 if live_updates else None)
def _refresh_operations() -> None:
    try:
        data, query_seconds = _load_dashboard_section("operations")
    except (psycopg.Error, ValueError):
        LOGGER.exception("Dashboard operations refresh failed")
        st.error("Operational analytics are temporarily unavailable.")
        return

    render_started = perf_counter()
    st.subheader("Operational analytics")
    _render_operational_charts(data)
    _report_refresh_timing("operations", query_seconds, render_started)


@st.fragment(run_every=90 if live_updates else None)
def _refresh_forecasts() -> None:
    try:
        data, query_seconds = _load_dashboard_section("forecasts")
    except (psycopg.Error, ValueError):
        LOGGER.exception("Dashboard forecast refresh failed")
        st.error("Persisted forecast results are temporarily unavailable.")
        return

    render_started = perf_counter()
    st.subheader("Predictive analytics")
    st.caption(
        "Forecasts use persisted model results; historical and target times are simulated."
    )
    _render_forecasts(data)
    _report_refresh_timing("forecasts", query_seconds, render_started)


@st.fragment(run_every=5 if live_updates else None)
def _refresh_events() -> None:
    try:
        data, query_seconds = _load_dashboard_section("events")
    except (psycopg.Error, ValueError):
        LOGGER.exception("Dashboard event feed refresh failed")
        st.error("Recent patient events are temporarily unavailable.")
        return

    render_started = perf_counter()
    _render_event_feed(data)
    _report_refresh_timing("events", query_seconds, render_started)


_refresh_overview()
_refresh_operations()
_refresh_forecasts()
_refresh_events()
st.divider()
st.caption("Apache Kafka · PostgreSQL · Streamlit")
