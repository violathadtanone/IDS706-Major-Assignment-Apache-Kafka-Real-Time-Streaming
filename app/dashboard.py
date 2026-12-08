from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from time import perf_counter
from typing import Any

import plotly.graph_objects as go
import psycopg
import streamlit as st

from hospitalflow.dashboard_data import (
    DashboardData,
    DashboardSection,
    Freshness,
    classify_freshness,
    load_dashboard_data,
)
from hospitalflow.forecasting import MODEL_NAME
from hospitalflow.storage import StorageSettings, connect_database


LOGGER = logging.getLogger("hospitalflow.dashboard")
LOGGER.setLevel(logging.INFO)
CHART_HEIGHT = 320
FORECAST_CHART_HEIGHT = 380
BLUE_PALETTE = ("#012169", "#00539B", "#0577B1", "#5B9ACB")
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
    .stApp { background: #F7F9FC; }
    .block-container {
        max-width: 1440px;
        padding-top: 1.15rem;
        padding-bottom: 1.5rem;
    }
    h2 {
        color: #012169;
        font-size: 1.55rem !important;
        font-weight: 700 !important;
        margin-top: 1.15rem !important;
        margin-bottom: 0.6rem !important;
    }
    h3 {
        color: #012169;
        font-size: 1.28rem !important;
        font-weight: 700 !important;
    }
    [data-testid="stMetric"] {
        padding: 2px 0;
    }
    [data-testid="stMetricValue"] {
        color: #012169;
        font-size: 1.85rem;
        font-weight: 700;
    }
    [data-testid="stMetricLabel"] {
        color: #334A68;
        font-size: 0.98rem;
        font-weight: 650;
    }
    [data-testid="stVerticalBlockBorderWrapper"] {
        background: #FFFFFF;
        border-color: #D7E0EC;
        border-radius: 8px;
    }
    [data-testid="stCaptionContainer"] {
        color: #52647C;
        font-size: 0.88rem;
    }
    .hf-header {
        display: flex;
        min-height: 132px;
        flex-direction: column;
        justify-content: center;
        background: #012169;
        color: #FFFFFF;
        border-radius: 10px;
        padding: 22px 30px;
        margin: 0 0 8px;
    }
    .hf-title {
        color: #FFFFFF;
        font-size: 2.7rem;
        font-weight: 700;
        line-height: 1.2;
        margin: 0;
    }
    .hf-subtitle {
        color: #E8F1FA;
        font-size: 1.25rem;
        margin: 5px 0 0;
    }
    .hf-disclaimer {
        color: #52647C;
        font-size: 0.9rem;
        margin: 4px 0 10px;
    }
    .hf-status {
        border: 1px solid #E0E6EF;
        border-radius: 8px;
        padding: 9px 14px;
        background: #FFFFFF;
        margin: 4px 0 12px;
    }
    .hf-status-live { color: #236B45; }
    .hf-status-stale { color: #8A5A00; }
    .hf-status-offline { color: #B42318; }
    .hf-status-awaiting { color: #00539B; }
    @media (max-width: 700px) {
        .block-container { padding-top: 0.6rem; }
        .hf-header { min-height: 108px; padding: 16px; }
        .hf-title { font-size: 2rem; }
        .hf-subtitle { font-size: 1rem; }
    }
    </style>
    """,
    unsafe_allow_html=True,
)
st.markdown(
    """
    <div class="hf-header">
      <p class="hf-title">HospitalFlow</p>
      <p class="hf-subtitle">Emergency Department Operations Intelligence</p>
    </div>
    """,
    unsafe_allow_html=True,
)
st.markdown(
    '<p class="hf-disclaimer">Synthetic data only · Academic project · '
    "Not affiliated with Duke University or any healthcare provider.</p>",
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
        return "LIVE · RECENT EVENTS", "live"
    if freshness.state == "stale":
        return "STALE · NO RECENT EVENTS", "stale"
    return "AWAITING EVENTS", "awaiting"


def _render_system_status(
    data: DashboardData | None,
    freshness: Freshness | None,
    query_seconds: float | None = None,
    error: str | None = None,
) -> None:
    if error is not None:
        st.markdown(
            '<div class="hf-status hf-status-offline"><strong>'
            "OFFLINE · DATABASE UNAVAILABLE</strong></div>",
            unsafe_allow_html=True,
        )
        st.error("Unable to refresh PostgreSQL data. Check service health and configuration.")
        return
    if data is None or data.latest_snapshot is None or freshness is None:
        label, css_state = _freshness_status(Freshness("awaiting", None))
        st.markdown(
            f'<div class="hf-status hf-status-{css_state}"><strong>{label}</strong>'
            "</div>",
            unsafe_allow_html=True,
        )
        st.info("No analytics snapshots are available yet. Start the simulator and consumers.")
        return

    label, css_state = _freshness_status(freshness)
    st.markdown(
        f'<div class="hf-status hf-status-{css_state}"><strong>{label}</strong></div>',
        unsafe_allow_html=True,
    )
    latest = data.latest_snapshot
    last_event = latest["latest_event_emitted_at_utc"]
    simulated_at = latest["simulated_at"]
    latency = latest["pipeline_latency_seconds"]
    status_columns = st.columns([1.15, 1.4, 1.05, 1.4, 1.0], gap="small")
    status_columns[0].caption(
        f"Last event · UTC\n{_format_timestamp(last_event, 'UTC')}"
    )
    latency_display = (
        f"{float(latency):.2f} sec"
        if latency is not None and float(latency) >= 0
        else "Unavailable"
    )
    status_columns[1].caption(
        f"Pipeline latency\n{latency_display}"
    )
    status_columns[2].caption(
        f"Dashboard query\n{query_seconds:.2f} sec"
        if query_seconds is not None
        else "Dashboard query\nUnavailable"
    )
    status_columns[3].caption(
        f"Simulated clock\n{_format_timestamp(simulated_at, 'simulated')}"
    )
    status_columns[4].caption("Data source\nPostgreSQL")
    if freshness.state == "stale" and freshness.age_seconds is not None:
        st.warning(
            f"Latest event is {freshness.age_seconds:.0f} seconds old; "
            "displayed metrics reflect the last persisted snapshot."
        )


def _format_wait_minutes(value: Any) -> str:
    if value is None:
        return "—"
    minutes = float(value)
    if minutes < 0:
        return "Unavailable"
    if minutes < 60:
        return f"{minutes:,.1f} min"
    whole_tenths = round(minutes * 10)
    hours, remaining_tenths = divmod(whole_tenths, 600)
    return f"{hours:,}h {remaining_tenths / 10:04.1f}m"


def _metric_value(value: Any, suffix: str = "") -> str:
    if value is None:
        return "—"
    if isinstance(value, int):
        return f"{value:,}{suffix}"
    return f"{float(value):,.1f}{suffix}"


def _render_kpis(data: DashboardData) -> None:
    latest = data.latest_snapshot
    rolling_window = int(os.getenv("HOSPITALFLOW_ROLLING_WINDOW_MINUTES", "60"))
    window_description = f"trailing {rolling_window} simulated minutes"
    if latest is None:
        values: list[tuple[str, str, str, str]] = [
            ("Active ED patients", "—", "Active visits", "Currently active emergency visits."),
            ("Waiting patients", "—", "In the waiting room", "Patients currently awaiting treatment."),
            (
                "Rolling average wait",
                "—",
                window_description,
                f"Arrival-to-treatment average in the {window_description}.",
            ),
            (
                "Treatment bed utilization",
                "—",
                "Occupied / configured beds",
                "Occupied treatment beds divided by configured capacity.",
            ),
            (
                "ED throughput",
                "—",
                window_description,
                f"Admissions and discharges in the {window_description}.",
            ),
            (
                "Predicted wait · +30 sim min",
                "—",
                "Latest persisted Holt estimate",
                "Forecast persisted by the independent analytics consumer.",
            ),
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
        occupied = latest["treatment_beds_occupied"]
        capacity = latest["treatment_bed_capacity"]
        rolling_wait = latest["rolling_average_wait_minutes"]
        forecast_help = (
            f"Latest persisted Holt estimate; "
            f"{float(thirty_minute_forecast):,.1f} simulated minutes."
            if thirty_minute_forecast is not None
            else "No persisted +30-minute Holt forecast is available."
        )
        values = [
            (
                "Active ED patients",
                _metric_value(latest["active_patient_count"]),
                "Currently in the ED",
                "Patients in an active emergency-department status.",
            ),
            (
                "Waiting patients",
                _metric_value(latest["waiting_patient_count"]),
                "Awaiting treatment",
                "Patients currently in the waiting room.",
            ),
            (
                "Rolling average wait",
                _format_wait_minutes(rolling_wait),
                f"Arrival to treatment · {window_description}",
                (
                    f"Precise value: {float(rolling_wait):,.1f} simulated minutes."
                    if rolling_wait is not None
                    else "No treatment-start observations in the rolling window."
                ),
            ),
            (
                "Treatment bed utilization",
                f"{float(latest['treatment_bed_utilization_percent']):.0f}%",
                f"{occupied:,} / {capacity:,} occupied",
                "Occupied treatment beds divided by configured bed capacity.",
            ),
            (
                "ED throughput",
                _metric_value(latest["throughput_count"], " visits"),
                f"Admissions + discharges · {window_description}",
                f"Admissions and discharges over the {window_description}.",
            ),
            (
                "Predicted wait · +30 sim min",
                _format_wait_minutes(thirty_minute_forecast),
                "Holt forecast · not calculated in dashboard",
                forecast_help,
            ),
        ]

    for row_start in (0, 3):
        columns = st.columns(3, gap="medium")
        for column, metric in zip(columns, values[row_start : row_start + 3]):
            label, value, context, help_text = metric
            with column:
                with st.container(border=True):
                    st.metric(label, value, help=help_text)
                    st.caption(context)


def _render_alerts(data: DashboardData) -> None:
    latest = data.latest_snapshot
    if latest is None:
        st.info("Alerts will appear when analytics snapshots are available.")
        return
    reasons = latest["alert_reasons"] or []
    if not reasons:
        with st.container(border=True):
            st.success("No active operational alerts in the latest persisted snapshot.")
        return
    alert_items = [
        f"**{reason.replace('_', ' ').title()}** — "
        f"{ALERT_MESSAGES.get(reason, 'An operational alert was recorded.')}"
        for reason in reasons
    ]
    with st.container(border=True):
        st.markdown(f"**{len(reasons)} active operational alerts**")
        st.markdown("  \n".join(alert_items))
        oldest_wait = latest["oldest_wait_minutes"]
        if oldest_wait is not None:
            st.caption(
                f"Oldest current wait: {_format_wait_minutes(oldest_wait)} "
                f"({float(oldest_wait):,.1f} simulated minutes)."
            )


def _base_figure(title: str, y_title: str, height: int = CHART_HEIGHT) -> go.Figure:
    figure = go.Figure()
    figure.update_layout(
        title={
            "text": title,
            "x": 0.03,
            "xanchor": "left",
            "font": {"size": 17, "color": "#012169"},
        },
        height=height,
        margin={"l": 24, "r": 20, "t": 58, "b": 56},
        paper_bgcolor="#FFFFFF",
        plot_bgcolor="#FFFFFF",
        font={"family": "Arial, sans-serif", "color": "#012169", "size": 14},
        legend={
            "orientation": "h",
            "y": -0.24,
            "x": 0,
            "font": {"size": 13, "color": "#334A68"},
        },
        hovermode="x unified",
        uirevision="hospitalflow-charts",
    )
    figure.update_xaxes(
        showgrid=True,
        gridcolor="#EDF1F6",
        title_text="Simulated time",
        title_font={"size": 13},
        tickfont={"size": 12},
    )
    figure.update_yaxes(
        title_text=y_title,
        gridcolor="#DDE5EF",
        zeroline=False,
        title_font={"size": 13},
        tickfont={"size": 12},
    )
    return figure


def _render_operational_charts(data: DashboardData) -> None:
    first_row = st.columns(2, gap="large")
    second_row = st.columns(2, gap="large")

    if not data.trend:
        for column in (*first_row, *second_row):
            with column:
                with st.container(border=True):
                    st.info("No analytics history is available for this chart yet.")
        return

    active_figure = _base_figure("Active and waiting population", "Patients")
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
        with st.container(border=True):
            st.plotly_chart(
                active_figure,
                width="stretch",
                key="active-waiting-chart",
                on_select="ignore",
            )

    distribution = data.status_distribution
    with first_row[1]:
        if distribution:
            status_figure = go.Figure(
                go.Pie(
                    labels=[
                        STATUS_LABELS.get(row["current_status"], row["current_status"])
                        for row in distribution
                    ],
                    values=[row["patient_count"] for row in distribution],
                    hole=0.56,
                    marker={"colors": list(BLUE_PALETTE)},
                    textinfo="label+value",
                    sort=False,
                )
            )
            status_figure.update_layout(
                title={
                    "text": "Current active ED status",
                    "x": 0.03,
                    "font": {"size": 17, "color": "#012169"},
                },
                height=CHART_HEIGHT,
                margin={"l": 20, "r": 20, "t": 58, "b": 20},
                paper_bgcolor="#FFFFFF",
                font={"family": "Arial, sans-serif", "color": "#012169", "size": 14},
                showlegend=False,
                uirevision="hospitalflow-status",
            )
            with st.container(border=True):
                st.plotly_chart(
                    status_figure,
                    width="stretch",
                    key="status-distribution-chart",
                    on_select="ignore",
                )
        else:
            with st.container(border=True):
                st.info("No active patients are currently represented in analytics state.")

    utilization_figure = _base_figure("Treatment bed utilization", "Utilization (%)")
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
        with st.container(border=True):
            st.plotly_chart(
                utilization_figure,
                width="stretch",
                key="bed-utilization-chart",
                on_select="ignore",
            )

    throughput_figure = _base_figure(
        "Admissions versus discharges · trailing simulated hour",
        "Visits",
    )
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
        with st.container(border=True):
            st.plotly_chart(
                throughput_figure,
                width="stretch",
                key="throughput-chart",
                on_select="ignore",
            )


def _render_forecasts(data: DashboardData) -> None:
    if data.forecast_history:
        figure = _base_figure(
            "Observed and forecast waiting time",
            "Waiting time (simulated minutes)",
            FORECAST_CHART_HEIGHT,
        )
        history_x = [
            row["observed_at_simulated"] for row in data.forecast_history
        ]
        history_y = [
            float(row["average_wait_minutes"]) for row in data.forecast_history
        ]
        figure.add_trace(
            go.Scatter(
                x=history_x,
                y=history_y,
                name="Observed wait",
                mode="lines+markers",
                line={"color": BLUE_PALETTE[0], "width": 2.5},
                marker={"size": 5},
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
            future_end = max(row["target_simulated_at"] for row in data.forecasts)
            figure.add_vrect(
                x0=origin,
                x1=future_end,
                fillcolor="#E8F1FA",
                opacity=0.6,
                line_width=0,
                layer="below",
            )
            figure.add_vline(
                x=origin,
                line_dash="dot",
                line_color="#334A68",
                annotation_text="Forecast origin",
                annotation_position="top left",
            )
            model_name = os.getenv("HOSPITALFLOW_FORECAST_MODEL_NAME", MODEL_NAME)
            for row in data.forecasts:
                is_naive = row["model_name"] == model_name + "_naive"
                color = {
                    (False, 15): BLUE_PALETTE[2],
                    (False, 30): BLUE_PALETTE[0],
                    (True, 15): BLUE_PALETTE[3],
                    (True, 30): BLUE_PALETTE[1],
                }[(is_naive, row["horizon_minutes"])]
                x_values = [origin, row["target_simulated_at"]]
                y_values = [
                    origin_value,
                    float(row["predicted_wait_minutes"]),
                ]
                if origin_value is None:
                    x_values = [row["target_simulated_at"]]
                    y_values = [float(row["predicted_wait_minutes"])]
                figure.add_trace(
                    go.Scatter(
                        x=x_values,
                        y=y_values,
                        name=(
                            f"{'Naive' if is_naive else 'Holt'} · "
                            f"+{row['horizon_minutes']} sim min"
                        ),
                        mode="lines+markers",
                        line={
                            "color": color,
                            "width": 2.8,
                            "dash": "dash" if is_naive else "solid",
                        },
                        marker={"size": 7},
                    )
                )
        with st.container(border=True):
            st.plotly_chart(
                figure,
                width="stretch",
                key="wait-forecast-chart",
                on_select="ignore",
            )
    else:
        with st.container(border=True):
            st.info(
                "Forecasts are unavailable until sufficient regularly spaced "
                "waiting-time history has been persisted."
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
                "MAE leader": _evaluation_leader(row, "mae"),
                "RMSE leader": _evaluation_leader(row, "rmse"),
                "Matched samples": row["sample_count"],
            }
            for row in data.evaluation
        ]
        with st.container(border=True):
            st.markdown("**Live out-of-sample evaluation · lower error is better**")
            st.dataframe(
                evaluation_rows,
                hide_index=True,
                width="stretch",
                key="forecast-evaluation-table",
            )
            st.caption(
                "Current leaders (lower is better): "
                + " · ".join(
                    f"+{row['horizon_minutes']} sim min — "
                    f"MAE {_evaluation_leader(row, 'mae')}, "
                    f"RMSE {_evaluation_leader(row, 'rmse')} "
                    f"(n={row['sample_count']})"
                    for row in data.evaluation
                )
                + ". Based on matched, completed out-of-sample predictions."
            )
    else:
        st.info(
            "Forecast evaluation will appear after at least one forecast target "
            "has a persisted observation."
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
    if not data.event_feed:
        with st.container(border=True):
            st.info("No raw events have been persisted yet.")
        return
    rows = [
        {
            "Patient ID": str(row["patient_id"])[:8],
            "Triage": row["triage_level"],
            "Transition": (
                f"{row['previous_status'] or '—'} -> {row['current_status']}"
            ),
            "Simulated timestamp": _format_timestamp(
                row["simulated_at"], "simulated"
            ),
            "Wait (sim min)": (
                f"{float(row['wait_time_minutes']):.1f}"
                if row["wait_time_minutes"] is not None
                else "—"
            ),
        }
        for row in data.event_feed
    ]
    with st.container(border=True):
        st.dataframe(
            rows,
            hide_index=True,
            width="stretch",
            height=310,
            key="recent-event-feed",
        )


def _load_dashboard_section(section: DashboardSection) -> tuple[DashboardData, float]:
    started = perf_counter()
    connection = connect_database(StorageSettings.from_env())
    try:
        data = load_dashboard_data(
            connection,
            model_name=os.getenv("HOSPITALFLOW_FORECAST_MODEL_NAME", MODEL_NAME),
            section=section,
        )
    finally:
        connection.close()
    return data, perf_counter() - started


@st.fragment(run_every="3s")
def _refresh_live_summary(
    status_slot: Any,
    kpi_slot: Any,
    alert_slot: Any,
) -> None:
    try:
        data, query_seconds = _load_dashboard_section("summary")
    except (psycopg.Error, ValueError):
        LOGGER.exception("Dashboard summary refresh failed")
        with status_slot:
            _render_system_status(None, None, error="database")
        with kpi_slot:
            st.info("Executive metrics are temporarily unavailable.")
        with alert_slot:
            st.info("Operational alerts are temporarily unavailable.")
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
        st.error("Dashboard freshness configuration is invalid.")
        return
    render_started = perf_counter()
    with status_slot:
        _render_system_status(data, freshness, query_seconds)
    with kpi_slot:
        _render_kpis(data)
    with alert_slot:
        _render_alerts(data)
    LOGGER.info(
        "Dashboard summary query %.3fs; render %.3fs",
        query_seconds,
        perf_counter() - render_started,
    )


@st.fragment(run_every="9s")
def _refresh_operational_charts(chart_slot: Any) -> None:
    try:
        data, query_seconds = _load_dashboard_section("operations")
    except (psycopg.Error, ValueError):
        LOGGER.exception("Operational charts refresh failed")
        with chart_slot:
            st.error("Operational charts are temporarily unavailable.")
        return
    render_started = perf_counter()
    with chart_slot:
        _render_operational_charts(data)
        render_seconds = perf_counter() - render_started
        st.caption(
            f"Operational charts refreshed · query {query_seconds:.2f}s · "
            f"render {render_seconds:.2f}s"
        )
    LOGGER.info(
        "Operational charts query %.3fs; render %.3fs",
        query_seconds,
        render_seconds,
    )


@st.fragment(run_every="12s")
def _refresh_forecasts(forecast_slot: Any) -> None:
    try:
        data, query_seconds = _load_dashboard_section("forecasts")
    except (psycopg.Error, ValueError):
        LOGGER.exception("Predictive analytics refresh failed")
        with forecast_slot:
            st.error("Forecasts and evaluation are temporarily unavailable.")
        return
    render_started = perf_counter()
    with forecast_slot:
        _render_forecasts(data)
        render_seconds = perf_counter() - render_started
        st.caption(
            f"Forecasts refreshed · query {query_seconds:.2f}s · "
            f"render {render_seconds:.2f}s"
        )
    LOGGER.info(
        "Forecasts query %.3fs; render %.3fs",
        query_seconds,
        render_seconds,
    )


@st.fragment(run_every="5s")
def _refresh_event_feed(event_slot: Any) -> None:
    try:
        data, query_seconds = _load_dashboard_section("events")
    except (psycopg.Error, ValueError):
        LOGGER.exception("Patient event feed refresh failed")
        with event_slot:
            st.error("The recent patient event feed is temporarily unavailable.")
        return
    render_started = perf_counter()
    with event_slot:
        _render_event_feed(data)
        render_seconds = perf_counter() - render_started
    LOGGER.info(
        "Event feed query %.3fs; render %.3fs",
        query_seconds,
        render_seconds,
    )


status_slot = st.container()
st.subheader("Executive overview")
summary_slot = st.container()
st.subheader("Operational alerts")
alerts_slot = st.container()
st.subheader("Operational analytics")
charts_slot = st.container()
st.subheader("Predictive analytics")
st.caption(
    "Forecasts use persisted five-minute simulated-time observations. "
    "Evaluation compares matched, completed out-of-sample predictions."
)
forecasts_slot = st.container()
st.subheader("Recent synthetic patient events")
st.caption("Patient IDs are shortened for display; stored identifiers are unchanged.")
event_slot = st.container()
_refresh_live_summary(status_slot, summary_slot, alerts_slot)
_refresh_operational_charts(charts_slot)
_refresh_forecasts(forecasts_slot)
_refresh_event_feed(event_slot)
st.divider()
st.caption("Apache Kafka · PostgreSQL · Streamlit | Synthetic simulation for academic use.")
