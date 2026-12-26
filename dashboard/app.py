"""Streamlit dashboard for WFM schedule adherence analytics."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

DATA_DIR = Path(__file__).parent / "data"

DAY_ORDER = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
DAY_BY_ISODOW = dict(enumerate(DAY_ORDER, start=1))

TEAM_COLORS: dict[str, str] = {
    "Enterprise": "#0f766e",
    "Support-Tier2": "#2563eb",
    "Retention": "#6366f1",
    "Support-Tier1": "#d97706",
    "Billing": "#dc2626",
}

HEATMAP_SCALE: list[list[float | str]] = [
    [0.0, "#b91c1c"],
    [0.45, "#f59e0b"],
    [0.72, "#fde68a"],
    [0.86, "#5eead4"],
    [1.0, "#0f766e"],
]


def _pct(numerator: float, denominator: float) -> float | None:
    """Return percentage from summed numerator/denominator, or None if denominator <= 0."""
    if denominator <= 0:
        return None
    return 100.0 * numerator / denominator


def _fmt_pct(value: float | None, decimals: int = 2) -> str:
    """Format a percentage KPI value safely."""
    if value is None:
        return "—"
    return f"{value:.{decimals}f}%"


def _team_color(team: str) -> str:
    """Return consistent chart color for a team."""
    return TEAM_COLORS.get(team, "#475569")


@st.cache_data
def load_tables() -> dict[str, pd.DataFrame]:
    """Load pre-aggregated Parquet datasets shipped alongside the dashboard."""
    team_daily = pd.read_parquet(DATA_DIR / "team_daily.parquet")
    agent_daily = pd.read_parquet(DATA_DIR / "agent_daily.parquet")
    interval_heatmap = pd.read_parquet(DATA_DIR / "interval_heatmap.parquet")
    worst_intervals = pd.read_parquet(DATA_DIR / "worst_intervals.parquet")

    for frame in (team_daily, agent_daily, worst_intervals):
        frame["local_date"] = pd.to_datetime(frame["local_date"]).dt.date

    worst_intervals["local_interval_start"] = pd.to_datetime(
        worst_intervals["local_interval_start"]
    )
    return {
        "team_daily": team_daily,
        "agent_daily": agent_daily,
        "interval_heatmap": interval_heatmap,
        "worst_intervals": worst_intervals,
    }


def _team_chain(teams: pd.Series) -> str:
    """Join consecutive distinct team names with arrows to preserve transfer order."""
    chain: list[str] = []
    for team in teams:
        team_name = str(team)
        if not chain or chain[-1] != team_name:
            chain.append(team_name)
    return " → ".join(chain)


def _build_team_bar(team_df: pd.DataFrame, fleet_adherence: float | None) -> go.Figure:
    """Build horizontal bar chart of duration-weighted adherence by team."""
    grouped = (
        team_df.groupby("team", as_index=False)[["in_adherence_seconds", "scheduled_seconds"]]
        .sum()
        .query("scheduled_seconds > 0")
    )
    grouped["adherence_pct"] = 100.0 * grouped["in_adherence_seconds"] / grouped["scheduled_seconds"]
    grouped = grouped.sort_values("adherence_pct", ascending=True)

    fig = go.Figure(
        go.Bar(
            x=grouped["adherence_pct"],
            y=grouped["team"],
            orientation="h",
            marker_color=[_team_color(t) for t in grouped["team"]],
            text=[f"{v:.1f}%" for v in grouped["adherence_pct"]],
            textposition="outside",
            cliponaxis=False,
            hovertemplate=(
                "<b>%{y}</b><br>"
                "Adherence: %{x:.2f}%<br>"
                "Scheduled: %{customdata:.1f} h<extra></extra>"
            ),
            customdata=grouped["scheduled_seconds"] / 3600.0,
        )
    )

    if fleet_adherence is not None:
        fig.add_vline(
            x=fleet_adherence,
            line_dash="dash",
            line_color="#334155",
            line_width=1.5,
            layer="below",
            annotation_text=f"Filtered avg {fleet_adherence:.1f}%",
            annotation_position="top",
            annotation_font={"size": 11, "color": "#334155"},
        )

    fig.update_layout(
        height=340,
        margin={"l": 10, "r": 40, "t": 34, "b": 16},
        xaxis={"title": "Adherence (%)", "range": [0, 106.0], "ticksuffix": "%"},
        yaxis={"title": None},
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        showlegend=False,
    )
    return fig


def _build_daily_trend(
    team_df: pd.DataFrame,
    partial_dates: list | None = None,
) -> go.Figure:
    """Build daily adherence trend line chart by team from summed seconds."""
    grouped = (
        team_df.groupby(["local_date", "team"], as_index=False)[
            ["in_adherence_seconds", "scheduled_seconds"]
        ]
        .sum()
        .query("scheduled_seconds > 0")
        .sort_values(["team", "local_date"])
    )
    grouped["adherence_pct"] = 100.0 * grouped["in_adherence_seconds"] / grouped["scheduled_seconds"]

    fig = go.Figure()
    for team in sorted(grouped["team"].unique()):
        sub = grouped[grouped["team"] == team]
        fig.add_trace(
            go.Scatter(
                x=sub["local_date"],
                y=sub["adherence_pct"],
                mode="lines",
                name=team,
                line={"color": _team_color(team), "width": 2.2},
                hovertemplate=(
                    f"<b>{team}</b><br>"
                    "Date: %{x}<br>"
                    "Adherence: %{y:.2f}%<extra></extra>"
                ),
            )
        )

    for pdate in partial_dates or []:
        x_val = pdate.isoformat()
        fig.add_shape(
            type="line",
            x0=x_val,
            x1=x_val,
            y0=0,
            y1=1,
            yref="paper",
            line={"color": "#64748b", "width": 1.3, "dash": "dot"},
        )
        fig.add_annotation(
            x=x_val,
            y=1.0,
            yref="paper",
            text="Partial day",
            showarrow=False,
            font={"size": 10, "color": "#64748b"},
            xanchor="right",
            yanchor="top",
            xshift=-4,
        )

    min_val = float(grouped["adherence_pct"].min())
    y_low = 70.0 if min_val >= 70.0 else max(0.0, float(int(min_val // 5) * 5))
    fig.update_layout(
        height=340,
        margin={"l": 10, "r": 16, "t": 34, "b": 16},
        xaxis={"title": "Local date"},
        yaxis={"title": "Adherence (%)", "range": [y_low, 100.5], "ticksuffix": "%"},
        legend={
            "orientation": "h",
            "yanchor": "bottom",
            "y": 1.02,
            "xanchor": "left",
            "x": 0.0,
            "title": None,
        },
        hovermode="x unified",
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    return fig


def _build_heatmap(heatmap_df: pd.DataFrame) -> go.Figure:
    """Build Mon..Sun x hour 0..23 adherence heatmap aggregated by summed seconds."""
    agg = (
        heatmap_df.groupby(["isodow", "local_hour"], as_index=False)[
            ["in_adherence_seconds", "scheduled_seconds"]
        ]
        .sum()
        .query("scheduled_seconds > 0")
    )
    agg["adherence_pct"] = 100.0 * agg["in_adherence_seconds"] / agg["scheduled_seconds"]
    agg["scheduled_hours"] = agg["scheduled_seconds"] / 3600.0

    hours = list(range(24))
    isodows = list(range(1, 8))
    z_pivot = agg.pivot(index="isodow", columns="local_hour", values="adherence_pct").reindex(
        index=isodows, columns=hours
    )
    h_pivot = agg.pivot(index="isodow", columns="local_hour", values="scheduled_hours").reindex(
        index=isodows, columns=hours
    )

    custom_text = []
    for day_idx in isodows:
        row = []
        for hour in hours:
            pct_val = z_pivot.loc[day_idx, hour]
            hrs_val = h_pivot.loc[day_idx, hour]
            if pd.isna(pct_val):
                row.append("No scheduled shifts")
            else:
                row.append(f"Adherence: {pct_val:.1f}%<br>Scheduled: {hrs_val:,.0f} h")
        custom_text.append(row)

    fig = go.Figure(
        go.Heatmap(
            z=z_pivot.to_numpy(),
            x=[f"{h:02d}" for h in hours],
            y=[DAY_BY_ISODOW[d] for d in isodows],
            customdata=custom_text,
            hovertemplate="<b>%{y} %{x}:00</b><br>%{customdata}<extra></extra>",
            colorscale=HEATMAP_SCALE,
            zmin=50,
            zmax=100,
            colorbar={"title": "%", "ticksuffix": "%", "thickness": 12},
            xgap=1,
            ygap=1,
            hoverongaps=False,
        )
    )
    fig.update_layout(
        height=350,
        margin={"l": 10, "r": 10, "t": 12, "b": 16},
        xaxis={"title": "Local hour of day", "dtick": 2},
        yaxis={"title": None, "autorange": "reversed"},
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    return fig


def main() -> None:
    st.set_page_config(
        page_title="WFM Schedule Adherence Dashboard",
        page_icon="📊",
        layout="wide",
    )

    data = load_tables()
    team_daily = data["team_daily"]
    agent_daily = data["agent_daily"]
    interval_heatmap = data["interval_heatmap"]
    worst_intervals = data["worst_intervals"]

    all_sites = sorted(team_daily["site"].unique())
    all_teams = sorted(team_daily["team"].unique())
    n_agents = int(agent_daily["agent_id"].nunique())

    daily_counts = team_daily.groupby("local_date")["agent_days"].sum()
    median_agent_days = float(daily_counts.median())
    complete_dates = sorted(daily_counts[daily_counts >= 0.5 * median_agent_days].index)
    partial_dates = sorted(daily_counts[daily_counts < 0.5 * median_agent_days].index)

    with st.sidebar:
        st.header("Filters")
        selected_sites = st.multiselect("Site", options=all_sites, default=all_sites)
        selected_teams = st.multiselect("Team", options=all_teams, default=all_teams)
        include_partial = False
        if partial_dates:
            partial_label = (
                f"Include partial spillover day ({partial_dates[0].isoformat()})"
                if len(partial_dates) == 1
                else "Include partial spillover days "
                f"({', '.join(d.isoformat() for d in partial_dates)})"
            )
            include_partial = st.checkbox(partial_label, value=False)

        active_dates = sorted(daily_counts.index) if include_partial else complete_dates
        active_team = team_daily[team_daily["local_date"].isin(active_dates)]
        active_agent = agent_daily[agent_daily["local_date"].isin(active_dates)]
        active_worst = worst_intervals[worst_intervals["local_date"].isin(active_dates)]
        min_date = active_team["local_date"].min()
        max_date = active_team["local_date"].max()

        date_range = st.slider(
            "Date range (local date)",
            min_value=min_date,
            max_value=max_date,
            value=(min_date, max_date),
            format="YYYY-MM-DD",
        )
        st.divider()
        st.caption(
            "All KPIs and team aggregates are computed from summed seconds "
            "(duration-weighted), never unweighted averages of daily percentages."
        )

    day_summary = (
        f"{len(complete_dates)} complete local days"
        if not include_partial or not partial_dates
        else (
            f"{len(complete_dates)} complete + {len(partial_dates)} partial "
            f"local day{'s' if len(partial_dates) != 1 else ''}"
        )
    )
    st.title("WFM Schedule Adherence Dashboard")
    st.caption(
        f"Synthetic demo dataset (simulated team profiles) · {n_agents} agents · "
        f"{len(all_sites)} sites · {min_date.isoformat()} to {max_date.isoformat()} ({day_summary})"
    )

    if not selected_sites or not selected_teams:
        st.info("Select at least one site and one team in the sidebar to view metrics.")
        st.stop()

    start_date, end_date = date_range if isinstance(date_range, tuple) else (date_range, date_range)

    filtered_team = active_team[
        active_team["site"].isin(selected_sites)
        & active_team["team"].isin(selected_teams)
        & active_team["local_date"].between(start_date, end_date)
    ]
    if filtered_team.empty or filtered_team["scheduled_seconds"].sum() <= 0:
        st.warning("No scheduled intervals match the selected filters.")
        st.stop()

    filtered_agent = active_agent[
        active_agent["site"].isin(selected_sites)
        & active_agent["team"].isin(selected_teams)
        & active_agent["local_date"].between(start_date, end_date)
    ]
    filtered_heatmap = interval_heatmap[interval_heatmap["site"].isin(selected_sites)]
    filtered_worst = active_worst[
        active_worst["site"].isin(selected_sites)
        & active_worst["team"].isin(selected_teams)
        & active_worst["local_date"].between(start_date, end_date)
    ].copy()

    # KPI tiles strictly from summed seconds
    sched_s = float(filtered_team["scheduled_seconds"].sum())
    in_adh_s = float(filtered_team["in_adherence_seconds"].sum())
    worked_s = float(filtered_team["worked_seconds"].sum())
    handle_s = float(filtered_team["handle_seconds"].sum())
    avail_s = float(filtered_team["available_seconds"].sum())
    absent_s = float(filtered_team["absent_scheduled_seconds"].sum())

    adherence = _pct(in_adh_s, sched_s)
    conformance = _pct(worked_s, sched_s)
    occupancy = _pct(handle_s, handle_s + avail_s)
    absence_shrinkage = _pct(absent_s, sched_s)

    kpi_cols = st.columns(4)
    with kpi_cols[0]:
        st.metric(
            "Adherence",
            _fmt_pct(adherence),
            help="100 × sum(in_adherence_seconds) / sum(scheduled_seconds)",
            border=True,
        )
    with kpi_cols[1]:
        st.metric(
            "Conformance",
            _fmt_pct(conformance),
            help="100 × sum(worked_seconds) / sum(scheduled_seconds)",
            border=True,
        )
    with kpi_cols[2]:
        st.metric(
            "Occupancy",
            _fmt_pct(occupancy),
            help="100 × sum(handle_seconds) / sum(handle_seconds + available_seconds)",
            border=True,
        )
    with kpi_cols[3]:
        st.metric(
            "Absence Shrinkage",
            _fmt_pct(absence_shrinkage),
            help="100 × sum(absent_scheduled_seconds) / sum(scheduled_seconds)",
            border=True,
        )

    # Row 1: Team comparison & daily trend
    visible_partial = (
        [d for d in partial_dates if start_date <= d <= end_date] if include_partial else []
    )
    row1_left, row1_right = st.columns(2)
    with row1_left:
        st.subheader("Adherence by Team")
        st.plotly_chart(_build_team_bar(filtered_team, adherence))
        st.caption(
            "Team differences are driven by simulated generator profiles to demonstrate "
            "team-level WFM analysis, not real operational findings."
        )
    with row1_right:
        st.subheader("Daily Adherence Trend by Team")
        st.plotly_chart(_build_daily_trend(filtered_team, partial_dates=visible_partial))
        if visible_partial:
            detail = ", ".join(
                f"{d.isoformat()}: {int(daily_counts[d])} agent-days" for d in visible_partial
            )
            st.caption(
                f"Dotted line marks partial spillover day ({detail} vs "
                f"{round(median_agent_days)} normally)."
            )

    # Row 2: Heatmap (full width for crisp 24h readability)
    st.subheader("Hour-of-Day × Weekday Adherence")
    st.caption("Filtered by site only (full 30-day period, all teams).")
    if filtered_heatmap.empty:
        st.info("No heatmap data for the selected sites.")
    else:
        st.plotly_chart(_build_heatmap(filtered_heatmap))

    # Row 3: Worst 15-min intervals (full width so no columns clip)
    st.subheader("Worst 15-Min Intervals")
    st.caption("Top gaps by lost adherence minutes (filtered by site, team, and date).")
    if filtered_worst.empty:
        st.info("No worst-interval records match the current filters.")
    else:
        filtered_worst["adherence_gap_min"] = filtered_worst["adherence_gap_seconds"] / 60.0
        worst_display = filtered_worst.sort_values("adherence_gap_min", ascending=False)[
            [
                "local_interval_start",
                "site",
                "team",
                "agents_scheduled",
                "adherence_pct",
                "adherence_gap_min",
            ]
        ]
        st.dataframe(
            worst_display,
            hide_index=True,
            height=318,
            column_config={
                "local_interval_start": st.column_config.DatetimeColumn(
                    "Interval Start", format="YYYY-MM-DD HH:mm"
                ),
                "site": st.column_config.TextColumn("Site"),
                "team": st.column_config.TextColumn("Team"),
                "agents_scheduled": st.column_config.NumberColumn("Agents", format="%d"),
                "adherence_pct": st.column_config.NumberColumn("Adherence", format="%.1f%%"),
                "adherence_gap_min": st.column_config.NumberColumn("Gap (min)", format="%.1f"),
            },
        )

    # Row 4: Bottom 10 agents by adherence
    st.subheader("Bottom 10 Agents by Adherence")
    st.caption("→ indicates an SCD2 mid-month team transfer (metrics combined per agent).")
    sched_agents = filtered_agent[filtered_agent["scheduled_seconds"] > 0]
    if sched_agents.empty:
        st.info("No scheduled agent days match the current filters.")
    else:
        agent_agg = (
            sched_agents.sort_values(["agent_id", "local_date"])
            .groupby("agent_id", as_index=False)
            .agg(
                name=("name", "last"),
                site=("site", "last"),
                team=("team", _team_chain),
                skill=("skill", "last"),
                scheduled_seconds=("scheduled_seconds", "sum"),
                in_adherence_seconds=("in_adherence_seconds", "sum"),
                worked_seconds=("worked_seconds", "sum"),
            )
            .query("scheduled_seconds > 0")
        )
        agent_agg["scheduled_hours"] = agent_agg["scheduled_seconds"] / 3600.0
        agent_agg["adherence_pct"] = (
            100.0 * agent_agg["in_adherence_seconds"] / agent_agg["scheduled_seconds"]
        )
        agent_agg["conformance_pct"] = (
            100.0 * agent_agg["worked_seconds"] / agent_agg["scheduled_seconds"]
        )
        bottom_agents = agent_agg.sort_values("adherence_pct", ascending=True).head(10)[
            [
                "agent_id",
                "name",
                "site",
                "team",
                "skill",
                "scheduled_hours",
                "adherence_pct",
                "conformance_pct",
            ]
        ]
        st.dataframe(
            bottom_agents,
            hide_index=True,
            column_config={
                "agent_id": st.column_config.NumberColumn("Agent ID", format="%d"),
                "name": st.column_config.TextColumn("Name"),
                "site": st.column_config.TextColumn("Site"),
                "team": st.column_config.TextColumn("Team"),
                "skill": st.column_config.TextColumn("Skill"),
                "scheduled_hours": st.column_config.NumberColumn("Scheduled (h)", format="%.1f"),
                "adherence_pct": st.column_config.NumberColumn("Adherence", format="%.1f%%"),
                "conformance_pct": st.column_config.NumberColumn("Conformance", format="%.1f%%"),
            },
        )


if __name__ == "__main__":
    main()
