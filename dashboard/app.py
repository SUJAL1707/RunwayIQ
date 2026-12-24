"""RunwayIQ dashboard – flight movements at 7 Indian airports, built on the dbt marts.

Run:  streamlit run dashboard/app.py
Reads only the Parquet snapshot in dashboard/data/ (written by `python -m dashboard.export_marts`).
"""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # `streamlit run` from anywhere

from dashboard import charts  # noqa: E402
from dashboard.data import snapshot_dir, snapshot_info, snapshot_version, table  # noqa: E402
from extract.config import AIRPORTS  # noqa: E402

st.set_page_config(page_title="RunwayIQ", page_icon="✈️", layout="wide")

version = snapshot_version()
if version is None:
    st.title("RunwayIQ")
    st.error(
        f"No dashboard snapshot found in `{snapshot_dir()}`.\n\n"
        "Run the pipeline (Airflow) or `python -m dashboard.export_marts` first."
    )
    st.stop()

# ---- load ----------------------------------------------------------------------------
info = snapshot_info(version)
daily = table("mart_daily_airport_traffic", version)
coverage = table("mart_data_coverage", version)
routes = table("mart_routes_daily", version)
hourly = table("mart_hourly_movements", version)
airlines = table("mart_airline_share_daily", version)
weekly = table("mart_weekly_trends", version)
dims = table("dim_airports", version).set_index("airport_icao")

for df, col in [(daily, "flight_date"), (coverage, "flight_date"), (hourly, "flight_date"),
                (airlines, "flight_date"), (routes, "departure_date_utc"),
                (weekly, "week_start")]:
    df[col] = pd.to_datetime(df[col]).dt.date


def iata(icao: str) -> str:
    code = dims["airport_iata"].get(icao)
    return code if isinstance(code, str) and code else icao


LABEL = {icao: f"{city} ({iata(icao)})" for icao, city in AIRPORTS.items()}
ORDER = list(LABEL.values())
COLORS = charts.airport_colors(LABEL)


def with_label(df: pd.DataFrame, col: str = "airport_icao") -> pd.DataFrame:
    return df.assign(airport=df[col].map(LABEL))


# ---- sidebar filters -------------------------------------------------------------------
first_day, last_day = date.fromisoformat(info["first_day"]), date.fromisoformat(info["last_day"])
with st.sidebar:
    st.header("Filters")
    picked = st.date_input(
        "UTC days",
        value=(max(first_day, last_day - timedelta(days=13)), last_day),
        min_value=first_day,
        max_value=last_day,
    )
    start, end = (picked if isinstance(picked, tuple) and len(picked) == 2
                  else (picked[0], picked[0]) if isinstance(picked, tuple) else (picked, picked))
    chosen = st.multiselect("Airports", options=list(AIRPORTS), default=list(AIRPORTS),
                            format_func=LABEL.get)
    if not chosen:
        st.warning("Pick at least one airport.")
        st.stop()
    st.divider()
    st.caption(
        "Data: [OpenSky Network](https://opensky-network.org) (crowd-sourced ADS-B) and "
        "[OurAirports](https://ourairports.com). Days are UTC days; hours are IST."
    )
    st.caption(f"Snapshot exported {pd.Timestamp(info['exported_at']):%d %b %Y %H:%M} UTC.")


def in_range(df: pd.DataFrame, date_col: str = "flight_date",
             airport_col: str | None = "airport_icao") -> pd.DataFrame:
    mask = df[date_col].between(start, end)
    if airport_col:
        mask &= df[airport_col].isin(chosen)
    return df[mask]


d = in_range(daily)
cov = in_range(coverage)
n_days = (end - start).days + 1

# ---- header + KPIs ----------------------------------------------------------------------
st.title("✈️ RunwayIQ")
st.markdown(
    f"Flight movements (arrivals + departures) at **{len(chosen)} Indian airports**, "
    f"**{start:%d %b} – {end:%d %b %Y}** (UTC days). Counts come from a crowd-sourced "
    "receiver network and **undercount real traffic** – see *Data coverage*."
)
# Attribution + full date range in the main area too: on phones the sidebar starts collapsed.
st.caption(
    f"Data: [OpenSky Network](https://opensky-network.org) · "
    f"covers **{first_day:%d %b} – {last_day:%d %b %Y}** "
    f"({(last_day - first_day).days + 1} UTC days) · "
    f"updated {pd.Timestamp(info['exported_at']):%d %b %Y %H:%M} UTC"
)

flagged = cov[cov["is_low_volume"]]
if not flagged.empty:
    items = ", ".join(
        f"{LABEL[r.airport_icao]} on {r.flight_date:%d %b} "
        f"({r.volume_vs_recent_median:.0%} of usual)"
        for r in flagged.itertuples()
    )
    st.warning(f"⚠️ **Low-volume days in this range:** {items}. Likely local receivers "
               "offline, not fewer flights – see *Data coverage*.")

touches_chosen = routes["origin_icao"].isin(chosen) | routes["destination_icao"].isin(chosen)
dom_routes = routes[routes["departure_date_utc"].between(start, end)
                    & routes["is_domestic"] & touches_chosen]


def pair_label(a: str, b: str) -> str:
    x, y = sorted([iata(a), iata(b)])
    return f"{x} ⇄ {y}"


k1, k2, k3, k4 = st.columns(4)
total = int(d["total_movements"].sum())
k1.metric("Movements", f"{total:,}")
k2.metric("Average per day", f"{total / n_days:,.0f}")
if not d.empty:
    busiest = d.groupby("airport_icao")["total_movements"].sum().idxmax()
    k3.metric("Busiest airport", LABEL[busiest])
if not dom_routes.empty:
    top = (dom_routes.assign(pair=[pair_label(a, b) for a, b in
                                   zip(dom_routes["origin_icao"], dom_routes["destination_icao"],
                                       strict=True)])
           .groupby("pair")["flights"].sum())
    k4.metric("Top domestic route", top.idxmax())
    k4.caption(f"{int(top.max()):,} flights with both ends known")

tabs = st.tabs(["Daily traffic", "Busiest routes", "Busiest hours", "Airlines",
                "Weekly trends", "Data coverage"])

# ---- 1. daily traffic -------------------------------------------------------------------
with tabs[0]:
    measure = st.radio("Show", ["Total movements", "Arrivals", "Departures"], horizontal=True)
    col = {"Total movements": "total_movements", "Arrivals": "arrivals",
           "Departures": "departures"}[measure]
    plot = with_label(d).sort_values("flight_date")
    fig = px.line(plot, x="flight_date", y=col, color="airport", markers=True,
                  category_orders={"airport": ORDER}, color_discrete_map=COLORS,
                  labels={col: measure, "flight_date": "UTC day"})
    fig.update_layout(hovermode="x unified")
    charts.show(charts.style(fig, height=420))
    st.caption("Mumbai is only partly covered by OpenSky receivers, so its totals are low "
               "compared with official figures; use it for trends rather than totals.")
    with st.expander("Data table"):
        st.dataframe(
            with_label(d)[["flight_date", "airport", "arrivals", "departures", "total_movements",
                           "domestic_movements", "international_movements",
                           "unknown_type_movements"]].sort_values(["flight_date", "airport"]),
            hide_index=True, width="stretch")

# ---- 2. routes ---------------------------------------------------------------------------
with tabs[1]:
    c1, c2, c3 = st.columns([2, 2, 1])
    combine = c1.toggle("Combine both directions", value=True)
    tracked_only = c2.toggle("Only routes between tracked airports", value=False)
    top_n = c3.number_input("Top", min_value=5, max_value=30, value=15, step=5)
    r = dom_routes
    if tracked_only:
        r = r[r["origin_icao"].isin(AIRPORTS) & r["destination_icao"].isin(AIRPORTS)]
    if combine:
        r = r.assign(route_label=[pair_label(a, b) for a, b in
                                  zip(r["origin_icao"], r["destination_icao"], strict=True)])
    else:
        r = r.assign(route_label=[f"{iata(a)} → {iata(b)}" for a, b in
                                  zip(r["origin_icao"], r["destination_icao"], strict=True)])
    agg = (r.groupby("route_label", as_index=False)["flights"].sum()
           .sort_values("flights", ascending=False).head(int(top_n)))
    agg["per_day"] = agg["flights"] / n_days
    fig = px.bar(agg.iloc[::-1], x="flights", y="route_label", orientation="h",
                 hover_data={"per_day": ":.1f"},
                 labels={"flights": "Flights", "route_label": "Route", "per_day": "Per day"})
    fig.update_traces(marker_color=charts.series_color(0))
    charts.show(charts.style(fig, height=max(320, 26 * len(agg) + 60), legend=False))
    st.caption("Domestic routes touching the selected airports. Only flights with **both** "
               "origin and destination known are counted (about 70% of flights), so these are "
               "relative rankings, not true route volumes.")
    with st.expander("Data table"):
        st.dataframe(agg.rename(columns={"route_label": "route"}), hide_index=True,
                     width="stretch")

# ---- 3. busiest hours --------------------------------------------------------------------
with tabs[2]:
    h = in_range(hourly)
    days_per_airport = d.groupby("airport_icao")["flight_date"].nunique()
    by_hour = (h.groupby(["airport_icao", "hour_ist"], as_index=False)["movements"].sum())
    by_hour["avg_per_day"] = by_hour["movements"] / by_hour["airport_icao"].map(days_per_airport)
    grid = (with_label(by_hour)
            .pivot_table(index="airport", columns="hour_ist", values="avg_per_day", fill_value=0)
            .reindex(index=[LABEL[a] for a in AIRPORTS if a in chosen],
                     columns=range(24), fill_value=0))
    st.subheader("Average movements per hour (IST)")
    fig = go.Figure(go.Heatmap(
        z=grid.values, x=[f"{hr:02d}:00" for hr in grid.columns], y=grid.index,
        colorscale=charts.sequential_scale(), xgap=2, ygap=2,
        hovertemplate="%{y}<br>%{x} IST<br>%{z:.1f} movements/day<extra></extra>",
        colorbar={"title": "per day", "thickness": 10},
    ))
    fig.update_yaxes(autorange="reversed", showgrid=False)
    fig.update_xaxes(type="category", tickangle=0, dtick=2)
    charts.show(charts.style(fig, height=60 + 44 * len(grid), legend=False))

    one = st.selectbox("Arrivals vs departures for", chosen, format_func=LABEL.get)
    h1 = h[h["airport_icao"] == one].groupby(["hour_ist", "movement_type"],
                                             as_index=False)["movements"].sum()
    h1["avg_per_day"] = h1["movements"] / max(days_per_airport.get(one, 1), 1)
    h1["movement_type"] = h1["movement_type"].str.capitalize() + "s"
    fig = px.bar(h1, x="hour_ist", y="avg_per_day", color="movement_type", barmode="group",
                 color_discrete_map={"Arrivals": charts.series_color(0),
                                     "Departures": charts.series_color(1)},
                 labels={"hour_ist": "Hour (IST)", "avg_per_day": "Movements per day",
                         "movement_type": ""})
    fig.update_xaxes(dtick=1)
    charts.show(charts.style(fig, height=340))
    with st.expander("Data table"):
        st.dataframe(grid.round(1), width="stretch")

# ---- 4. airlines -------------------------------------------------------------------------
with tabs[3]:
    a = in_range(airlines)
    a = a.assign(group=a["airline_key"].where(a["airline_key"].isin(charts.AIRLINE_SLOT),
                                              "OTHER"))
    names = (a[a["group"] != "OTHER"].groupby("group")["airline_name"].first()
             .to_dict() | {"OTHER": charts.OTHER_AIRLINES})
    share = a.groupby(["airport_icao", "group"], as_index=False)["movements"].sum()
    airport_total = share.groupby("airport_icao")["movements"].transform("sum")
    share["share"] = share["movements"] / airport_total
    share = with_label(share).assign(airline=lambda x: x["group"].map(names))
    airline_order = [names[k] for k in charts.AIRLINE_SLOT if k in names] + [charts.OTHER_AIRLINES]
    fig = px.bar(share, x="share", y="airport", color="airline", orientation="h",
                 category_orders={"airline": airline_order,
                                  "airport": [LABEL[x] for x in AIRPORTS if x in chosen]},
                 color_discrete_map={names[k]: charts.airline_color(k) for k in names},
                 hover_data={"movements": ":,", "share": ":.1%"},
                 labels={"share": "Share of movements", "airport": "", "airline": ""})
    fig.update_traces(marker_line_width=2, marker_line_color=charts.surface())  # 2px gaps
    fig.update_xaxes(tickformat=".0%", range=[0, 1])
    fig.update_layout(barcornerradius=0)
    charts.show(charts.style(fig, height=70 + 46 * len(chosen)))
    st.caption("Airline = first 3 letters of the callsign (ICAO airline code), e.g. "
               "IGO123 → IndiGo. *Other airlines* includes non-airline traffic "
               "(private, cargo, military callsigns).")
    overall = (in_range(airlines).groupby(["airline_key", "airline_name"], as_index=False)
               ["movements"].sum().sort_values("movements", ascending=False))
    overall["share"] = overall["movements"] / overall["movements"].sum()
    with st.expander("All airlines (selected airports and days)"):
        st.dataframe(overall.head(40), hide_index=True, width="stretch",
                     column_config={"share": st.column_config.NumberColumn(format="percent")})

# ---- 5. weekly trends --------------------------------------------------------------------
with tabs[4]:
    w = weekly[weekly["airport_icao"].isin(chosen)
               & weekly["week_start"].between(start - timedelta(days=6), end)]
    w = with_label(w).sort_values("week_start")
    fig = px.line(w, x="week_start", y="avg_daily_movements", color="airport", markers=True,
                  category_orders={"airport": ORDER}, color_discrete_map=COLORS,
                  labels={"week_start": "Week starting (Mon)",
                          "avg_daily_movements": "Average movements per day"})
    weeks = sorted(w["week_start"].unique())
    fig.update_xaxes(tickvals=weeks, ticktext=[f"{x:%d %b}" for x in weeks])
    charts.show(charts.style(fig, height=380))
    st.caption("Weeks are compared on **average movements per day**, so a week with only some "
               "days loaded is still comparable. Change is against the previous week only.")
    low = coverage[coverage["is_low_volume"] & coverage["airport_icao"].isin(chosen)]
    low_weeks = {(r.airport_icao, r.flight_date - timedelta(days=r.flight_date.weekday()))
                 for r in low.itertuples()}
    hit = [f"{LABEL[a]} (week of {wk:%d %b})" for a, wk in sorted(low_weeks)
           if wk in set(w["week_start"])]
    if hit:
        st.warning("⚠️ These weeks include low-volume days (receiver gaps), so their averages "
                   "and week-over-week changes are distorted: " + ", ".join(hit) + ".")
    tbl = w.assign(
        change=w["wow_change_pct"].map(
            lambda v: "" if pd.isna(v) else f"{'▲' if v > 0 else '▼' if v < 0 else '■'} "
                                            f"{v:+.1%}"),
        week=w["week_start"].map(lambda x: f"{x:%d %b}"),
        complete=w["is_complete_week"].map({True: "Yes", False: "Partial"}),
    )[["airport", "week", "days_with_data", "complete", "avg_daily_movements", "change"]]
    st.dataframe(tbl.sort_values(["airport", "week"]), hide_index=True,
                 width="stretch",
                 column_config={
                     "days_with_data": "Days loaded",
                     "avg_daily_movements": st.column_config.NumberColumn("Avg/day", format="%.0f"),
                     "change": "vs previous week",
                 })

# ---- 6. coverage -------------------------------------------------------------------------
with tabs[5]:
    st.info(
        "**Why Pune and Hyderabad are missing.** Before building the pipeline, a 3-day check "
        "found OpenSky returned only ~5 flights/day for Pune (VAPO) and none for Hyderabad "
        "(VOHS). Neither airport ever appeared as the origin of flights arriving in Delhi "
        "either – there are simply no volunteer receivers close enough to hear aircraft "
        "taking off or landing there. Both were dropped and replaced by Ahmedabad and Kochi, "
        "which are well covered. Mumbai is kept but only partly covered.",
        icon="ℹ️",
    )
    st.markdown(
        "OpenSky only knows a flight's origin or destination if a volunteer receiver heard "
        "it near that airport. **Unknown other end** = share of a day's movements whose "
        "origin (for arrivals) or destination (for departures) is unknown – lower is better. "
        "**Volume vs usual** compares a day with the airport's median of the 7 days before."
    )
    c = with_label(cov)
    grid = (c.pivot_table(index="airport", columns="flight_date",
                          values="pct_unknown_other_end")
            .reindex([LABEL[x] for x in AIRPORTS if x in chosen]))
    fig = go.Figure(go.Heatmap(
        z=grid.values, x=[f"{x:%d %b}" for x in grid.columns], y=grid.index,
        colorscale=charts.sequential_scale(), zmin=0, zmax=0.6, xgap=2, ygap=2,
        text=(grid.values * 100).round(0), texttemplate="%{text:.0f}%",
        hovertemplate="%{y}<br>%{x}<br>%{z:.0%} unknown other end<extra></extra>",
        colorbar={"title": "unknown", "tickformat": ".0%", "thickness": 10},
    ))
    fig.update_yaxes(autorange="reversed", showgrid=False)
    st.subheader("Unknown other end, by day")
    charts.show(charts.style(fig, height=60 + 44 * len(grid), legend=False))

    st.subheader("Flagged airport-days")
    issues = c[c["is_low_volume"] | c["is_low_coverage"] | ~c["is_fully_extracted"]].copy()
    if issues.empty:
        st.success("✅ No flagged airport-days in this range.")
    else:
        issues["status"] = [
            "⚠️ Low volume" if lv else "⚠️ Many unknowns" if lc else "⛔ Not fully extracted"
            for lv, lc in zip(issues["is_low_volume"], issues["is_low_coverage"], strict=True)
        ]
        st.dataframe(
            issues[["flight_date", "airport", "status", "total_movements",
                    "volume_vs_recent_median", "pct_unknown_other_end"]]
            .sort_values(["flight_date", "airport"]),
            hide_index=True, width="stretch",
            column_config={
                "volume_vs_recent_median": st.column_config.NumberColumn(
                    "Volume vs usual", format="percent"),
                "pct_unknown_other_end": st.column_config.NumberColumn(
                    "Unknown other end", format="percent"),
            })
    with st.expander("Data table"):
        st.dataframe(
            c[["flight_date", "airport", "total_movements", "volume_vs_recent_median",
               "pct_arrivals_unknown_origin", "pct_departures_unknown_destination",
               "pct_unknown_other_end"]].sort_values(["flight_date", "airport"]),
            hide_index=True, width="stretch")
