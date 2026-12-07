"""SkyTrace dashboard (Streamlit). Reads the pipeline outputs in <processed>.

streamlit run dashboard/app.py
SKYTRACE_CONFIG=configs/project.yaml streamlit run dashboard/app.py   # another config

Files are read through a cache keyed on their modification time: switching pages or
widgets does not read the disk again, and a pipeline rerun shows up on the next click.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import pandas as pd
import plotly.express as px
import pyarrow as pa
import pyarrow.dataset as ds
import streamlit as st

from skytrace.config import data_paths, load_config, study_days

CFG = load_config(os.environ.get("SKYTRACE_CONFIG"))
PATHS = data_paths(CFG)
R = PATHS.processed
DAYS = study_days(CFG)
REGION = CFG["region"].get("name", "study region").replace("_", " ").title()

st.set_page_config(page_title="SkyTrace", layout="wide")
st.title("SkyTrace")
st.caption(f"{REGION} · {DAYS[0]:%B %d}–{DAYS[-1]:%d, %Y} · UTC")
if not ((R / "flights_report.json").exists() or (R / "conditions").exists()):
    st.error(f"No results in {R}. Run python jobs/run_pipeline.py first.")
    st.stop()

# Chart colours: the first two slots of a colour-blind-checked categorical palette, with
# separate steps for the light and dark themes. SURFACE is Streamlit's background; it
# draws the gap between stacked bar parts.
_DARK = getattr(getattr(st.context, "theme", None), "type", None) == "dark"
SERIES = ("#338ced", "#e76624") if _DARK else ("#257de0", "#f47230")
SURFACE = "#0e1117" if _DARK else "#ffffff"

# ----------------------------------------------------------------------------- reading


def _stamp(path: Path) -> float:
    return path.stat().st_mtime if path.exists() else 0.0


@st.cache_data(show_spinner=False)
def _read(path: str, stamp: float) -> pd.DataFrame | dict | list:
    """`stamp` (the modification time) is only there to key the cache."""
    p = Path(path)
    if p.suffix == ".json":
        return json.loads(p.read_text())
    if p.suffix == ".csv":
        return pd.read_csv(p)
    return pd.read_parquet(p)


def read(path: Path):
    """A pipeline output (Parquet folder, CSV or JSON), cached until it changes on disk."""
    return _read(str(path), _stamp(path))


def need(*paths: Path, hint: str) -> None:
    """Stop the page with `hint` while any of `paths` has not been produced yet."""
    if not all(p.exists() for p in paths):
        st.info(hint)
        st.stop()


@st.cache_resource(show_spinner=False, max_entries=2)
def _waypoints(path: str, stamp: float) -> ds.Dataset:
    """List the `waypoints` files once: on a Windows drive under WSL that takes ~0.5 s."""
    return ds.dataset(
        path,
        format="parquet",
        partitioning=ds.partitioning(pa.schema([("date", pa.string())]), flavor="hive"),
    )


@st.cache_data(show_spinner=False, max_entries=200)
def _track(path: str, stamp: float, flight_id: str, dates: tuple[str, ...]) -> pd.DataFrame:
    table = _waypoints(path, stamp).to_table(
        columns=["ts", "lon", "lat", "pcr_0"],
        filter=ds.field("date").isin(list(dates)) & (ds.field("flight_id") == flight_id),
    )
    return table.to_pandas().sort_values("ts")


def segment_track(flight_id: str, first_utc: pd.Timestamp, last_utc: pd.Timestamp) -> pd.DataFrame:
    """Positions of one flight segment. `waypoints` is partitioned by date, so only the
    days the segment spans are opened, not the whole week."""
    days = pd.date_range(first_utc.normalize(), last_utc.normalize(), freq="D")
    path = R / "waypoints"
    return _track(str(path), _stamp(path), flight_id, tuple(days.strftime("%Y-%m-%d")))


# ------------------------------------------------------------------------------ charts


def short(n: float) -> str:
    """252976898 -> '253.0M'."""
    for size, unit in ((1e9, "B"), (1e6, "M"), (1e3, "k")):
        if abs(n) >= size:
            return f"{n / size:.1f}{unit}"
    return f"{n:,.0f}"


def show(fig, **layout) -> None:
    """Thin bars with rounded ends and an untitled legend, then render."""
    fig.update_layout(
        bargap=0.4, barcornerradius=4, legend_title_text="", margin={"t": 30, "b": 0}, **layout
    )
    st.plotly_chart(fig)


def hbar(frame: pd.DataFrame, x: str, y: str, xlabel: str, text: list[str] | None = None) -> None:
    """One series of horizontal bars, in the frame's order from the top."""
    fig = px.bar(frame, x=x, y=y, orientation="h", text=text, labels={x: xlabel, y: ""})
    fig.update_traces(marker_color=SERIES[0], hovertemplate="%{y}: %{x:,}<extra></extra>")
    fig.update_yaxes(autorange="reversed", type="category")
    if text is not None:
        fig.update_traces(textposition="outside", cliponaxis=False)
        fig.update_xaxes(range=[0, frame[x].max() * 1.25])
    show(fig, height=60 + 30 * len(frame))


def table(frame: pd.DataFrame) -> None:
    """The numbers behind a chart, folded away."""
    with st.expander("Table"):
        st.dataframe(frame, hide_index=True)


# ------------------------------------------------------------------------- flight data

FUNNEL = {
    "input": "Raw rows, worldwide",
    "valid_icao24": "Valid aircraft address",
    "has_position": "Has time, position and altitude",
    "airborne": "Airborne",
    "in_ingest_box": "Inside the candidate boxes",
    "cruise_altitude": "At cruise altitude",
    "on_file_date": "On the file's UTC day",
    "after_thinning": "Thinned",
    "in_region": "Inside the study region",
}
AIRLINES = {
    "AA": "American",
    "AS": "Alaska",
    "B6": "JetBlue",
    "DL": "Delta",
    "F9": "Frontier",
    "G4": "Allegiant",
    "HA": "Hawaiian",
    "MQ": "Envoy",
    "NK": "Spirit",
    "OH": "PSA",
    "OO": "SkyWest",
    "UA": "United",
    "WN": "Southwest",
    "YX": "Republic",
    "9E": "Endeavor",
}


def flight_data() -> None:
    need(R / "flights_report.json", hint="No flights yet: run jobs/build_flights.py.")
    rep = read(R / "flights_report.json")
    routes = read(R / "routes_report.json") if (R / "routes_report.json").exists() else None
    totals, prm = rep["totals"], rep["parameters"]

    kpi = st.columns(4)
    kpi[0].metric("Positions", f"{totals['positions']:,}")
    kpi[1].metric("Aircraft", f"{totals['aircraft']:,}")
    kpi[2].metric("Flight segments", f"{totals['flight_segments']:,}")
    if routes:
        kpi[3].metric(
            "Matched to an airline flight",
            f"{routes['match_rate']:.0%}",
            help="Segments with exactly one BTS on-time record of the same aircraft.",
        )
    st.caption(
        f"Built by jobs/build_flights.py from {len(rep['days'])} ADSB.lol days "
        f"in {rep.get('elapsed_seconds', 0):.0f} s."
    )

    cleaning, per_day, airlines, types = st.tabs(
        ["Cleaning", "Per day", "Airlines and routes", "Aircraft types"]
    )

    with cleaning:
        labels = {
            **FUNNEL,
            "cruise_altitude": f"At or above {prm['min_altitude_m']:,} m",
            "after_thinning": f"One per aircraft per {prm['thin_seconds']} s",
        }
        counts = rep["row_counts"]
        f = pd.DataFrame(
            {"step": [labels.get(k, k) for k in counts], "rows": [int(v) for v in counts.values()]}
        )
        f["pct_of_raw"] = (100 * f.rows / f.rows.iloc[0]).round(2)
        f["removed"] = (f.rows.shift() - f.rows).fillna(0).astype("int64")
        hbar(
            f,
            "rows",
            "step",
            "Rows left",
            [f"{short(r)} · {p:.1f}%" for r, p in zip(f.rows, f.pct_of_raw)],
        )
        st.caption(
            "Rows left after each step, from the raw worldwide files to the study region. "
            "Percentages are of the raw rows."
        )
        table(f)
        s = rep.get("sampling_interval_before_thinning") or {}
        if s.get("median_s") is not None:
            a, b, c = st.columns(3)
            a.metric("Report interval, 10th percentile", f"{s['p10_s']:.1f} s")
            b.metric("Median", f"{s['median_s']:.1f} s")
            c.metric("90th percentile", f"{s['p90_s']:.1f} s")
            st.caption(
                f"Seconds between an aircraft's consecutive reports before thinning, over "
                f"{s['intervals']:,} intervals. Thinning keeps one position per aircraft per "
                f"{prm['thin_seconds']} s."
            )

    with per_day:
        d = pd.DataFrame(rep["per_day"])
        names = {
            "Positions": "positions",
            "Aircraft": "aircraft",
            "Flight segments": "flight_segments",
        }
        measure = st.radio("Measure", list(names), horizontal=True, key="day_measure")
        col = names[measure]
        fig = px.bar(d, x="date", y=col, labels={"date": "UTC day", col: measure})
        fig.update_traces(marker_color=SERIES[0], hovertemplate="%{x}: %{y:,}<extra></extra>")
        fig.update_xaxes(type="category")
        show(fig, height=320)
        st.caption("Aircraft and flight segments that cross midnight UTC count on both days.")
        table(d)
        if rep.get("subregions"):
            st.subheader("Candidate subregions")
            sub = pd.DataFrame(rep["subregions"])
            week = (
                sub.groupby("subregion", sort=False)
                .agg(
                    aircraft_per_day=("aircraft", "mean"),
                    positions=("positions", "sum"),
                    positions_per_1000_km2_per_day=("positions_per_1000_km2", "mean"),
                )
                .round(0)
                .reset_index()
            )
            st.dataframe(week, hide_index=True)
            st.caption(
                "Thinned positions inside each candidate box, before clipping to the study "
                "region: the inputs to the region decision (docs/decisions.md, decision 1)."
            )

    with airlines:
        if routes is None:
            st.info("No routes yet: run jobs/build_routes.py.")
        else:
            a, b, c = st.columns(3)
            a.metric("Matched", f"{routes['matched']:,}")
            b.metric(
                "Not in BTS",
                f"{routes['not_in_bts']:,}",
                help="International, cargo and private flights, and aircraft without a unique tail number.",
            )
            c.metric(
                "Ambiguous",
                f"{routes['ambiguous']:,}",
                help="More than one BTS flight covers the segment.",
            )
            air = (
                pd.Series(routes.get("airlines", {}), name="segments", dtype="int64")
                .rename_axis("code")
                .reset_index()
                .sort_values("segments", ascending=False)
            )
            air["airline"] = [f"{AIRLINES.get(k, k)} ({k})" for k in air.code]
            st.markdown("**Matched segments per airline**")
            hbar(air, "segments", "airline", "Matched segments")
            table(air[["airline", "segments"]])
            if (R / "airport_pairs.csv").exists():
                st.markdown("**Busiest airport pairs**")
                st.dataframe(read(R / "airport_pairs.csv").head(20), hide_index=True)

    with types:
        path = R / "aircraft_types.csv"
        if not path.exists():
            st.info("No aircraft types yet: run python -m skytrace.flights.aircraft.")
        else:
            counts = read(path).typecode.dropna().value_counts()
            top = counts.head(15).rename_axis("type").reset_index(name="aircraft")
            hbar(top, "aircraft", "type", "Aircraft")
            st.caption(
                f"{counts.sum():,} of {totals['aircraft']:,} aircraft have one known type in "
                f"the OpenSky aircraft database, {counts.size} types in all; the 15 most common "
                "are shown."
            )
            table(counts.rename_axis("type").reset_index(name="aircraft"))


# ----------------------------------------------------------------------------- streams


@st.cache_data(show_spinner=False)
def _source_log(log: str, stamp: float) -> dict[int, list[str]]:
    """batchId -> input file names, from the file source's log in the checkpoint."""
    found: dict[int, set[str]] = {}
    for entry in Path(log).iterdir():
        if entry.name.startswith(".") or entry.suffix == ".tmp":
            continue
        for line in entry.read_text().splitlines()[1:]:  # the first line is the log version
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            found.setdefault(int(rec["batchId"]), set()).add(rec["path"].rsplit("/", 1)[-1])
    return {k: sorted(v) for k, v in found.items()}


def _input_label(names: list[str]) -> str:
    if len(names) != 1:
        return f"{len(names)} files" if names else ""
    day = re.search(r"\d{4}-\d{2}-\d{2}", names[0])
    return day.group(0) if day else names[0]


def stream_view(progress: Path, checkpoint: Path) -> None:
    if not progress.exists():
        st.info("No batches published for this stream yet.")
        return
    log = checkpoint / "sources" / "0"
    inputs = _source_log(str(log), _stamp(log)) if log.is_dir() else {}
    rows = []
    for p in read(progress):
        ms = p.get("durationMs", {})
        total = ms.get("triggerExecution", 0) / 1000
        work = ms.get("addBatch", 0) / 1000
        rows.append(
            {
                "batch": p["batchId"],
                "input": _input_label(inputs.get(p["batchId"], [])),
                "rows": p["numInputRows"],
                "seconds": round(total, 2),
                "rows_per_second": round(p.get("processedRowsPerSecond") or 0),
                "screening_s": round(work, 2),
                "bookkeeping_s": round(max(total - work, 0), 2),
                "started_utc": p["timestamp"],
            }
        )
    b = pd.DataFrame(rows)
    by_input = b.input.ne("").all() and b.input.is_unique
    b["bar"] = b.input if by_input else "batch " + b.batch.astype(str)

    kpi = st.columns(4)
    kpi[0].metric("Micro-batches", len(b))
    kpi[1].metric("Positions screened", f"{b.rows.sum():,}")
    kpi[2].metric("Median rows per second", f"{b.rows_per_second.median():,.0f}")
    kpi[3].metric("Total time", f"{b.seconds.sum():.0f} s")

    parts = {"screening_s": "Screening (Spark job)", "bookkeeping_s": "Planning and checkpointing"}
    long = b.melt(id_vars="bar", value_vars=list(parts), var_name="part", value_name="s")
    long["part"] = long.part.map(parts)
    fig = px.bar(
        long,
        x="bar",
        y="s",
        color="part",
        color_discrete_sequence=SERIES,
        category_orders={"part": list(parts.values())},
        labels={"bar": "Input file" if by_input else "Micro-batch", "s": "Seconds", "part": ""},
    )
    fig.update_traces(
        marker_line_color=SURFACE,
        marker_line_width=2,
        hovertemplate="%{x}<br>%{fullData.name}: %{y:.1f} s<extra></extra>",
    )
    fig.update_xaxes(type="category")
    show(fig, height=340, legend={"orientation": "h", "y": 1.12, "x": 0})
    st.caption(
        "Each micro-batch reads one inbox file. `jobs/stream_match.py prepare` writes one "
        "file per study day, so in the historical replay each bar is one day. Screening is "
        "the Spark job that adds weather and contrail flags; the rest is Spark planning the "
        "batch and writing its checkpoint. The first batch also starts Spark's workers."
    )
    st.dataframe(b.drop(columns="bar"), hide_index=True)


# ------------------------------------------------------------------------------- pages

section = st.sidebar.radio(
    "Explore",
    [
        "Flight data",
        "Atmospheric conditions",
        "Airport routes",
        "Regional corridors",
        "Altitude experiments",
        "Spark scaling",
        "Stream progress",
    ],
    key="section",
)

if section == "Flight data":
    flight_data()

elif section == "Atmospheric conditions":
    need(R / "conditions", hint="No conditions yet: run jobs/build_summaries.py.")
    cond = read(R / "conditions")
    cond["day"] = cond.day.astype(str)
    day = st.selectbox("Day", sorted(cond.day.unique()))
    a = cond[cond.day == day].copy()
    a["Favorable (%)"] = 100 * a.favorable / a.valid
    st.plotly_chart(
        px.density_heatmap(
            a,
            x="hour_utc",
            y="altitude_band_ft",
            z="Favorable (%)",
            histfunc="avg",
            nbinsx=24,
            nbinsy=a.altitude_band_ft.nunique(),
            labels={"hour_utc": "UTC hour", "altitude_band_ft": "Altitude band (ft)"},
        )
    )
    st.caption("Bands are 2,000 ft tall. Percentages use positions with valid weather matches.")
    st.dataframe(a, hide_index=True)

elif section == "Airport routes":
    path = R / "route_exposure.csv"
    need(path, hint="No airport routes: run jobs/build_routes.py, then jobs/build_summaries.py.")
    pairs = read(path)
    origin = st.selectbox("Departure airport", sorted(pairs.origin.unique()))
    subset = pairs[pairs.origin == origin].copy()
    subset["exposure_hours"] = subset.pcr_seconds / 3600
    st.plotly_chart(
        px.bar(subset.nlargest(15, "exposure_hours"), x="destination", y="exposure_hours")
    )
    st.caption(
        "Unique matches to reported domestic flights. Exposure is time spent in favorable air."
    )
    st.dataframe(subset, hide_index=True)
    scen = R / "altitude_scenarios.csv"
    if scen.exists():
        modeled = read(scen)
        if "origin" in modeled:
            baseline = modeled[(modeled.shift_ft == 0) & (modeled.origin == origin)].copy()
            if len(baseline):
                baseline["baseline_EF_TJ"] = baseline.energy_forcing_J / 1e12
                st.subheader("Modeled cruise sections on these routes")
                st.dataframe(
                    baseline[
                        [
                            "flight_id",
                            "origin",
                            "destination",
                            "modeled_type",
                            "baseline_EF_TJ",
                            "fuel_kg",
                        ]
                    ],
                    hide_index=True,
                )

elif section == "Regional corridors":
    need(
        R / "corridors",
        R / "flight_screening",
        R / "waypoints",
        hint="No corridors yet: run jobs/match_weather.py, then jobs/build_summaries.py.",
    )
    c = read(R / "corridors")
    c["favorable_hours"] = c.pcr_seconds / 3600
    c = c.sort_values("favorable_hours", ascending=False).reset_index(drop=True)
    st.caption("Entry and exit are the first and last observed 1° cells inside the region.")
    st.dataframe(c.head(30), hide_index=True)
    f = read(R / "flight_screening").sort_values("pcr_seconds", ascending=False)
    row = st.selectbox(
        "Inspect corridor",
        list(c.head(30).index),
        format_func=lambda i: f"{c.loc[i, 'entry_cell']} → {c.loc[i, 'exit_cell']}",
    )
    legs = f[(f.entry_cell == c.loc[row, "entry_cell"]) & (f.exit_cell == c.loc[row, "exit_cell"])]
    fid = st.selectbox("Regional flight segment", legs.flight_id.head(100))
    if fid is None:
        st.stop()
    leg = legs[legs.flight_id == fid].iloc[0]
    track = segment_track(fid, leg.first_utc, leg.last_utc)
    st.plotly_chart(
        px.scatter(
            track,
            x="lon",
            y="lat",
            color=track.pcr_0.map({1: "Favorable", 0: "Other"}).fillna("Missing weather"),
            hover_data=["ts"],
            labels={"color": "Conditions", "lon": "longitude", "lat": "latitude"},
        )
    )

elif section == "Altitude experiments":
    path = R / "altitude_scenarios.csv"
    need(path, hint="No model runs yet: run jobs/run_models.py.")
    a = read(path)
    fid = st.selectbox("Modeled cruise segment", a.flight_id.unique())
    v = a[a.flight_id == fid].copy()
    v["avoided_EF_TJ"] = v.avoided_ef_J / 1e12
    st.plotly_chart(
        px.scatter(
            v,
            x="extra_fuel_kg",
            y="avoided_EF_TJ",
            text="shift_ft",
            hover_data=["modeled_type", "extra_co2_kg"],
        )
    )
    st.caption(
        "Positive avoided energy forcing means less modeled warming. "
        "Fuel compares cruise sections and excludes level transitions."
    )
    st.dataframe(v, hide_index=True)

elif section == "Spark scaling":
    path = R / "spark_benchmarks.csv"
    need(path, hint="No benchmark yet: run python jobs/benchmark.py.")
    a = read(path)
    v = (
        a[(a.partitions == 4) & a.weather_reuse & (a.layout == "round_robin")]
        .groupby(["master", "positions"], as_index=False)
        .seconds.median()
    )
    st.plotly_chart(
        px.line(
            v,
            x="positions",
            y="seconds",
            color="master",
            markers=True,
            labels={"seconds": "Median matching time (s)"},
        )
    )
    st.dataframe(a, hide_index=True)

else:
    src = st.radio("Stream", ["Historical replay", "Active watch"], horizontal=True, key="stream")
    if src == "Historical replay":
        stream_view(R / "stream_progress.json", PATHS.stream / "replay" / "checkpoint")
    else:
        live = PATHS.stream / "live"
        st.caption("Checks for new batches every 5 seconds while this page is open.")
        st.fragment(stream_view, run_every="5s")(live / "progress.json", live / "checkpoint")
