"""Every dashboard page renders, without errors, from small stand-in pipeline outputs."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest
import yaml

pytest.importorskip("streamlit")
pytest.importorskip("plotly")
from streamlit.testing.v1 import AppTest

from skytrace.config import load_config

APP = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"
FID = "a41131_1705624271"


def _outputs(processed: Path, stream: Path) -> None:
    ts = pd.date_range("2024-01-15 10:00", periods=3, freq="30s", tz="UTC")
    report = {
        "days": ["2024-01-15"],
        "parameters": {"min_altitude_m": 7000, "thin_seconds": 30},
        "row_counts": {"input": 100, "airborne": 60, "after_thinning": 20, "in_region": 3},
        "sampling_interval_before_thinning": {
            "p10_s": 8.0,
            "median_s": 19.5,
            "p90_s": 20.0,
            "intervals": 50,
        },
        "subregions": [
            {
                "date": "2024-01-15",
                "subregion": "east",
                "aircraft": 1,
                "positions": 3,
                "area_km2": 9e5,
                "positions_per_1000_km2": 0.003,
            },
        ],
        "per_day": [{"date": "2024-01-15", "positions": 3, "aircraft": 1, "flight_segments": 1}],
        "totals": {"positions": 3, "aircraft": 1, "flight_segments": 1},
        "elapsed_seconds": 1.0,
    }
    routes = {
        "matched": 1,
        "not_in_bts": 0,
        "ambiguous": 0,
        "match_rate": 1.0,
        "airlines": {"DL": 1},
    }
    (processed / "flights_report.json").write_text(json.dumps(report))
    (processed / "routes_report.json").write_text(json.dumps(routes))
    pd.DataFrame(
        {"origin": ["ORD"], "destination": ["LGA"], "segments": [1], "aircraft": [1]}
    ).to_csv(processed / "airport_pairs.csv", index=False)
    pd.DataFrame({"icao24": ["a41131"], "registration": ["N1"], "typecode": ["B738"]}).to_csv(
        processed / "aircraft_types.csv", index=False
    )
    pd.DataFrame(
        {
            "day": ["2024-01-15"],
            "hour_utc": [10],
            "altitude_band_ft": [36000],
            "positions": [3],
            "valid": [3],
            "favorable": [1],
        }
    ).to_parquet(processed / "conditions")
    pd.DataFrame(
        {
            "origin": ["ORD"],
            "destination": ["LGA"],
            "segments": [1],
            "pcr_seconds": [60.0],
            "valid_seconds": [60.0],
        }
    ).to_csv(processed / "route_exposure.csv", index=False)
    pd.DataFrame(
        {
            "flight_id": [FID] * 2,
            "shift_ft": [0, 2000],
            "origin": ["ORD"] * 2,
            "destination": ["LGA"] * 2,
            "modeled_type": ["B738"] * 2,
            "energy_forcing_J": [1e12, 0.0],
            "fuel_kg": [900.0, 910.0],
            "extra_fuel_kg": [0.0, 10.0],
            "avoided_ef_J": [0.0, 1e12],
            "extra_co2_kg": [0.0, 31.6],
        }
    ).to_csv(processed / "altitude_scenarios.csv", index=False)
    pd.DataFrame(
        {
            "entry_cell": ["41,-88"],
            "exit_cell": ["40,-81"],
            "segments": [1],
            "pcr_seconds": [60.0],
            "valid_seconds": [60.0],
        }
    ).to_parquet(processed / "corridors")
    pd.DataFrame(
        {
            "flight_id": [FID],
            "positions": [3],
            "first_utc": [ts[0]],
            "last_utc": [ts[-1]],
            "entry_cell": ["41,-88"],
            "exit_cell": ["40,-81"],
            "pcr_seconds": [60.0],
            "valid_seconds": [60.0],
        }
    ).to_parquet(processed / "flight_screening")
    day = processed / "waypoints" / "date=2024-01-15"
    day.mkdir(parents=True)
    pd.DataFrame(
        {
            "flight_id": [FID] * 3,
            "ts": ts,
            "lon": [-88.0, -87.9, -87.8],
            "lat": [41.0, 41.0, 41.1],
            "pcr_0": [1, 0, None],
        }
    ).to_parquet(day / "part-0.parquet")
    pd.DataFrame(
        {
            "partitions": [4, 4],
            "weather_reuse": [True, True],
            "layout": ["round_robin"] * 2,
            "master": ["local[1]"] * 2,
            "positions": [100, 200],
            "seconds": [1.0, 2.0],
        }
    ).to_csv(processed / "spark_benchmarks.csv", index=False)
    progress = [
        {
            "batchId": 0,
            "numInputRows": 3,
            "processedRowsPerSecond": 3.0,
            "durationMs": {"triggerExecution": 1500, "addBatch": 1000},
            "timestamp": "2026-11-26T19:59:16.460Z",
        }
    ]
    (processed / "stream_progress.json").write_text(json.dumps(progress))
    log = stream / "replay" / "checkpoint" / "sources" / "0"
    log.mkdir(parents=True)
    entry = {"path": "file:///inbox/positions-2024-01-15.parquet", "batchId": 0}
    (log / "0").write_text("v1\n" + json.dumps(entry))


@pytest.fixture
def app(tmp_path, monkeypatch):
    processed, interim = tmp_path / "processed", tmp_path / "interim"
    processed.mkdir()
    _outputs(processed, interim / "stream")
    cfg = load_config()
    cfg["paths"] = {
        "raw": str(tmp_path / "raw"),
        "interim": str(interim),
        "processed": str(processed),
    }
    config = tmp_path / "project.yaml"
    config.write_text(yaml.safe_dump(cfg))
    monkeypatch.setenv("SKYTRACE_CONFIG", str(config))
    return AppTest.from_file(str(APP), default_timeout=60).run()


def test_every_page_renders(app):
    assert not app.exception
    for page in app.radio(key="section").options:
        app.radio(key="section").set_value(page).run()
        assert not app.exception, (page, [e.message for e in app.exception])


def test_flight_data_page_shows_the_report(app):
    app.radio(key="section").set_value("Flight data").run()
    metrics = {m.label: m.value for m in app.metric}
    assert metrics["Flight segments"] == "1"
    assert metrics["Matched to an airline flight"] == "100%"
    assert app.dataframe[0].value.step.iloc[-1] == "Inside the study region"


def test_stream_batches_are_labelled_with_their_input_day(app):
    app.radio(key="section").set_value("Stream progress").run()
    batches = app.dataframe[0].value
    assert batches.input.tolist() == ["2024-01-15"]
    assert batches.bookkeeping_s.tolist() == [0.5]
    app.radio(key="stream").set_value("Active watch").run()
    assert not app.exception
    assert "No batches" in app.info[0].value
