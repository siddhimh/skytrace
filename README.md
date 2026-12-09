# SkyTrace

**Large-scale contrail detection and climate impact analysis with Apache Spark.**

SkyTrace finds flights likely to leave persistent contrails, estimates how much warming those contrails cause, and tests whether flying 2,000–4,000 ft higher or lower would avoid that warming without burning much extra fuel. Historical flight and weather data are the test bed; the long-term use is climate-aware flight planning with forecast weather.

Big Data course project by Amala Rashmi Kumar, Karine Chen, Siddhi Mhatre and Simranjeet Singh. The original project scope is in [docs/SkyTrace_Meeting_Minutes_and_Project_Scope.pdf](docs/SkyTrace_Meeting_Minutes_and_Project_Scope.pdf).

## Contents

- [At a glance](#at-a-glance)
- [Team](#team)
- [Study design](#study-design)
- [How the pipeline works](#how-the-pipeline-works)
- [Getting started](#getting-started)
- [Running the study](#running-the-study)
- [Dashboard and report](#dashboard-and-report)
- [Streaming demo](#streaming-demo)
- [Testing and reliability](#testing-and-reliability)
- [Repository layout](#repository-layout)
- [Results](#results)
- [Known limitations](#known-limitations)
- [Conventions](#conventions)
- [Data sources and credits](#data-sources-and-credits)

## At a glance

- **Data:** 253M raw ADS-B positions for January 15–21, 2024, reduced by Spark to 4.2M cruise positions over 36–46°N, 90–80°W and matched to ERA5 weather.
- **Which flights form contrails?** 11,099 of 62,196 flight segments (18%) spent at least a minute in contrail-prone air.
- **How much warming?** Of 1,130 flights modelled with CoCiP, the 10% with the most warming cause 79.5% of it. Net warming is 1,264 TJ.
- **Can it be avoided?** Flying 4,000 ft higher avoids 90% of those top flights' warming, with a median fuel change of −27 kg.
- **Scaling:** building flights from all 253M raw rows runs 3.0× faster on 8 cores than on 1.

Details are in [Results](#results).

## Team

| Workstream | Owner | GitHub | Code in `src/skytrace/` |
|---|---|---|---|
| 1. Flight data | Siddhi Mhatre | siddhimh | `flights/`: download, cleaning, flight segments, grid keys, aircraft types, airline and airports from BTS |
| 2. Weather data | Amala Rashmi Kumar | | `weather/`: ERA5 download, daily weather slabs, GFS forecasts for live mode |
| 3. Modeling and mitigation | Karine Chen | | `modeling/`: contrail screening per position, CoCiP warming and Poll–Schumann fuel on Spark, altitude scenarios |
| 4. Validation, scaling, dashboard | Simranjeet Singh | simranmultani197 | `validation/`, `streaming/`, `dashboard/`: summaries, region pilot, report, checks, benchmarks, streaming, dashboard |

## Study design

- **Flight data comes from ADSB.lol.** It has every day from February 2023 to August 2026. OpenSky's public weekly state-vector files, named in the original scope, only covered Mondays of 2017–2022 and were removed in November 2026.
- **Region and dates:** January 15–21, 2024, seven consecutive days, in the eastern half of the original box (36–46°N, 90–80°W), at or above 7,000 m. A one-day pilot ranked this box first on traffic, contrail-prone weather, satellite overlap and storage.
- **Weather is interpolated to each position, not joined on a grid key.** Spark workers interpolate temperature and humidity from small daily weather files in time, pressure, latitude and longitude. No weather table is built and nothing large is shuffled. `flights` also carries `grid_key`, so a grid join remains possible.
- **The screening runs both as a batch job and as a Spark Structured Streaming job.** The study uses the batch job. The streaming job runs the same screening on data arriving live.

Column definitions are in [docs/schemas.md](docs/schemas.md) and [docs/data_dictionary.md](docs/data_dictionary.md). The reasoning behind each choice is in the decision log, [docs/decisions.md](docs/decisions.md).

## How the pipeline works

```mermaid
flowchart LR
    A[ADSB.lol daily files] --> B[flights]
    R[OpenSky aircraft database<br/>BTS on-time records] --> C[aircraft_types<br/>flight_routes]
    B --> C
    E[ERA5 via ARCO-ERA5] --> S[daily weather slabs]
    B --> W[waypoints<br/>weather + contrail flags]
    S --> W
    W --> M[summaries<br/>daily, hourly, per flight, per corridor, per route]
    C --> M
    W --> X[CoCiP on Spark<br/>every candidate flight + altitude reruns]
    E --> X
    M --> D[dashboard and report]
    X --> D
```

1. **Flights** ([jobs/build_flights.py](jobs/build_flights.py)). Keeps airborne positions at or above 7,000 m inside the candidate boxes, thins them to one per aircraft per 30 s, clips them to the study region and splits each aircraft's positions into flight segments. A new segment starts after a gap over 30 minutes, an implied speed over 350 m/s or a climb over 1,000 m in 30 s. `flight_id` is `<icao24>_<epoch seconds of the first position>`. All days run at once, so a flight crossing midnight UTC keeps one ID.
2. **Aircraft and routes** ([jobs/build_routes.py](jobs/build_routes.py)). The OpenSky aircraft database gives each aircraft its type and tail number. A segment gets airline, flight number, origin and destination from the one BTS on-time record of that tail number whose wheels-off to wheels-on time covers the whole segment.
3. **Region pilot** ([jobs/region_pilot.py](jobs/region_pilot.py)). On the first study day, it compares the candidate boxes by traffic, share of contrail-prone weather cells, satellite overlap and storage, and scores them.
4. **Weather.** [skytrace.weather.era5](src/skytrace/weather/era5.py) fetches ERA5 for the study window. [skytrace.weather.slabs](src/skytrace/weather/slabs.py) packs each day's temperature and humidity into a small file that every Spark worker can load.
5. **Screening** ([jobs/match_weather.py](jobs/match_weather.py)). For every position it interpolates the weather, then applies two tests:
   - **Formation.** The Schmidt–Appleman criterion: is the air cold and humid enough for exhaust to condense?
   - **Persistence.** Is the air at or above ice saturation?

   Positions passing both are in a persistent-contrail region (PCR). Each position gets the flag at its recorded altitude and at ±2,000 and ±4,000 ft. The result is the `waypoints` table.
6. **Summaries** ([jobs/build_summaries.py](jobs/build_summaries.py)). Totals per day, per hour and altitude band, per flight segment (seconds spent in PCR air), per entry/exit corridor, and per airport pair.
7. **Climate model** ([jobs/run_cocip.py](jobs/run_cocip.py), on Spark).
   - **Candidates** are flight segments with at least 1 minute in PCR air that fit inside the ERA5 window.
   - **Section.** For each candidate, it picks the steady cruise section with the most PCR exposure: at least 10 minutes with no receiver gap over 2 minutes, at least 1 minute in PCR air, inside FL280–FL410, and level within 1,200 ft.
   - **Models.** Each section gets Poll–Schumann (fuel) and CoCiP (contrail energy forcing over the contrail's 12-hour life).
   - **Altitude reruns.** The top 10% of flights by warming are rerun 2,000 and 4,000 ft higher and lower, as long as the new altitude stays inside FL280–FL410.
   - **On Spark,** flights are grouped by day and hash bucket and modelled with `applyInPandas`. Each worker loads a day's weather once.

   [jobs/run_models.py](jobs/run_models.py) is a single-machine version on a 28-section sample (`modeling.segments` in the config). `run_pipeline.py` runs this sample version; `run_cocip.py` runs the full model.
8. **Benchmarks, report and checks.**
   - [jobs/benchmark.py](jobs/benchmark.py) times the screening on 1 core, 2 cores and a 2-executor local cluster, for 1, 3 and 7 days.
   - The report goes to `SkyTrace.html`.
   - Consistency checks and a SHA-256 manifest of the inputs finish the run.

Settings (region, days, levels, flight rules, contrail and model parameters) are in [configs/project.yaml](configs/project.yaml).

| Dataset | What it provides | Used in |
|---|---|---|
| [ADSB.lol](https://github.com/adsblol/globe_history_2024) daily positions | Aircraft address, time, position, barometric altitude, speed; about 400 MB per day worldwide | flights |
| [OpenSky aircraft database](https://opensky-network.org/data/aircraft) | Aircraft type and tail number per address | aircraft types, routes |
| [BTS on-time performance](https://transtats.bts.gov/) | U.S. Bureau of Transportation Statistics (BTS) US domestic airline flights with tail numbers and times | routes |
| [ERA5](https://cds.climate.copernicus.eu/datasets/reanalysis-era5-pressure-levels) via [ARCO-ERA5](https://github.com/google-research/arco-era5) | Temperature, humidity, wind, cloud ice on pressure levels; top-of-atmosphere radiation | screening, CoCiP |
| [NOAA GFS](https://registry.opendata.aws/noaa-gfs-bdp-pds/) | Forecast temperature and humidity | live streaming only |
| [OpenContrails](https://arxiv.org/abs/2304.02122) | Labelled contrails in GOES-16 images, April 2019 to April 2020 | region pilot (no overlap with our dates) |

## Getting started

You need Python 3.12 (what we test with), Java 17 or 21, and about 8 GB of RAM. It runs as is on Linux and macOS.

**On Windows, use WSL.** Spark cannot write Parquet on plain Windows without extra Hadoop binaries. In an Ubuntu (WSL) terminal:

```bash
sudo apt install -y openjdk-21-jre-headless python3-venv
cd /mnt/c/path/to/skytrace          # your clone; the repo can stay on the Windows drive
python3 -m venv ~/skytrace-venv     # keep the environment inside WSL; it is much faster there
source ~/skytrace-venv/bin/activate
```

**On macOS, check two things:**
- **Java version.** Spark 4 needs Java 17 or newer. If several versions are installed, pick one with `export JAVA_HOME=$(/usr/libexec/java_home -v 21)`.
- **iCloud folders.** If the repo is in an iCloud-synced folder (Desktop or Documents), iCloud can hide the `.pth` file that `pip install -e` writes, and `import skytrace` then fails. Run commands with `PYTHONPATH=$PWD/src`, or keep the repo outside iCloud. Use the absolute path: `local-cluster` workers do not start in the repo folder.

Then, on any system:

```bash
git clone https://github.com/siddhimh/skytrace.git   # skip if already cloned
cd skytrace
pip install -e ".[science,dashboard,dev]"   # add ,live for the live OpenSky + GFS demo
pytest
```

The install options in `pyproject.toml` are:
- `science`: pycontrails, xarray, scipy, matplotlib;
- `dashboard`: Streamlit, Plotly;
- `live`: eccodes, for GFS;
- `dev`: pytest, ruff;
- `all`: everything.

If `pip install` fails with "No space left on device", point `TMP` and `TEMP` at a drive with a few GB free and retry.

## Running the study

```bash
python jobs/run_pipeline.py --download --master "local[4]"     # first run: also downloads inputs
python jobs/run_pipeline.py --master "local[4]"                # later runs
python jobs/run_pipeline.py --master "local[4]" --benchmark    # include the Spark benchmark (~7 min under WSL, ~1.5 min on an M4)
python jobs/run_pipeline.py --from match_weather               # resume from a step
python jobs/run_cocip.py --master "local[4]"                   # then: CoCiP for every candidate flight
```

`run_pipeline.py` runs the 28-section sample model, so run `run_cocip.py` afterwards for every candidate flight. With `local[8]` it takes about 2 minutes under WSL and 34 s on an Apple M4. Without it, the dashboard shows the 28-section sample from `run_models.py`.

`--download` fetches the seven ADSB.lol days (about 2.8 GB) and, for routes, the BTS month and OpenSky aircraft database (about 120 MB).

**ERA5 is not downloaded by default.** The script expects the cropped files in `data/raw/era5/`: 29 `met-*.nc` and 167 `rad-*.nc`, about 175 MB in total. To get them, either:
- **copy them** from a machine that already has them, or
- **download them** with `--download-weather` (or `python -m skytrace.weather.era5`). The store only serves whole global chunks, so this transfers about 15 GB to keep those 175 MB.

With `local[8]`, the run takes about 10 minutes on a laptop under WSL and about 2 minutes on an Apple M4, plus the benchmark if requested. Every step is also a command of its own:

| Step | Command | Writes (to `data/processed/` unless noted) |
|---|---|---|
| Flights | `python jobs/build_flights.py --master "local[4]" --input data/raw/adsblol --output data/processed` | `flights/`, `flights_report.json` |
| Aircraft types | `python -m skytrace.flights.aircraft --flights data/processed/flights --registry data/raw/opensky/aircraftDatabase-2024-01.csv --out data/processed/aircraft_types.csv` | `aircraft_types.csv` |
| Routes | `python jobs/build_routes.py --master "local[4]" --flights data/processed/flights --output data/processed` | `flight_routes/`, `airport_pairs.csv`, `routes_report.json` |
| Region pilot | `python jobs/region_pilot.py --master "local[4]"` | `pilot.csv`, `selection.json` |
| Weather slabs | `python -m skytrace.weather.slabs` | `data/interim/weather_slabs/` |
| Screening | `python jobs/match_weather.py --master "local[4]"` | `waypoints/` |
| Summaries | `python jobs/build_summaries.py --master "local[4]"` | `daily_metrics/`, `daily.csv`, `conditions/`, `flight_screening/`, `corridors/`, `route_exposure.csv` |
| Streaming replay | `python jobs/stream_match.py prepare`, then `replay`; `python jobs/check_stream_restart.py` | `stream_progress.json`, `restart_test.json` |
| Climate model, every candidate (Spark) | `python jobs/run_cocip.py --master "local[4]"` | `cocip_waypoint/`, `cocip_flight/`, `cocip_flight.csv`, `cocip_run.json` |
| Climate model, 28-section sample | `python jobs/run_models.py` | `altitude_scenarios.csv`, `modeled_baseline_ranking.csv` |
| Benchmark | `python jobs/benchmark.py` | `spark_benchmarks.csv` |
| Report, checks, manifest | `python -m skytrace.validation.report` / `.checks` / `.manifest` | `SkyTrace.html`, `input_manifest.csv` |

**On a cluster**, the Spark jobs take Hadoop paths through `--master yarn` and their path options. The usage notes at the top of [jobs/build_flights.py](jobs/build_flights.py), [jobs/match_weather.py](jobs/match_weather.py), [jobs/benchmark.py](jobs/benchmark.py) and [jobs/run_cocip.py](jobs/run_cocip.py) show how to ship the weather files to the workers.

## Dashboard and report

Run it from the repository root, so the theme in `.streamlit/config.toml` is picked up:

```bash
streamlit run dashboard/app.py
```

Open http://localhost:8501. Under WSL, if that address doesn't load in the Windows browser, use http://127.0.0.1:8501.

The dashboard reads `data/processed/`.

- **Page layout.** Each page opens with one sentence stating its main finding, computed from the data. Below it are headline numbers, then charts.
- **Data tables.** "Show the data" under a chart opens the numbers behind it.
- **Maps** open on the study region and stop panning and zooming out just beyond it.
- **Day filter.** Overview, Atmospheric conditions and Routes and airlines can show the whole week or one day.

| Section | Page | What it shows |
|---|---|---|
| Study results | Overview | Headline numbers; where contrails warm or cool; how concentrated the warming is; contrail-prone air hour by hour; warming before and after each altitude change; the 15 flights with the most warming |
| | Atmospheric conditions | Contrail-prone air per 0.5° cell, per altitude band, and per hour and altitude; positions by humidity over ice |
| | Routes and airlines | Hours in contrail-prone air per airline; exposure against net warming per airline; corridors across the region; most exposed routes. Filters for airline and departure airport |
| | Flight explorer | One flight's track and altitude, coloured by the air it flew through; its warming minute by minute; its altitude reruns |
| | Altitude scenarios | Warming avoided against fuel for each change; the best change per flight; every rerun flight |
| Pipeline and engineering | Data pipeline | Raw positions to modelled flights; the cleaning funnel and rules; BTS match rate; traffic per day; region pilot scores |
| | Spark performance | Screening time against data size and cores; throughput; where the CoCiP run's time went; streaming micro-batches (replay or live) |

The modelled pages read `cocip_flight.csv` and `cocip_waypoint/` from `run_cocip.py`. Without them, they use `altitude_scenarios.csv` from `run_models.py`.

The code is in three places:
- [dashboard/app.py](dashboard/app.py): the page list and navigation;
- [dashboard/ui.py](dashboard/ui.py): theme, colours, data loading and shared components;
- [dashboard/views/](dashboard/views/): one file per page.

**Under WSL, restart the dashboard after editing it.** With the repo on the Windows drive, Streamlit does not notice changed files.

`data/processed/SkyTrace.html` is a static summary report: the region pilot, maps, daily shares, altitude scenarios and benchmarks.

## Streaming demo

The same screening runs as Spark Structured Streaming over an inbox folder. Producers drop immutable Parquet files into it with these columns: `icao`, `timestamp` (UTC), `latitude`, `longitude`, `altitude_ft`, `source`. Restarting with the same output and checkpoint picks up exactly where it stopped.

Replay one archived day, an hour of positions every two seconds, using two terminals:

```bash
python jobs/stream_match.py watch --master "local[2]" --input data/interim/stream/demo/inbox \
    --output data/interim/stream/demo/matched --checkpoint data/interim/stream/demo/checkpoint
python -m skytrace.streaming.feeds replay --inbox data/interim/stream/demo/inbox --days 1
```

**Live data.** `python -m skytrace.streaming.feeds live --inbox ... --forecast-dir ...` polls the OpenSky REST API and builds GFS forecast weather files for each new day. It needs OpenSky API access (set `OPENSKY_ACCESS_TOKEN` if your account uses OAuth) and the `live` install option.

To rebuild flight segments and summaries from a stream's output, run `python jobs/finalize_stream.py`.

## Testing and reliability

SkyTrace is tested on the data we have: ADSB.lol flights and ERA5 weather for one region (36–46°N, 90–80°W) and one week (January 15–21, 2024). No live feed is needed for any of the results below. "Testing" here covers three different things, and it helps to keep them apart:

| Kind | Question it answers | Status |
|---|---|---|
| 1. Software tests | Does each piece of code do what it should? | **Done.** 47 automated tests pass. |
| 2. Reliability tests | Does the pipeline give the same, complete answer when it is rerun, restarted or fed data in pieces? | **Done** on the archived week. |
| 3. Scientific validation | Do the predicted contrails match contrails seen by satellite? | **Not possible with our dates.** A stated limitation, not a missing test. |

### Software tests (pytest)

Run from the repository root:

```bash
pip install -e ".[science,dev]"
pytest -q
```

Result: **47 passed, 1 skipped** in about 30 seconds. The skipped module is the prototype comparison (section 2), which needs data files that are not in git.

| Test file | Tests | What it checks |
|---|---|---|
| `test_grid.py` | 7 | Grid key: lat/lon snap to the nearest 0.25°, pressure levels, UTC hour, key format |
| `test_flights_transform.py` | 12 | Cleaning funnel, 30-second thinning, flight segmentation (gap, speed, climb), flights crossing midnight, end-to-end flight build on Spark |
| `test_flights_routes.py` | 6 | BTS airline matching, including the missing daylight-saving hour and one-to-one tail numbers |
| `test_weather.py` | 3 | ERA5 request covers the whole week; daily weather slabs interpolate correctly |
| `test_screening.py` | 3 | Contrail tests: persistence needs air that is both cold and ice-supersaturated; altitude shifts and missing weather are flagged correctly |
| `test_modeling_selection.py` | 4 | Which flight sections CoCiP can model, and the time window that leaves room for a contrail's lifetime |
| `test_cocip_spark.py` | 2 | CoCiP on Spark gives the same totals as pycontrails' own summary; a flight that fails keeps its error instead of crashing the job |
| `test_summaries.py` | 3 | Daily and route summaries |
| `test_pilot.py` | 3 | Region pilot counts and ranking |
| `test_streaming.py` | 3 | Streaming input filtering, atomic file publishing (no partial or overwritten files), duplicate removal |

Spark tests skip themselves when Java is missing. Weather, screening and pilot tests skip without the `science` install option.

### Reliability tests

These run on the real archived week, not on toy data.

**Restart test: nothing lost, nothing repeated.** `python jobs/check_stream_restart.py --master "local[2]"` delivers 2,000 real positions to the streaming job, stops it, restarts it with the same checkpoint, and delivers 2,000 more. Result in `restart_test.json`: 4,000 rows out, 4,000 unique. This shows Spark's checkpoint gives exactly-once file processing after a crash.

**Full replay.** The whole week (4,217,730 cruise positions) was fed through the streaming job as 7 micro-batches, one per day. It produced the same screening results as the batch job. Progress for each batch is in `stream_progress.json`.

**Parity with the original prototype.** `SKYTRACE_PROTOTYPE_DIR=prototype pytest tests/test_prototype_parity.py` (10 tests, about 4 minutes) checks that the Spark pipeline matches the original single-machine prototype for every flight ID, contrail flag, summary, route, the region pilot and the CoCiP flight selection. It needs `prototype/data/` and `prototype/results/waypoints/` from the original `skytrace-codex` zip.

**CoCiP on Spark matches CoCiP on one machine.** Fuel matches exactly and warming to within 0.003%, for 1,130 flights and 416 altitude reruns, with 0 errors.

**Consistency checks on the outputs.** `python -m skytrace.validation.checks` stops on the first failure. It checks that:
- every position is inside the study region and at or above 7,000 m;
- the daily counts add up to the total, and the region pilot's parts add up to the combined box;
- the benchmark runs processed the same number of positions as the pipeline;
- the altitude-scenario fuel and warming differences are calculated from the right baseline;
- every flight has exactly one route row.

**Reproducible inputs.** `python -m skytrace.validation.manifest` writes the size and SHA-256 hash of every raw input file (205 files) to `input_manifest.csv`. A rerun can prove it used exactly the same data.

### Scientific validation: what we can and cannot claim

The satellite contrail labels (OpenContrails) cover April 2019 to April 2020. Our flight data (ADSB.lol) starts in February 2023, so the two never overlap. That means the contrail flags and warming numbers are **model estimates** from established physics (the Schmidt–Appleman criterion and the CoCiP model), not checked against observed contrails.

The live mode (OpenSky API plus NOAA GFS forecasts) is coded but untested, because it needs an OpenSky API token. It is a possible extension, not part of the study.

### Known gaps

- Everything has run on one machine (Apple M4, `local[N]`). No cluster run yet.
- Running the stream replay a second time processes nothing, because the checkpoint already marks every file as done. Delete `data/interim/stream/replay/checkpoint/` and `matched/` before rerunning.
- PySpark warns that it does not yet fully support pandas 3. All tests pass with pandas 3, but pinning `pandas<3` would remove the warning.

## Repository layout

```
configs/project.yaml          shared settings: region, days, levels, flight, contrail and model parameters
docs/                         schemas, data dictionary, decision log, project scope
src/skytrace/
  config.py                   loads project.yaml, resolves data folders
  common/grid.py              grid_key reference implementation
  common/spark.py             Spark session settings used by every job
  flights/                    adsblol.py, transform.py, aircraft.py, routes.py
  weather/                    era5.py, slabs.py, gfs.py
  modeling/                   screening.py, matching.py, cocip.py, cocip_spark.py (CoCiP on Spark)
  validation/                 summaries.py, pilot.py, report.py, checks.py, manifest.py, benchmarks.py
  streaming/                  query.py (Structured Streaming), feeds.py (replay and OpenSky producers)
jobs/                         one entry point per step, plus run_pipeline.py for most of them
dashboard/
  app.py                      Streamlit entry point: page list and navigation
  ui.py                       theme, colours, cached data loading, shared cards and charts
  views/                      one file per page
.streamlit/config.toml        dashboard theme (read when Streamlit starts from the repo root)
tests/                        pytest, including test_prototype_parity.py
prototype/results/            the original prototype's result tables, used by the comparison tests
data/                         local data only, git-ignored: raw/, interim/, processed/
```

## Results

The study run used January 15–21, 2024, in the eastern box, starting from the raw ADSB.lol files:

- **Traffic:** 4,217,730 cruise positions from 11,476 aircraft in 62,196 flight segments.
- **Routes:** 34,396 segments (55.3%) matched to a BTS flight. The rest are flights BTS does not cover (international, cargo, private) or aircraft without a unique tail number.
- **Weather coverage:** 4,120,765 positions (97.7%) had weather. The rest are above the top ERA5 level used (150 hPa, about 44,600 ft) or in the study's last hour, after the final ERA5 time.
- **Contrail-prone air:** 206,504 of those positions (5.0%) were in contrail-prone air, from 16.4% of positions on January 18 down to 0.1% on January 20.
- **Climate model** (`run_cocip.py`, `local[8]`: 34 s on an Apple M4, 111 s under WSL):
  - 11,099 flight segments spent at least a minute in contrail-prone air. 9,729 of them end early enough for 12 hours of ERA5 weather, so they are the CoCiP candidates.
  - 1,130 of those had a steady cruise section to model, with no model errors.
  - 602 of their contrails warm, 483 cool and 45 have no effect. Cooling offsets most of the warming: 15,719 TJ of warming leaves 1,264 TJ net.
  - **The 10% of flights with the most warming cause 79.5% of all the warming.**
- **Altitude changes** for those top 113 flights:

  | Change | Flights | Warming avoided | Fuel per flight (median) |
  |---|---|---|---|
  | +4,000 ft | 113 | 90% | −27 kg |
  | +2,000 ft | 113 | 62% | −22 kg |
  | −2,000 ft | 105 | 44% | +42 kg |
  | −4,000 ft | 85 | 83% | +100 kg |

  - Flights missing from a row would leave FL280–FL410 at that altitude.
  - The best change per flight is −4,000 ft for 44 flights, +4,000 ft for 34, +2,000 ft for 22 and −2,000 ft for 13.
  - For example, flight `a41131_1705624271` (Delta 1019) flying 4,000 ft higher avoids all of its contrail warming and uses about 80 kg less fuel.
- **Spark scaling** on an Apple M4 (4 performance and 6 efficiency cores, 16 GB). Each job was run with `--master local[N]`; times are the mean of two runs.

  | Stage | 1 core | 2 cores | 4 cores | 8 cores | 8 cores vs 1 |
  |---|---|---|---|---|---|
  | Flight build, all 253M raw rows (`build_flights.py`) | 145 s | 87 s | 60 s | 49 s | 3.0× |
  | CoCiP, 1,130 flights + 416 reruns (`run_cocip.py`) | 51 s | 36 s | 32 s | 32 s | 1.6× |

  - Gains slow past 4 cores, where the slower efficiency cores come in.
  - CoCiP levels off from 4 cores because its altitude-rerun step takes about 11 s at every core count (see [Known limitations](#known-limitations)).
  - Screening the 4.2M filtered positions (`benchmark.py`) is quick for the whole week: 8.7 s on 1 core and 6.3 s on 2 (1.4×) on the M4, against 62 s and 28 s (2.2×) under WSL.
- **Streaming:** the replay processed all 4,217,730 positions in 7 micro-batches, one per day.

## Known limitations

- **No validation against observed contrails.** The satellite labels (OpenContrails) end in April 2020 and our flight data starts in February 2023. The flags and warming figures are model estimates only.
- **Only steady cruise sections are modelled.** Of the 9,729 candidate flights, 1,130 have a section CoCiP can run on (see step 7 of [How the pipeline works](#how-the-pipeline-works)). Climbs, descents and flights with patchy reception are left out, and each flight is modelled on one section only.
- **`run_pipeline.py` does not run `run_cocip.py`.** Run it after the pipeline.
- **Rerunning the stream replay processes nothing.** `stream_match.py replay` reuses `data/interim/stream/replay/checkpoint`. That checkpoint already marks every inbox file as done, so a second run writes empty batches to `stream_progress.json`. To rerun, first delete `data/interim/stream/replay/checkpoint/` and `data/interim/stream/replay/matched/`.
- **Some contrails leave the weather area.** A few contrails drift outside the padded ERA5 domain during their 12-hour life. Their warming is then cut short.
- **No humidity correction.** ERA5 humidity is used as is, which can bias the persistence test. pycontrails offers humidity scaling for exactly this.
- **CoCiP's altitude reruns don't use extra cores.** The rerun step takes about 11 s whether Spark has 1 or 8 cores, so CoCiP as a whole is only 1.6× faster on 8 cores.
- **Single machine only.** Everything has run on one machine for one week. Cluster runs and larger date ranges are untested.

## Conventions

- **Time:** every timestamp is UTC. Spark jobs set `spark.sql.session.timeZone=UTC`; the grid-key code refuses to run otherwise.
- **Grid key:** `<YYYYMMDDHH>_<level_hPa>_<lat_idx>_<lon_idx>`, defined in [src/skytrace/common/grid.py](src/skytrace/common/grid.py). It uses the nearest 0.25° grid point, the hour floored, and barometric altitude converted to the nearest configured pressure level. The Spark version in `flights` is tested against it point by point.
- **Schemas:** column names, types and units are in [docs/schemas.md](docs/schemas.md) for `flights` and `flight_routes`. The other tables are described in their module docstrings.
- **Contrail flags:** `pcr_0` is the flag at the recorded altitude; `pcr_m4000`, `pcr_m2000`, `pcr_p2000` and `pcr_p4000` are the shifted altitudes. Each is 1, 0, or null (no weather, or shifted outside FL280–FL410).
- **Configuration:** region, study days, levels, and flight, contrail and model parameters live in [configs/project.yaml](configs/project.yaml). Change them there, not in the code.

## Data sources and credits

- **Pipeline design:** based on Amala Rashmi Kumar's end-to-end prototype (`skytrace-codex`).
- **Flight positions:** ADSB.lol, ODbL 1.0, via the [juliangehring/adsb-core](https://huggingface.co/datasets/juliangehring/adsb-core) Parquet mirror. Derived flight tables are shared under the same licence.
- **Aircraft types and tail numbers:** [OpenSky Network](https://opensky-network.org) aircraft database, January 2024 snapshot.
- **US routes:** Bureau of Transportation Statistics, Reporting Carrier On-Time Performance. Airport time zones come from the `airportsdata` package.
- **Weather:** Copernicus Climate Change Service, ERA5 reanalysis (Hersbach et al., 2020), read from Google's ARCO-ERA5 store. Neither the European Commission nor ECMWF is responsible for any use of this information.
- **Live weather:** NOAA Global Forecast System, from the NOAA open data bucket on AWS.
- **Contrail observations:** OpenContrails, Ng et al., 2023.
- **Contrail and aircraft performance models:** [pycontrails](https://py.contrails.org) (CoCiP, Schumann 2012; Poll–Schumann).
