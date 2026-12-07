# SkyTrace

**Large-scale contrail detection and climate impact analysis with Apache Spark.**

SkyTrace finds flights likely to leave persistent contrails, estimates how much warming those contrails cause, and tests whether flying 2,000–4,000 ft higher or lower would avoid that warming without burning much extra fuel. Historical flight and weather data are the test bed; the long-term use is climate-aware flight planning with forecast weather.

Big Data course project by Amala Rashmi Kumar, Karine Chen, Siddhi Mhatre and Simranjeet Singh. Scope comes from the [November 2026 meeting minutes](docs/SkyTrace_Meeting_Minutes_and_Project_Scope.pdf).

## Contents

- [Where things stand](#where-things-stand)
- [How the pipeline works](#how-the-pipeline-works)
- [Getting started](#getting-started)
- [Running the study](#running-the-study)
- [Dashboard and report](#dashboard-and-report)
- [Streaming demo](#streaming-demo)
- [Tests](#tests)
- [Repository layout](#repository-layout)
- [Results so far](#results-so-far)
- [Known limitations](#known-limitations)
- [Shared contracts](#shared-contracts)
- [Decisions waiting for sign-off](#decisions-waiting-for-sign-off)
- [How we work](#how-we-work)
- [Data sources and credits](#data-sources-and-credits)

## Where things stand

*Last updated November 26, 2026.*

The whole pipeline is in `src/skytrace/` and runs end to end with one command, from raw downloads to the dashboard. It started as Amala's end-to-end prototype (`skytrace-codex`). Every part has since been moved into this package, split by workstream, with tests, and checked against her results (see [Results so far](#results-so-far)). The prototype scripts have been removed. `prototype/` keeps only her result tables, which the comparison tests read.

| Workstream | Owner | GitHub | In `src/skytrace/` | Next |
|---|---|---|---|---|
| 1. Flight data | Siddhi Mhatre | siddhimh | `flights/`: download, cleaning, flight segments, grid keys, aircraft types, airline and airports from BTS | Run on the cluster over more weeks |
| 2. Weather data | _to be named_ | | `weather/`: ERA5 download, daily weather slabs, GFS forecasts for live mode | Humidity correction for ERA5; sign off the weather-matching method |
| 3. Modeling and mitigation | _to be named_ | | `modeling/`: contrail screening per position, CoCiP warming and Poll–Schumann fuel, altitude scenarios | Model more than 28 flights; choose the climate metric |
| 4. Validation, scaling, dashboard | _to be named_ | | `validation/`, `streaming/`, `dashboard/`: summaries, region pilot, report, checks, benchmarks, streaming, dashboard | Find a way to validate against observed contrails; cluster benchmarks |

Task lists per workstream are in [docs/workplan.md](docs/workplan.md). That file, [docs/schemas.md](docs/schemas.md) and [docs/data_dictionary.md](docs/data_dictionary.md) still describe the flight stage in most detail. The newer tables (`waypoints`, `flight_screening` and the other summaries) are described in the module docstrings until they are added there.

What changed since the minutes:

- **Flight data comes from ADSB.lol, not OpenSky.** OpenSky's public weekly state-vector files were removed in November 2026, and they only covered Mondays of 2017–2022. ADSB.lol has every day from February 2023 to August 2026.
- **Proposed study setup:** January 15–21, 2024, seven consecutive days, in the eastern half of the original box (36–46°N, 90–80°W), at or above 7,000 m. A one-day pilot ranked this box first; see [decisions.md](docs/decisions.md) 1 and 2.
- **Weather is interpolated to each position, not joined on grid key.** Spark workers interpolate temperature and humidity from small daily weather files in time, pressure, latitude and longitude. No weather table is built and nothing large is shuffled. `flights` still carries `grid_key` in case the team prefers a join later.
- **The screening runs both as a batch job and as a Spark Structured Streaming job.** The study uses the batch job. The streaming job is a demo of the same screening on data arriving live.
- **OpenContrails cannot validate these dates.** Its labels cover April 2019 to April 2020, which never overlaps ADSB.lol.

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
    W --> X[CoCiP altitude scenarios]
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
7. **Climate model** ([jobs/run_models.py](jobs/run_models.py)). For a sample of steady cruise sections that spent time in PCR air, it runs Poll–Schumann (fuel) and CoCiP (contrail energy forcing over the contrail's 12-hour life). It then reruns the sections with the most warming 2,000 and 4,000 ft higher and lower.
8. **Benchmarks, report and checks.**
   - [jobs/benchmark.py](jobs/benchmark.py) times the screening on 1 core, 2 cores and a 2-executor local cluster, for 1, 3 and 7 days.
   - The report goes to `SkyTrace.html`.
   - Consistency checks and a SHA-256 manifest of the inputs finish the run.

Settings (region, days, levels, flight rules, contrail and model parameters) are in [configs/project.yaml](configs/project.yaml).

| Dataset | What it provides | Used in |
|---|---|---|
| [ADSB.lol](https://github.com/adsblol/globe_history_2024) daily positions | Aircraft address, time, position, barometric altitude, speed; about 400 MB per day worldwide | flights |
| [OpenSky aircraft database](https://opensky-network.org/data/aircraft) | Aircraft type and tail number per address | aircraft types, routes |
| [BTS on-time performance](https://transtats.bts.gov/) | US domestic airline flights with tail numbers and times | routes |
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
python jobs/run_pipeline.py --master "local[4]" --benchmark    # include the Spark benchmark (~7 min)
python jobs/run_pipeline.py --from match_weather               # resume from a step
```

`--download` fetches the seven ADSB.lol days (about 2.8 GB) and, for routes, the BTS month and OpenSky aircraft database (about 120 MB).

**ERA5 is not downloaded by default.** The script expects the cropped files in `data/raw/era5/`: 29 `met-*.nc` and 167 `rad-*.nc`, about 175 MB in total. To get them, either:
- **copy them from a teammate who has them** (ask Siddhi), or
- **download them** with `--download-weather` (or `python -m skytrace.weather.era5`). The store only serves whole global chunks, so this transfers about 15 GB to keep those 175 MB.

The run takes about 10 minutes on a laptop under WSL with `local[8]`, plus the benchmark if requested. Every step is also a command of its own:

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
| Climate model | `python jobs/run_models.py` | `altitude_scenarios.csv`, `modeled_baseline_ranking.csv` |
| Benchmark | `python jobs/benchmark.py` | `spark_benchmarks.csv` |
| Report, checks, manifest | `python -m skytrace.validation.report` / `.checks` / `.manifest` | `SkyTrace.html`, `input_manifest.csv` |

**On a cluster**, the Spark jobs take Hadoop paths through `--master yarn` and their path options. The usage notes at the top of [jobs/build_flights.py](jobs/build_flights.py), [jobs/match_weather.py](jobs/match_weather.py) and [jobs/benchmark.py](jobs/benchmark.py) show how to ship the weather slabs to the workers. Nothing has been run on a cluster yet.

## Dashboard and report

```bash
streamlit run dashboard/app.py
```

Open http://localhost:8501. Under WSL, if that address doesn't load in the Windows browser, use http://127.0.0.1:8501.

The dashboard reads `data/processed/` and has six pages:
- **Atmospheric conditions:** a heatmap of contrail-prone air by hour and altitude, per day.
- **Airport routes:** time spent in contrail-prone air per destination, from a chosen departure airport.
- **Regional corridors:** a chosen flight's path, coloured by conditions.
- **Altitude experiments:** extra fuel against warming avoided for each altitude change.
- **Spark scaling:** run time against data size for each Spark configuration.
- **Stream progress:** the batches of the streaming replay, or of a live run.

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

## Tests

```bash
pytest                                                        # about 45 tests, a few minutes
SKYTRACE_PROTOTYPE_DIR=prototype pytest tests/test_prototype_parity.py   # comparison with Amala's results, ~4 min
```

What gets skipped:
- **Spark tests** skip themselves when Java is missing.
- **Weather, screening and pilot tests** skip without the `science` install option.
- **The comparison tests** need her input and per-position files, which are not in git: `prototype/data/` (270 MB) and `prototype/results/waypoints/` (160 MB). Copy them from the original `skytrace-codex` zip into `prototype/` first.

The comparison tests check:
- the flight IDs of every position;
- the contrail flags at every altitude for every position;
- the daily, hourly, per-flight, corridor and route summaries;
- the region pilot;
- the selection of flights for CoCiP, and one CoCiP run.

## Repository layout

```
configs/project.yaml          shared settings: region, days, levels, flight, contrail and model parameters
docs/                         work plan, decision log, schemas, data dictionary, meeting minutes
src/skytrace/
  config.py                   loads project.yaml, resolves data folders
  common/grid.py              grid_key reference implementation (shared contract)
  common/spark.py             Spark session settings used by every job
  flights/                    Person 1: adsblol.py, transform.py, aircraft.py, routes.py
  weather/                    Person 2: era5.py, slabs.py, gfs.py
  modeling/                   Person 3: screening.py, matching.py, cocip.py
  validation/                 Person 4: summaries.py, pilot.py, report.py, checks.py, manifest.py, benchmarks.py
  streaming/                  Person 4: query.py (Structured Streaming), feeds.py (replay and OpenSky producers)
jobs/                         one entry point per step, plus run_pipeline.py for all of them
dashboard/app.py              Streamlit dashboard
tests/                        pytest, including test_prototype_parity.py
prototype/results/            Amala's result tables and report, used by the comparison tests
data/                         local data only, git-ignored: raw/, interim/, processed/
```

## Results so far

The study run used January 15–21, 2024, in the eastern box, starting from the raw ADSB.lol files:

- **Traffic:** 4,217,730 cruise positions from 11,476 aircraft in 62,196 flight segments.
- **Routes:** 34,444 segments (55%) matched to a BTS flight. The rest are flights BTS does not cover (international, cargo, private) or aircraft without a unique tail number.
- **Weather coverage:** 4,120,765 positions had weather. Of the 96,965 without:
  - 54,556 are above about 44,600 ft, higher than the top ERA5 level used (150 hPa);
  - 42,409 fall in the study's last hour, after the final ERA5 time.
- **Contrail-prone air:** 206,504 of those positions (5.0%) were in contrail-prone air, from 16.4% of positions on January 18 down to 0.1% on January 20.
- **Climate model:** 28 sections were modelled, with altitude shifts for the three with the most warming. For example, flight `a41131_1705624271` flying 4,000 ft higher avoids all of its modelled contrail warming and uses about 80 kg less fuel.
- **Spark scaling:** two cores screen the week about 2.2× faster than one (28 s against 62 s under WSL).

**Compared with Amala's prototype:** aircraft, segments, routes and favorable positions are identical. There are two differences:

- **26 more positions.** All of them lie exactly on 90°W, the shared edge of the west and east boxes. Spark reads the raw decimal longitude as exactly −90.0, which places them in the east box. The prototype's pyarrow conversion read it as −90.00000000000001, which placed them in the west box.
- **One of the 39 CoCiP runs.** Flight `a07fa6_1705598189` gives 4,208 GJ against her 817 GJ. She ran pycontrails 0.63.5, while this package pins 0.66.1. Rerun with 0.63.5, it gives 816.6 GJ, so the difference comes from the library version. The other 38 runs agree within 0.03 GJ, and fuel agrees exactly.

## Known limitations

- **No validation against observed contrails.** The satellite labels (OpenContrails) end in April 2020 and our flight data starts in February 2023. The flags and warming figures are model estimates only.
- **Small modelled sample.** CoCiP runs on 28 cruise sections, with altitude alternatives for 3. `python jobs/run_models.py --limit 0 --alternatives 10` models every eligible section.
- **Some contrails leave the weather area.** A few contrails drift outside the padded ERA5 domain during their 12-hour life. Their warming is then cut short.
- **No humidity correction.** ERA5 humidity is used as is, which can bias the persistence test. pycontrails offers humidity scaling for exactly this.
- **Single machine only.** Everything has run on one machine for one week. Cluster runs and larger date ranges are untested.

## Shared contracts

These let four people work in parallel. Agree any change to one with all four owners before pushing it.

- **Time:** every timestamp is UTC. Spark jobs set `spark.sql.session.timeZone=UTC`; the grid-key code refuses to run otherwise.
- **Grid key:** `<YYYYMMDDHH>_<level_hPa>_<lat_idx>_<lon_idx>`, defined in [src/skytrace/common/grid.py](src/skytrace/common/grid.py). It uses the nearest 0.25° grid point, the hour floored, and barometric altitude converted to the nearest configured pressure level. The Spark version in `flights` is tested against it point by point.
- **Schemas:** column names, types and units are in [docs/schemas.md](docs/schemas.md) for `flights` and `flight_routes`. The other tables are described in their module docstrings for now.
- **Contrail flags:** `pcr_0` is the flag at the recorded altitude; `pcr_m4000`, `pcr_m2000`, `pcr_p2000` and `pcr_p4000` are the shifted altitudes. Each is 1, 0, or null (no weather, or shifted outside FL280–FL410).
- **Configuration:** region, study days, levels, and flight, contrail and model parameters live in [configs/project.yaml](configs/project.yaml). Do not hard-code them.

## Decisions waiting for sign-off

Full log in [docs/decisions.md](docs/decisions.md). Proposed and needing everyone's review:

- **1.** Study box 36–46°N, 90–80°W.
- **2.** Study dates January 15–21, 2024.
- **10.** ADSB.lol as the flight source.
- **11.** Flight cleaning and segmentation rules.
- **12.** Matching flights to BTS airline records.
- **Weather matching by interpolation on the workers,** instead of a `weather` table joined on `grid_key` (what the code does now).
- **Contrail and model settings in `project.yaml`:** engine efficiency 0.35, shifts of ±2,000 and ±4,000 ft within FL280–FL410, and 28 modelled sections with alternatives for 3.

Still open:
- the validation dataset and dates;
- the climate metric;
- ERA5 humidity scaling;
- cluster availability;
- owners for workstreams 2–4;
- the integration deadline.

## How we work

Work lands on `main`, with no pull requests. Pushing needs write access to the GitHub repo, so ask Siddhi to add you as a collaborator.

```bash
git pull --rebase    # before you start, and again right before you push
pytest               # must pass before you push
git push
```

- If `git push` is rejected, someone pushed first: run `git pull --rebase`, rerun `pytest`, then push. Never `git push --force` on `main`.
- `main` must always run. Do not push failing tests or half-finished code another workstream imports.
- Commit small and often, one change per commit, so rebases rarely conflict and a bad commit is easy to `git revert`.
- Stay in your own folders: `src/skytrace/<workstream>/`, your jobs in `jobs/`, your tests. Agree changes to `src/skytrace/common/`, `configs/` or `docs/schemas.md` with all four owners before pushing them, and log them in [docs/decisions.md](docs/decisions.md).
- Develop on the smallest sample that shows the behaviour, then scale. State the sample size in the commit message.
- No data files and no credentials in git. `data/` and common data formats are git-ignored; API keys stay in your home directory. The one exception is the small result tables in `prototype/results/`.
- Write down where each raw file came from and how to download it again, so anyone can rebuild the tables.

## Data sources and credits

- **Pipeline design:** based on Amala Rashmi Kumar's end-to-end prototype (`skytrace-codex`).
- **Flight positions:** ADSB.lol, ODbL 1.0, via the [juliangehring/adsb-core](https://huggingface.co/datasets/juliangehring/adsb-core) Parquet mirror. Derived flight tables are shared under the same licence.
- **Aircraft types and tail numbers:** [OpenSky Network](https://opensky-network.org) aircraft database, January 2024 snapshot.
- **US routes:** Bureau of Transportation Statistics, Reporting Carrier On-Time Performance. Airport time zones come from the `airportsdata` package.
- **Weather:** Copernicus Climate Change Service, ERA5 reanalysis (Hersbach et al., 2020), read from Google's ARCO-ERA5 store. Neither the European Commission nor ECMWF is responsible for any use of this information.
- **Live weather:** NOAA Global Forecast System, from the NOAA open data bucket on AWS.
- **Contrail observations:** OpenContrails, Ng et al., 2023.
- **Contrail and aircraft performance models:** [pycontrails](https://py.contrails.org) (CoCiP, Schumann 2012; Poll–Schumann).
