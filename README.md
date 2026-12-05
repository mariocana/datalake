# datalake

Local trading database built on Delta Lake, with a bronze → silver → gold
medallion layout. It ingests market, macro, on-chain, agricultural and
positioning data, cleans it, and builds resampled bars with features
(via [Oryon](https://pypi.org/project/oryon/)) for research and live
strategies.

```
source APIs ──▶ bronze  raw rows, one table per source
                  │      clean_ohlcv: invalid values → NaN, rows never dropped
                  ▼
                silver  cleaned, plus composite tables (e.g. macro_ohlcv)
                  │      resample + transform_gold + features
                  ▼
                gold    <strategy>/<timeframe>, ready for backtests and live signals
```

Next to the three layers, `reference/` holds tables that are not time
series. `reference/instruments` has one row per instrument with its market
specs (tick size, multiplier, quantity step, exchange calendar) and the
gold table holding its bars. alpha-quant reads it read-only, so its schema
is a contract (`src/datalake/reference/instruments.py`).

`workflow.yaml` is the full map of sources, tables and the transforms
between them; the dashboard draws it as a graph.

## Install

Python 3.13 and Poetry:

```bash
cd datalake
poetry install                                       # everything
poetry install --without geo,research,desk,dashboard # core pipeline only
```

| Group       | For                                                         |
|-------------|-------------------------------------------------------------|
| (core)      | bronze/silver/gold, connectors, live runners                |
| `dashboard` | the API behind Mario Desk (`../mario-desk/`): FastAPI + DuckDB |
| `geo`       | Sentinel-2 / USDA CDL connectors, `examples/satelite_exercise` |
| `research`  | notebooks, `applications/live/ml_based_strategy` (scikit-learn model) |
| `desk`      | `applications/cot_desk` (Flask + Anthropic)                 |
| `dev`       | pytest, Jupyter                                             |

## Configuration

Credentials are read from a `.env` in `datalake`. Only the keys of
the sources you use are needed.

| Variable | Used by |
|----------|---------|
| `DATALAKE_DATA_ROOT` | where tables live (default `datalake/data`) |
| `CAPITAL_API_KEY`, `CAPITAL_LOGIN`, `CAPITAL_PASSWORD` | Capital.com |
| `FRED_API_KEY` | FRED |
| `DUNE_API_KEY` | Dune |
| `OWL_API_KEY` | Owlracle |
| `NASS_API_KEY` | USDA NASS |
| `CFTC_APP_TOKEN` | CFTC COT (optional, raises the rate limit) |
| `ANTHROPIC_API_KEY`, `COT_AI_MODEL`, `COT_DESK_PORT` | COT desk |

## Layout

```
src/datalake/
  bronze/connectors/   one connector per source (HistoricalConnector / StreamConnector)
  bronze/ silver/ gold/  ingest + save per layer, all through storage.upsert
  storage.py           idempotent Delta upsert, partitioned by (symbol, year, month)
  live.py              WebSocket runner: gap fill, crash recovery, in-memory hot path
  maintenance.py       compact + vacuum
  reference/           instruments table (market specs, read by alpha-quant)
  dashboard/           FastAPI backend of the dashboard
applications/
  historical/          bootstrap / resumable backfills, one script per source
  live/                live strategies (poll-based or WebSocket via live.run)
  cot_desk/            COT positioning UI (see its README)
examples/              small per-layer examples and notebooks
launchd/               macOS scheduled jobs
```

Every write merges on `(symbol, timestamp)`, so re-running an ingest over
the same range never creates duplicates.

## Run

```bash
poetry run python applications/historical/binance.py   # backfill a source
poetry run python applications/historical/binance_um.py  # USDⓈ-M perpetual OHLCV + funding (2019 head via REST)
poetry run python applications/live/macro.py           # a live strategy
poetry run python -m datalake.servizio               # API + COT/Equity desks + collection, http://127.0.0.1:8000
poetry run maintain                                    # compact + vacuum all tables
poetry run python examples/reference/seed_instruments.py  # create/update reference/instruments
poetry run python applications/historical/multicharts.py [--full | --replace]  # @ES/@NQ export; --replace after a re-export
poetry run python applications/historical/ohlcv_gold.py  # plain OHLCV gold read by alpha-quant
poetry run python applications/historical/multicharts_rolls.py  # ES/NQ contracts → rolls + continuous gold, check vs @ES
```

The frontend is not here any more (29/11/2026): it is `../mario-desk/`, one page with tabs for this data,
the COT and Equity desks and cboe-gex. Locally `../mario-desk/avvia.sh` starts everything.

### On Railway

`Dockerfile` + `railway.json` run `python -m datalake.servizio`: the dashboard API, the COT and Equity
desks and the data collection (`src/datalake/raccolta.py`), driven from Mario Desk's Raccolta tab:
one button per source, its schedule, last result and log, plus the MultiCharts CSV upload. For each
source the tab chooses whether it runs by itself, on which days and at what time (`PUT
/api/raccolta/<id>/orario`, saved in `DATA_ROOT/raccolta/orari.json`; the defaults are in `LAVORI`). A thread
runs the automatic ones, unless `DATALAKE_SCHEDULER=0`: the local compose (mario-desk/locale) always sets it,
because the Mac is not always on, and there everything starts from the button. VIX, GEX and DIX are not
collected here any more (30/11/2026): cboe-gex downloads them itself (`contesto.py`). The service has no public domain and no password:
only mario-desk reaches it, on Railway's private network. Variables: a volume mounted on `/data`
(`DATALAKE_DATA_ROOT=/data` is set in the image), `PORT=8080`, `SEC_USER_AGENT` (insiders, 13F) and `ANTHROPIC_API_KEY` for the COT
desk's AI notes.

Each source has its group and its settings (`Lavoro.campi` in `raccolta.py`: instruments, series, start
dates...), defaults from `applications/symbols.py`. The tab changes them (`PUT /api/raccolta/<id>/impostazioni`);
the changed ones are kept in `DATA_ROOT/raccolta/impostazioni.json` and every script reads them at start with
`impostazioni("<id>")`, so a change applies from the next run.

Since 05/12/2026 the tab also has a button for every other historical source (crypto, macro, wheat),
manual by default. Their keys, only for the ones you run: `FRED_API_KEY`; `CAPITAL_API_KEY`,
`CAPITAL_LOGIN`, `CAPITAL_PASSWORD`; `DUNE_API_KEY`; `OWL_API_KEY`; `NASS_API_KEY` (NASS and satellite
wheat); `HL_DESK_URL`, `HL_DESK_PASSWORD` (the Hyperliquid bridge, for "Hyperliquid mercato"). The tab says which
are missing. Dukascopy, Binance, Hyperliquid and the wheat weather need none. The image installs the `geo`
group for the satellite job. The Binance WebSocket and the `applications/live/` scripts run forever,
so they have no button.

### Scheduled jobs (macOS)

`applications/raccolta.sh` is the entry point for launchd:

| Job | When | What |
|-----|------|------|
| `com.mario.datalake.maintain` | Sunday 03:15 | compact + vacuum |

Install one with:

```bash
cp launchd/com.mario.datalake.maintain.plist ~/Library/LaunchAgents/
launchctl load ~/Library/LaunchAgents/com.mario.datalake.maintain.plist
```

Gold tables listed in `reference/instruments` (read by alpha-quant) are
compacted but never vacuumed, so every Delta version alpha-quant recorded
stays readable.

Run maintenance while no live runner is writing: a concurrent merge makes
the compaction of that table fail (it is reported and retried on the next
run).

## Tests

```bash
poetry run pytest
```

No network: pure functions plus Delta round-trips in a temp directory.
