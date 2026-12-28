# Open-Finance LakeHouse

Private file-first B3/MUB3 research, including all-market COTAHIST, archive OCR,
table review, private dashboard and hybrid-search pilot: [research guide](docs/RESEARCH.md).

[![tests](https://github.com/rmonteiro-pereira/Open-Finance-LakeHouse/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/rmonteiro-pereira/Open-Finance-LakeHouse/actions/workflows/tests.yml)
[![license: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

**A production-shaped medallion lakehouse for Brazilian macro & financial data — 55 registered
series across 12 source handlers (BACEN, IPEA, IBGE, Tesouro Nacional, ANBIMA, B3, Yahoo Finance),
landed as Delta on MinIO, conformed by Spark into a star schema, and served as DuckDB marts.
Metadata-driven end to end, orchestrated by Airflow 3 Assets, running on a self-hosted Kubernetes
cluster.**

> **Polars extracts → Spark refines → DuckDB serves.** One engine per lane, every lane driven by a
> single source registry ([`sources/registry.yml`](sources/registry.yml)). Adding a BACEN series is
> a one-entry YAML change; adding a *kind* of source is one handler.

This is deliberately **small data** — no engine here is load-bearing for volume. Each is chosen as
the right tool for its lane, and the engineering that matters is the part that survives production:
idempotent `MERGE` upserts, per-series blast-radius isolation, data contracts at ingest, per-series
alerting, and lineage. Full design rationale in
[`docs/architecture/redesign.md`](docs/architecture/redesign.md).

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources — public APIs and files"]
        direction TB
        S1["BACEN SGS · Focus survey"]
        S2["IPEA · IBGE"]
        S3["Tesouro Direto · ANBIMA Feed"]
        S4["Yahoo Finance"]
        S5["B3 COTAHIST · B3 portal CSVs"]
    end

    subgraph BRONZE["bronze/ — raw-but-typed"]
        B["One Delta table per series<br/>bronze/&lt;fact&gt;/&lt;series_key&gt;<br/><i>Pandera contract at write</i>"]
    end

    subgraph SILVER["silver/ — conformed star schema"]
        F["fact_observation · fact_treasury<br/>fact_treasury_flow · fact_bond_trade<br/>fact_copom_expectation<br/>fact_security_price<br/>fact_open_interest · fact_derivatives_quote"]
        D["dim_series · dim_date · dim_instrument<br/>series_metrics"]
    end

    subgraph GOLD["gold/ — BI-ready marts"]
        G["10 marts: macro_dashboard · real_interest<br/>inflation_panel · fx · yield_curve<br/>equity_daily · futures_curve · open_interest<br/>di_curve_points · di_curve_slope<br/><i>post-build SQL checks at write</i>"]
    end

    subgraph SERVE["Serving"]
        C1["DuckDB / Polars<br/>delta_scan on MinIO"]
        C2["Notebooks · BI dashboard"]
    end

    SRC -->|"Polars<br/>windowed · idempotent"| BRONZE
    BRONZE -->|"Spark + Delta MERGE"| SILVER
    SILVER -->|"DuckDB SQL"| GOLD
    GOLD --> SERVE

    STREAM["<b>Streaming lane</b> — live trade WS<br/>bronze/trades + dead letter →<br/>silver/fact_trade_ohlc_1m → NRT mart<br/><i>event-time · watermark · AvailableNow</i>"]

    STREAM -.->|"near-real-time"| SERVE

    OBS["Airflow 3 Assets · OpenLineage → OpenMetadata<br/>Prometheus Pushgateway → per-series alerts"]
    OBS -.-> BRONZE
    OBS -.-> SILVER
    OBS -.-> GOLD
```

**Storage layout** — everything is Delta Lake in the MinIO bucket `lakehouse`:

```
s3://lakehouse/
  bronze/<fact>/<series_key>    # raw-but-typed, one table per registered series
  silver/<table>                # conformed facts + dimensions (star schema)
  gold/<mart>                   # ready-to-plot marts
```

### Orchestration topology

Airflow 3 **data-aware Asset scheduling** — not one mega-DAG, not 50 DAGs to babysit. The whole
topology is generated from the registry at parse time, so it is **15 DAGs / 50 bronze assets**
today and re-derives itself the moment a series is added:

```
ofl_ingest_<handler>   (x11 — one DAG per source handler with an active series, the unit that actually fails together)
   ├── one static task per series ──emit──▶ Asset(lakehouse://bronze/<series>)   (x50)
   └── ingest_done (all series ended) ──emit──▶ Asset(lakehouse://ingest/<handler>) (x11)
                                                    │  all sources finished
                                                    ▼
                          ofl_silver  (Spark MERGE) ──emit──▶ Asset(silver/fact_observation)
                                                    │
                                                    ▼
                          ofl_gold    (DuckDB marts) ──emit──▶ Asset(gold/marts)

ofl_backfill — manual full-rebuild button (ingest-all → silver → gold), idempotent.
ofl_expected_series — once a day, tells the alert service which series must be collected.
```

Design decisions worth calling out:

- **Per-series isolation.** Every series is its own static task with its own bronze Asset and its
  own `on_failure_callback`. A failing API or a rejected data contract withholds exactly one asset
  and raises exactly one individually-attributable alert — siblings keep running. B3's two sites are
  the exception, the portal (`b3_arquivos`) and the yearly price files (`b3_cotahist`): the tasks of each run
  one after the other, without Airflow retries, and stop at the first failure, so that a site is not asked
  again on the day it refuses us. A refusal by one site does not stop the other.
- **DAG per *handler*, not per domain.** The blast radius of an API outage, an expired token or a
  rate-limit is the *source*, so that is the DAG boundary.
- **Silver/gold stay singletons** with `max_active_runs=1` and idempotent `MERGE`, so a bursty
  stream of bronze asset events coalesces into one safe run.
- **Memory is governed by Airflow pools**, not by DAG granularity: all ingest pods share
  `ofl_ingest` (4 slots); Spark runs alone in `ofl_spark` (1 slot) on the single node.
- Every lane runs as a `KubernetesPodOperator` pod on one of two purpose-built offline images —
  `:slim` (Polars ingest + DuckDB gold, no JVM) and `:spark` (silver conform/MERGE).

---

## Tech stack

| Layer | Choice | Why it's here |
|---|---|---|
| Extraction | **Polars** | API pulls are I/O-bound and single-machine; fast, low-RAM, excellent date/number parsing |
| Storage | **Delta Lake** on **MinIO** (S3-compatible) | ACID upserts, time travel, schema enforcement; catalog of record |
| Conform / refine | **Spark 3.5 + delta-spark** | Idempotent `MERGE`, window functions, `OPTIMIZE`/`ZORDER`, `VACUUM` |
| Serving | **DuckDB** (`delta_scan`) | Query-on-the-lake: sub-second SQL over Delta straight from object storage; writes back via delta-rs |
| Streaming | **Spark Structured Streaming** | Event-time windows + watermark, checkpointed exactly-once, `Trigger.AvailableNow` so the lane is cron-shaped — see [Streaming lane](#streaming-lane) |
| Orchestration | **Airflow 3** (Assets, `KubernetesPodOperator`) | Data-aware scheduling, per-series assets, pool-based concurrency |
| Data quality | **Pandera** (Polars-native) | Contracts at ingest: dtypes, non-null keys, `(series_id, date)` uniqueness, per-series sanity bounds |
| Lineage / catalog | **OpenLineage → OpenMetadata** | Run-level + column-level lineage, env-gated so local runs need no backend |
| Metrics / alerting | **Prometheus Pushgateway → Alertmanager** | Short-lived pods *push* freshness/DQ/failure gauges; per-series alerts |
| Config | **Pydantic Settings** (12-factor) | No secrets in code — env vars / sealed secrets only, and [`ofl/config.py`](ofl/config.py) *refuses to start* if the vendor default credentials would be sent to a non-loopback endpoint |
| Packaging | **uv**, **hatchling**, **pytest** (+ **ruff** and **mypy**, configured but not yet gated) | Reproducible installs; offline tests and local Spark integrity checks gate CI — see [Honest caveats](#honest-caveats) |
| Platform | **Talos Linux Kubernetes**, **Flux CD**, **Sealed Secrets**, **GHCR** | GitOps-managed self-hosted cluster; see [`GUIA_ACESSO_FERRAMENTAS.md`](GUIA_ACESSO_FERRAMENTAS.md) |

Heavy deps are **extras**, so the core install stays light:
`.[spark]`, `.[streaming]`, `.[airflow]`, `.[yahoo]`, `.[lineage]`, `.[dev]`, `.[cruzeiro]`.

---

## Data coverage

**55 registered series across 12 source handlers** (50 active; four ANBIMA series and the B3 instrument registry paused) — all driven from
[`sources/registry.yml`](sources/registry.yml).

| Domain | Series | What's in it |
|---|---:|---|
| `inflation` | 12 | IPCA, IPCA-15, INPC, IGP-M/DI/10, IPC-FIPE, 4 IPCA core measures, Focus 12m IPCA expectation |
| `rates` | 10 | SELIC (over + Copom target), CDI (daily + annualized), TR, TLP, poupança, Focus end-of-year SELIC and SELIC per Copom meeting |
| `fiscal` | 8 | Gross (DBGG) & net (DLSP) debt/GDP, primary balance, international reserves, IBC-Br, IPEA GDP/debt series |
| `market` | 11 | Tesouro Direto (every bond), Tesouro Direto buybacks and sales, BCB secondary-market bond trades, ANBIMA TPF + IMA-B / IMA-B 5 / IRF-M, Ibovespa, IBGE unemployment, global benchmarks (S&P 500, Nasdaq, VIX, US 10Y, DXY, Brent, EUR/USD, USD/MXN) |
| `fx` | 4 | USD/BRL (PTAX buy & commercial), EUR/BRL, Focus end-of-year USD/BRL |
| `equities` | 4 | Yahoo ETF / commodity / currency families (11 symbols) + B3 COTAHIST official cash-market OHLCV |
| `credit` | 3 | Total outstanding credit (SFN), household & corporate NPL rates |
| `derivatives` | 2 | B3 open interest and settlement/price files (futures: DI1, DOL, IND, WIN, WDO, agribusiness) |
| `reference` | 1 | B3 instrument registry → `dim_instrument` (expiry, multiplier, strike, ISIN); paused, B3 stopped publishing the file in November 2026 |

| Handler | Series | Source |
|---|---:|---|
| `bacen_sgs` | 30 | BACEN SGS open API (rates, inflation, FX, fiscal, credit) |
| `anbima` | 4 | ANBIMA Feed API (OAuth) — paused because access is unavailable; excluded from collection, publication and freshness checks |
| `yahoo` | 4 | Yahoo Finance (ETFs, commodities, currencies, global benchmarks) |
| `bacen_focus` | 4 | BACEN Focus market-expectations survey (Olinda OData) |
| `ipea` | 3 | IPEAdata |
| `b3_arquivos` | 3 | B3 public market-data portal (`arquivos.b3.com.br`) daily CSVs |
| `tesouro_direto` | 1 | Tesouro Transparente CKAN dataset (indicative quotes, every bond) |
| `tesouro_flows` | 2 | Tesouro Transparente buybacks ("Recompras") and sales ("Vendas"), summed by bond product, maturity and day; no investor-level field is kept (ODbL) |
| `bacen_demab` | 1 | BCB Demab secondary-market trades of federal bonds, one monthly ZIP, from 2003-01. Private: the licence is waiting for a check, so it is collected and modelled but never published |
| `b3` | 1 | Ibovespa index levels |
| `b3_cotahist` | 1 | Official B3 COTAHIST annual files (15-ticker blue-chip watchlist): the current year and the two before it, collected again each day. Older stored years are kept. In January the new year's file may be missing until a week after the first session |
| `ibge` | 1 | IBGE PNAD Contínua unemployment |

### Silver star schema

| Table | Grain | Fed by |
|---|---|---|
| `fact_observation` | `(series_id, date)` | 40 single-value macro series, unioned into one canonical long table |
| `fact_security_price` | `(symbol, date)` | 6 OHLCV sources (Yahoo families, Ibovespa, COTAHIST) |
| `fact_treasury` | `(bond, maturity, date)` | Tesouro Direto + ANBIMA TPF |
| `fact_treasury_flow` | `(bond_key, date, flow)` | Tesouro Direto buybacks and sales |
| `fact_bond_trade` | `(selic_code, maturity, date)` | BCB Demab secondary-market trades |
| `fact_copom_expectation` | `(date, meeting)` | Focus survey: Selic expected after each Copom meeting |
| `fact_open_interest` | `(symbol, date)` | B3 derivatives open positions |
| `fact_derivatives_quote` | `(symbol, date)` | B3 consolidated trades + daily settlement |
| `dim_series` · `dim_date` · `dim_instrument` | — | Registry-derived catalog, 1980–2035 calendar, B3 contract registry |
| `series_metrics` | `(series_id, date)` | Spark window functions: pct change, rolling 3/12 avg, 12-period vol |

### Gold marts

`mart_macro_dashboard` · `mart_real_interest` · `mart_inflation_panel` · `mart_fx` ·
`mart_yield_curve` · `mart_treasury_flow_daily` · `mart_bond_secondary_daily` · `mart_equity_daily` · `mart_futures_curve` · `mart_open_interest` ·
`mart_di_curve_points` · `mart_di_curve_slope` · `mart_copom_decisions`

The DI-curve pair resamples the DI1 futures strip onto a fixed tenor grid (6m–10y,
bracketed linear interpolation, never extrapolated) and reads the curve's shape off it
(2s10s/1s5s/6m2y slopes, normal/flat/inverted label) — so curves are comparable across
trade dates even as listed expirations roll. A DI1 contract missing from B3's instrument register takes its expiry
from its code, the first business day of the month ([`ofl/di_contract.py`](ofl/di_contract.py)); the register wins where it
has the contract, and the gold run logs `di_expiry_disagrees_with_register` when the two dates differ. In
`mart_futures_curve`, any other missing contract takes the date its month already has in the register, then the one a
rule gives ([`ofl/futures_expiry.py`](ofl/futures_expiry.py)); without either, it has no maturity.

Federal bond marts share one `bond_key`, the bond family and the maturity (`NTN-B:2035-05-15`). The family is the bond's product, not
the raw acronym. Tesouro Direto products are mapped to their family in [`ofl/bond_identity.py`](ofl/bond_identity.py), so `mart_yield_curve`
(quotes), `mart_treasury_flow_daily` (Tesouro buybacks and sales, open) and `mart_bond_secondary_daily` (BCB
Demab trades, private) join on it. In the trades mart, `value` is the reported traded value when the file has one
and quantity times the average price otherwise (`value_is_derived`). In the Demab file one acronym covers several products, so the family comes from the Selic code: 760199 is the NTN-B,
760198 its principal strip (`NTN-B Principal`, the retail "Tesouro IPCA+") and 760197 its coupon strips (`NTN-B Cupom`);
950199, 950198 and 950197 are the same three for the NTN-F. The codes were read from the real files by payment dates
and prices, not from a source document. Acronyms of the older files, such as `NTNC`, `NTND`, `NTN-R2`, `LFT-A` and `NBCE`
are not mapped, so those trades do not join any Tesouro Direto row. Rebuild the Demab history with
`from_month: "2003-01"` on `bacen_demab_trades`; a daily run re-reads the current and the previous month.

`mart_copom_decisions` has one row per Copom meeting since 2020: the meeting day, the first day the decision is in force and the
Selic target, read from SGS 432 (`selic_meta`). `in_force_since` is the start of the current level, across meetings that kept it.
The meeting dates are kept by hand in [`sources/copom_meetings.yml`](sources/copom_meetings.yml), with the day the central bank
announced the 2027 calendar; add the next year when it is announced, or `tests/test_copom_calendar.py` fails once the list ends less
than five months ahead. The mart is not in the public snapshot yet (`UNRELEASED_MARTS` in [`ofl/publish.py`](ofl/publish.py)).

`fact_copom_expectation` keeps the Focus survey's median, minimum, maximum, mean, deviation and number of answers per survey day and
meeting (`R1/2027`), from 2025-11-17. The central bank computes them daily but publishes them on the first business day of the next
week. `published_date` is that scheduled day, not a date read from the source: filter on it to leave out surveys that were not public
yet on a given day. The values are the latest revision, so a revised one may differ from what was public that day. Each run reads the
whole period again, because revised or late rows are not marked; a row the central bank withdraws stays in silver. The series
(`focus_selic_por_reuniao`) is not in the public snapshot or its catalog yet (`UNRELEASED_SERIES` in [`ofl/publish.py`](ofl/publish.py)).

The same list tells when a survey pauses. The central bank stops asking for the Selic at the end of the year on the day of the
year's last meeting and starts again in January, with the new year. `focus_selic_fim_ano` carries
`survey_pause: after_last_copom_meeting` in the registry, so when its last survey is on that day the public catalog gives it
`expected_back_by`, 20 January of the next year, and neither the alert nor the site calls it late until that day ends. The field
is null for every other series, for data that stopped before the last meeting or go on after it, and for a year without a calendar.

Column-level detail and query recipes live in
[`docs/DASHBOARD_HANDOFF.md`](docs/DASHBOARD_HANDOFF.md).

### Honest caveats

- BRL macro series are floored at the **Plano Real (1994-07-01)** — pre-Real cruzeiro/hyperinflation
  data is economically incomparable and trips the quality contracts.
- **ANBIMA** series are paused because Feed API access is unavailable. They remain registered
  but are excluded from collection, public snapshots and freshness checks. Historical sandbox
  values are fictitious; real data requires production Feed API access.
- The **B3 instrument registry** (`b3_instruments`) is paused since 24 December 2026, because B3 stopped publishing
  the file in November. `dim_instrument` keeps the last snapshot stored. DI1 contracts missing from it take their
  expiry from the contract code. Others take it from the register's own month or from a rule, where one is confirmed.
  New months of assets without a rule, such as coffee, soybean, gold, currency pairs and single-stock futures, have none.
- B3 derivatives cover **futures segments only** (FINANCIAL + AGRIBUSINESS); history starts around
  **October 2019**, the public portal's earliest. Securities lending (`LoanBalance`) is gated to
  B3's paid tier and is not ingested.
- Annualized rates (`over`, `cdi_anual`) legitimately reach ~173%/yr in the 1994–97 stabilization;
  the sanity bounds are set to preserve that history, not clip it.
- `value` units differ by series — always read `dim_series.unit` before putting two series on one axis.
- **CI gates the tests, not the lint.** `.github/workflows/tests.yml` runs the offline suite and separate local Spark integrity
  checks: `ruff` and `mypy` are configured in `pyproject.toml` but no workflow runs them, and
  `ruff check .` currently exits non-zero. So the badge means "the offline suite passes", not
  "the tree is lint-clean". Turning the lint into a real gate is tracked as its own change,
  because it is a large mechanical diff that would drown any review it shared a PR with.

---

## Quickstart

```bash
uv sync                       # core install; add extras as needed
uv sync --extra spark --extra dev

ofl registry                  # list the registered series, by domain
ofl expected-series           # send the list of active series to the Pushgateway
ofl ingest --series selic     # one series  → bronze (Polars)
ofl ingest --domain rates     # one domain  → bronze
ofl ingest                    # all active series
ofl silver                    # bronze → silver star schema (Spark MERGE + dimensions)
ofl gold                      # silver → gold marts (DuckDB)
ofl gold --dry-run            # compute marts without writing
```

Configuration is environment-driven — no secrets in code:

| Variable | Purpose |
|---|---|
| `MINIO_ENDPOINT` / `MINIO_USER` / `MINIO_PASSWORD` | Object store connection. Defaults are MinIO's *published* factory credentials so a scratch localhost stack needs no setup — `Settings` raises if they would be sent anywhere but loopback |
| `LAKEHOUSE_BUCKET` / `AWS_REGION` | Bucket and nominal region |
| `OFL_PUBLISH_FIRST_RUN` | Optional first visible run id (inclusive, lexicographic order). Older runs are omitted from `index.json` and protected from retention deletion; their files stay in storage. Publishing a run id older than this is refused. Unset preserves normal retention. |
| `OFL_REGISTRY` | Registry path override (defaults to `sources/registry.yml`) |
| `OFL_SPARK_DRIVER_MEMORY` / `OFL_SPARK_JARS_PACKAGED` | Silver-lane Spark tuning |
| `OFL_INGEST_POOL` / `OFL_SPARK_POOL` | Read by the DAGs: names of the Airflow pools for the collections and gold (default `ofl_ingest`) and for Spark (default `ofl_spark`). The deployment creates both and sets their slots, 4 and 1 |
| `OPENLINEAGE_URL` / `OFL_PUSHGATEWAY_URL` | Lineage & metrics backends (optional; unset = no-op) |
| `OFL_B3_WINDOW` | `YYYY-MM-DD..YYYY-MM-DD` backfill window for the B3 portal lane, which also raises its request limit to the back-fill one; fact tables replace only returned dates (also for registry `start`/`end`), preserving all others. Instruments remain a latest-day whole-table snapshot; daily fact runs append. |

**Request limits.** Each run may send a source's site only so many requests, set per host under
`request_limits` in [`sources/registry.yml`](sources/registry.yml); a host without an entry gets the
default. One run is one source collected once, or one `ofl letters` / `ofl news` command. Retries, pages
and redirects count. The request over the limit is refused with `RequestLimitExceeded`, naming the host,
the limit and the count: that source lands nothing, the other sources still run, and the command exits with
an error. The usual ingest failure alert follows in the daily DAG and in a command over several series.
Letters, news and an `ofl ingest --series X` typed by hand send no metric, only the log and the exit code.

An `ofl ingest` command that collects several series also has a total per host: the normal requests of those
series and half as many again, with room for at least one of them to use its whole limit. Each request counts
in the run and in the command. Any other error in one of the series does not stop the rest either: the
command raises the first error once every series has run.

A back-fill gets its own, higher limit only when asked for: `OFL_B3_WINDOW` or `start` for the B3 portal,
`from_month` for the central bank's bond trades, `years` for COTAHIST. The last three live in the registry,
so take them out once the back-fill has landed. `ofl letters collect` allows each site 40 requests to list
its letters and 2 for each download, 20 downloads unless `--limit N` says otherwise. Yahoo series are not
counted, because `yfinance` opens its own connections.

The worst case, taking the central bank's SGS site as the example:

| What runs | Most requests to `api.bcb.gov.br` |
|---|---|
| One series task of the daily DAG | 45: the limit of 15, on the first try and on two Airflow retries, each a new run |
| All 30 series tasks on one day | 1,350, against 120 on a normal day |
| `ofl_backfill`, or `ofl ingest` without options | 180: the command's total, and Airflow does not retry it |

**Containers.** Two offline images (pods have no external egress), built from `docker/`:

```bash
docker build -f docker/Dockerfile       -t ghcr.io/rmonteiro-pereira/open-finance-lakehouse:slim  .
docker build -f docker/Dockerfile.spark -t ghcr.io/rmonteiro-pereira/open-finance-lakehouse:spark .
```

**Tests** — offline unit tests covering the registry loader, the extractor parsing paths
(including the BACEN SGS window walk), the Pandera contracts, the gold SQL models and the streaming
window/watermark logic. They need no
cluster, no MinIO, no Spark session and no API keys, which is what makes the CI badge mean
something (see [`.github/workflows/tests.yml`](.github/workflows/tests.yml)):

```bash
uv run pytest                  # the gate: this is what CI runs
uv run ruff check .            # configured, not gated — currently exits non-zero
```

---

The [Cruzeiro web guide](web/README.md) covers local production builds, the public snapshot and browser checks.

## Cruzeiro public API and API keys

`ofl.cruzeiro` provides the separate PostgreSQL schema, key lifecycle, structured audit,
atomic rate counters, a verified snapshot reader and the public HTTP API and MCP transport. Browser identity
verification and transactional admission are domain functions, exposed separately through
`/account-api`. It does not use research credentials or data.

Install with `uv sync --locked --extra dev --extra cruzeiro`. Cruzeiro requires FastAPI below
0.118 so account transactions commit before their HTTP response is sent. The `dev` extra includes
HTTPX for the HTTP integration tests. Configure:

| Variable | Purpose |
|---|---|
| `OFL_CRUZEIRO_DATABASE_URL` | PostgreSQL connection, default `postgresql:///cruzeiro`; use the migration role for the migration command and the serving role for requests |
| `OFL_CRUZEIRO_KEY_PEPPER` | External HMAC pepper, at least 32 UTF-8 bytes; required for keys, invites and refusal HMACs, not migrations; no default; changing it invalidates credentials and surviving refusal waits |
| `OFL_CRUZEIRO_ENVIRONMENT` | `dev` (default) or `live`; keys from another environment are rejected |
| `OFL_CRUZEIRO_ISSUER` | Exact Keycloak realm issuer; required for account HTTP routes and by `IdentitySettings` |
| `OFL_CRUZEIRO_JWKS_URL` | Explicit realm signing-key endpoint; required for account HTTP routes and by `IdentitySettings`; HTTPS or local HTTP only |
| `OFL_CRUZEIRO_PUBLIC_ORIGIN` | Exact browser origin, e.g. `https://cruzeiro.example.org`; HTTPS or local HTTP, without a path or trailing slash; required for account HTTP routes |
| `OFL_CRUZEIRO_SNAPSHOT_URL` | Required public snapshot root for `SnapshotSettings`; HTTPS, or HTTP on `localhost`, `127.0.0.1` or `::1` for local checks; no credentials, query or fragment |
| `OFL_CRUZEIRO_SNAPSHOT_READ_URL` | Optional address the API reads the snapshot from; also accepts HTTP to a Service of the cluster (`*.svc.cluster.local`). Download credits keep `OFL_CRUZEIRO_SNAPSHOT_URL`; unset reads from it. An address that lists the B3 stock prices but answers 404 for them keeps the API from becoming ready |
| `OFL_CRUZEIRO_TEST_DATABASE_URL` | Disposable PostgreSQL test server; unset skips database tests with an explicit reason |

Use `SnapshotReader(SnapshotSettings())` from `ofl.cruzeiro.snapshot` and call
`refresh()` to load `latest.json`, its manifest and catalog, observations and eligible
marts. Byte-identical pointer and manifest content reuses the serving version without
fetching other assets and records a successful refresh. `acquire()` returns an immutable
`SnapshotVersion`; retain that object for the whole request so catalog, observations, status and files use the same release. Before
the first successful refresh, `acquire()` raises `LookupError`. A failed refresh raises
`SnapshotError`, records `last_error` and preserves the previous version.

A version exposes `series` and `tables` metadata, `observations(key, bond=..., date_from=...,
date_to=..., offset=0, limit=1000)`, `table_file(name)` and `status(now=...)`.
Dates are `datetime.date`, interval endpoints are inclusive and pages allow at most
10,000 observations. The series/date index uses binary search over compact date/value
vectors without scanning other series; observation objects are created only for the
requested page. Numeric values retain their Parquet Python types, including decimals;
nulls and floating NaNs become `None`. Table downloads return the exact verified Parquet
bytes. Non-open series cannot return observations. Tables require both
`redistribution: open` and `download: true`. Non-open tables claiming `download: true`
reject the whole candidate. Every downloadable table also requires nonempty inputs
resolving exclusively to open series in its catalog. The reader also fetches two site
slices with fixed inputs, for stock codes and for Tesouro Direto sell yields by bond.

All release paths must remain under `snapshots/<run_id>/`. Reads reject redirects and
encoded bodies, cap metadata at 2 MiB and each Parquet at 32 MiB while streaming, and
use a 3-second connect timeout, 1-second socket read timeout and 30-second total body
budget enforced below HTTP parsing on each socket read, including headers and chunk
framing. Before any Parquet download, the total declared file bytes must fit 32 MiB.
Parquets must match manifest SHA-256, bytes, row count and ordered column names/types.
Footer checks precede decoding and cap each file at 64 MiB uncompressed and observations
and the Tesouro Direto slice at 500,000 rows each. Downloadable tables are validated
from their footers. JSON metadata is schema-validated and tied to the pointer's release identity.

The application can own `SnapshotRefresh(reader, DatabaseSettings())` from
`ofl.cruzeiro.snapshot_refresh`: call `start()` at startup and `stop()` at shutdown.
Its daemon refreshes immediately and every five minutes thereafter (every 15 seconds until the first load succeeds), and prunes expired
rate windows hourly through `rates.prune_windows` in a separate serving transaction.
Network reads never hold a database transaction. Shutdown cancels streaming and joins
the worker; the stopped reader cannot refresh again. Refresh and maintenance failures
are logged without response bodies or database credentials. Versions are held in memory;
there is no disk fallback across process restarts, and retained requests keep their old
version alive until released. The HTTP layer reuses `keys.verify` and
`rates.count_and_check` in the same committed transaction before reading the snapshot.

Start the public service with the serving database identity:

```bash
ofl cruzeiro-api --host 127.0.0.1 --port 8000
```

The defaults are `127.0.0.1:8000`. Uvicorn runs one worker with access logging and the
`Server` header disabled; shutdown joins the snapshot worker and closes the database
pool. The pool allows four connections and sixteen waiting requests, waits at most two
seconds, and uses two-second connection and three-second statement/lock timeouts.
Database failures return 503 and never allow data access. No database connection is
held while data is read or sent. Migrations are separate; service startup does not run them.

Only `Authorization: Bearer <key>` authenticates data requests. Query-string keys are
ignored. Missing, malformed, unknown, expired, revoked and wrong-environment keys share
one 401 problem body, apart from the server-generated request ID, with `WWW-Authenticate:
Bearer`. Revocation and owner suspension take effect on the next request. Valid keys
consume both minute and day counters, including 403, 304, validation failures and
unknown versioned routes. Requests ending in `/file` also consume the hourly file window.
An exhausted window returns 429 with `Retry-After`; denied counts still commit.

| GET route | Scope | Response |
|---|---|---|
| `/api/v1/series` | `catalog:read` | `{snapshot_id, series}`; exact `source`, `domain`, `frequency` filters |
| `/api/v1/series/{key}` | `catalog:read` | Series metadata, `last_date`, `expected_back_by` (last day of a planned pause of the source, or null), `freshness_limit_days` (how old `last_date` may be before the series is late), `available`, `reason`, `attribution` and `snapshot_id` |
| `/api/v1/series/{key}/observations` | `series:read` | `{snapshot_id, observations: [{date, value}], next_cursor, attribution}` or CSV; `bond` required for `tesouro_direto` |
| `/api/v1/tables` | `catalog:read` | `{snapshot_id, tables}` with availability and redistribution metadata |
| `/api/v1/tables/{name}/file` | `files:read` | Original Parquet bytes, `X-Checksum-Sha256` and attachment filename |
| `/api/v1/status` | Any valid key | `snapshot_id`, generation time, age in seconds, last refresh result, scopes, limits and expiry |
| `/api/openapi.json` | Public | `/api/v1` schema, bearer scheme, parameters, errors, continuation/rate/cache headers, binary Parquet schema and examples |
| `/healthz` | Public, intended for internal probes | Process liveness, without reading the database or snapshot |
| `/readyz` | Public, intended for internal probes | 200 when PostgreSQL answers and a snapshot is loaded; otherwise 503 |

Assistants connect to the same service at `https://<public-host>/mcp` using MCP
Streamable HTTP and an `Authorization: Bearer <key>` header on every request. Configure
the assistant's remote MCP connector with that URL and header; use the same issued key
as for `/api/v1`. Assistants normally omit `Origin`; any supplied origin must exactly
match `OFL_CRUZEIRO_PUBLIC_ORIGIN`. No OAuth login or session cookie is used by MCP.
For example, an initialized MCP client can invoke `get_series` as follows:

```bash
curl https://<public-host>/mcp \
  -H "Authorization: Bearer $CRUZEIRO_KEY" \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  --data '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_series","arguments":{"key":"selic"}}}'
```

| MCP tool | Scope | Arguments and result |
|---|---|---|
| `list_series` | `catalog:read` | Optional exact `source`, `domain`, `frequency`; same catalog JSON as the API |
| `get_series` | `catalog:read` | `key`; same series JSON as the API, including units and availability |
| `get_observations` | `series:read` | `key`, `bond` for `tesouro_direto`, optional inclusive ISO dates `from`/`to`, `limit` 1–500 (default 100), `cursor`; same observation JSON as the API |
| `list_tables` | `catalog:read` | No arguments; same table metadata plus `file_url` and `file_scope: files:read` on available tables |
| `get_status` | Any valid key | No arguments; same status JSON as the API |

All five tools are read-only. Results contain the API's exact JSON text, retaining numeric
precision and representing missing values as `null`. Observation paging uses the same
signed `next_cursor`, filters, limit and snapshot rules as the API. Table addresses use
the configured public origin when present, otherwise the request base URL. Fetching a
file requires a separate API GET with `files:read`; MCP exposes no file transfer, SQL or
write operation. Scope, licence and cursor refusals are MCP tool errors carrying the API's
public `code` and `detail`. Unexpected tool errors return `internal_error` without internal details.

`/mcp` accepts POST only (other methods return 405), JSON bodies up to 16 KiB (larger
bodies return 413; one still arriving after 10 seconds returns 408; another content type returns 415), and one JSON-RPC message per
request (batches return 400). A foreign or ambiguous origin returns 403. Replies use JSON;
there are no sessions or persistent event streams. Every POST authenticates and counts
before reading its body, including initialization, notifications, discovery and rejected
messages. The API and MCP share minute/day limits and 401/429/503 refusals with rate
headers; one HTTP request consumes one request. A burst beyond the 20 requests that can hold or wait for a database
connection may get 503 `database_unavailable`; retry after a moment. Tool execution runs outside the event
loop and never retains a serving database connection while reading or sending data.

Private series and tables are absent from catalogs and answer 404. Derived catalog items
have `available: false` and `reason: not_redistributable`; their observations and files
answer 403 with that code. Open series without observations have `available: false`
and `reason: no_observations`, and return an empty observation page, as does a date
range without rows. Only an unknown series or bond answers 404. Availability
comes from the loaded observations, independently of optional catalog counts.

For Tesouro Direto, read `bond_keys` and `observations_url` from
`GET /api/v1/series/tesouro_direto` or MCP `get_series`. Pass a listed key as
`bond`, for example `GET /api/v1/series/tesouro_direto/observations?bond=LTN%3A2029-01-01&limit=2`
or `get_observations` with `{"key":"tesouro_direto","bond":"LTN:2029-01-01","limit":2}`.
Each `value` is the indicative sell yield in percent per year from the published
`tesouro_direto` curve slice, with Tesouro Transparente / ODbL attribution.
A missing `bond` returns 400 `bond_required` and an unknown bond returns 404 `not_found`.

Observations accept inclusive ISO dates `from` and `to`, `format=json` (default) or `csv`,
and `limit` from 1 to 10,000 (default 1,000). JSON values preserve Parquet numbers, including
exact decimal numeric literals; missing values are JSON nulls or empty CSV fields, never
NaN. CSV columns are `date,value`. Continue with the same bond, filters, format and limit using
`next_cursor` (JSON) or `X-Next-Cursor` (JSON and CSV). Cursors are signed and bound to the series,
query and SHA-256 of the manifest and catalog bytes; invalid cursors return 400 `invalid_cursor`.
Content changes under the same snapshot ID also invalidate continuations. An old snapshot cursor
returns 409 `snapshot_changed`: restart pagination without a cursor.

Every response has a server-generated `X-Request-Id` and `X-Content-Type-Options: nosniff`.
Data responses have strong ETags computed from the snapshot ID, output version and exact
representation. Table ETags are computed once when building the version, from the release
fingerprint, output version and verified file checksum; a 304 neither copies nor hashes
the file. `If-None-Match` is evaluated after authentication, counting, scope and
resource checks; matches return 304. Responses use `Cache-Control: private, no-cache`.
Authenticated requests carry `RateLimit` and `RateLimit-Policy` for each applicable
window. Only GET requests on the exact table file route consume `files_hour`; the routed
ASGI path is authoritative regardless of the Host header. Errors, including 404, 405,
validation and unexpected errors, are
`application/problem+json` with `type`, `title`, `status`, stable `code`, `detail` and
`request_id`. Validation returns 400; insufficient scope returns 403. Unexpected errors
never expose exception text. Pool diagnostics and HTTP access logs cannot expose database
URLs, keys or Authorization headers. `/api/docs` and login pages are not served.
The public `/api/openapi.json` describes only `/api/v1` routes.

`POST /api/v1/invites/preview` is the one `/api/v1` route that needs no API key and no sign-in, because the holder of an
invitation link has no account yet. It takes `{ "credential": "<invitation-secret>" }` in the body (never in the URL), answers
`{ "inviter_name", "role", "expires_at" }` for a valid, unused, unexpired invitation whose creator is still an active owner, and
changes nothing and writes no audit row. Unknown, used, revoked, expired, inactive-creator and malformed credentials (wrong length
or characters, empty, missing or extra fields, a body that is not JSON) all get the same 404 `not_found`; only the `request_id`
differs. An invitation bound to an e-mail address previews for anyone holding the link; accept still checks the address. It is
not in `/api/openapi.json`, answers with `Cache-Control: no-store`, and its request limit is the edge's (the `cruzeiro-api` route
limit), not the application's.

The account API uses only `Authorization: Bearer <realm-access-token>`. API keys cannot
enter these routes, and realm tokens cannot enter `/api/v1`. Enable account identity with
`OFL_CRUZEIRO_ISSUER`, `OFL_CRUZEIRO_JWKS_URL` and `OFL_CRUZEIRO_PUBLIC_ORIGIN` together; partial configuration is rejected at startup.
Leaving all three identity/origin settings unset preserves public API-only operation;
account requests then return 503 when identity verification is needed. HTTP on `localhost`,
`127.0.0.1` and `::1` is allowed for local configuration. JWKS verification happens before
pool checkout; sign-in and each account operation share a short committed transaction.
Every account response, including errors and redirects, has `Cache-Control: no-store` and
no CORS headers. Its server-generated request ID is also used for any audit events.

| Account route | Request and result |
|---|---|
| `GET /account-api/me` | Any logged-in status; returns `id`, `name`, `email`, `role`, `status` and, when present, `access_request` with `state`, `requested_at` (when the request was made; null when only a refusal wait carried over from a deleted account remains) and `can_request_at` (refusal date plus 30 days, including an unexpired wait surviving account deletion; otherwise null) |
| `DELETE /account-api/me` | Erases the caller and revokes keys; 204, subject to the last-owner rule |
| `POST /account-api/access-requests` | `{ "reason": "Data analysis" }`; verified email required; 201 with `id` |
| `POST /account-api/invites/accept` | `{ "credential": "<invitation-secret>" }`; verified email and domain admission rules apply; 204 |
| `GET, POST /account-api/keys` | Active member or owner; GET lists own metadata; POST takes `name`, `scopes`, optional `validity_days` (90, 180 or 365, default 365) and returns 201 with `key` and one-time `credential` |
| `POST /account-api/keys/{id}/rotate` | Own key only; optional JSON `overlap_hours`, integer 0–168, default 24; 201 with replacement `key` and one-time `credential` |
| `DELETE /account-api/keys/{id}` | Own key only; 204 |
| `GET, POST /account-api/followed-series` | Active member or owner; GET own items; POST `{series}` (a visible catalog key or a watchlist stock `acao_<CODE>`) returns 201 with `{series, created_at}`; maximum 200 |
| `DELETE /account-api/followed-series/{series}` | Active member or owner; own item only; 204, or 404 when absent |
| `GET, POST /account-api/saved-comparisons` | Active member or owner; GET own definitions; POST `{name, series, period, mode}` returns 201 with the saved definition; maximum 50 |
| `DELETE /account-api/saved-comparisons/{id}` | Active member or owner; own definition only; 204, with the same 404 for absent or foreign items |
| `GET /account-api/admin/access-requests` | Active owner; pending applicants with identity and reason |
| `POST /account-api/admin/access-requests/{id}/approve` | No body required; admits an active member; 204 |
| `POST /account-api/admin/access-requests/{id}/refuse` | No body or empty JSON object; 204 |
| `GET, POST /account-api/admin/invites` | GET safe metadata; POST takes optional `email`; 201 with `invite` and one-time `credential` |
| `DELETE /account-api/admin/invites/{id}` | Revokes invitation; 204 |
| `GET /account-api/admin/users`; `PATCH /account-api/admin/users/{id}` | GET account metadata; PATCH requires `role` (`member` or `owner`) and `status` (`active` or `suspended`), returns changed account |
| `GET /account-api/admin/keys`; `PATCH, DELETE /account-api/admin/keys/{id}` | GET all holders and key metadata; PATCH requires `requests_per_minute`, `requests_per_day`, `files_per_hour`, returns metadata; DELETE revokes, 204 |
| `GET /account-api/admin/audit` | Active owner; audit events newest first. An event may carry `detail`: on `request.approved` and `request.refused` the applicant's user id (`applicant_id`) and, for an approval, the `role` the applicant holds once approved; on `account.change` `role_from`, `role_to`, `status_from` and `status_to`. Ids and role or status names only: names come from joining `/admin/users` by id, so nothing personal is stored twice. Events written before migration `006_audit_detail.sql` have `detail: null` |

All admin routes require an active owner. Self-service routes allow every account status
as permitted by the domain; suspended accounts cannot request admission or consume invites.
A deleted account's identity is erased, so a later sign-in with the former realm subject
creates a new pending account; an unexpired refusal wait still prevents a new request, while
an invitation may admit the person. Keys, followed series and saved comparisons require an
active member or owner, including listing and removal. Every POST, PATCH and
DELETE requires exactly one `Origin` header equal to `OFL_CRUZEIRO_PUBLIC_ORIGIN`, including
requests without a body. Nonempty bodies require `Content-Type: application/json`, are
limited to 16 KiB, and reject unknown fields. Bodyless DELETE requests may send no body or `{}`.
GET requests only perform sign-in's identity refresh and otherwise do not mutate state.

Saved comparison replies contain `id`, `name`, `series`, `period`, `mode` and `created_at`,
without a person identifier. Following preserves the first creation date on repeats and
only keeps a personal list; it sends no notice when new data arrives.
A stock key is `acao_` plus an upper-case B3 code (four letters or digits and one or two digits) that
appears in the `symbol` column of the snapshot's `mart_equity_daily` site slice, the same table the site
reads, so the API accepts exactly the stocks the site shows; any other `acao_` key answers 404, and so do all
stocks when the snapshot has no slice. The API reads the codes from the snapshot, never from a repository file.
A catalog series is checked first and never depends on the stock codes.
The `images` workflow runs the finished `cruzeiro-api` image once with no repository files, against the synthetic snapshot of `tools/build_web_fixture.py` on the runner's loopback (`tools/cruzeiro_image_smoke.py`): the app must import and the follow check must accept a catalog series and a listed stock, so an image missing a file the code reads fails the job. Stocks are accepted only by these two lists: the public data routes, MCP and downloads
still do not serve them. Removal accepts any stored key. Comparisons
store definitions, never observations: `name` has 1–120 characters and cannot be blank after
trimming, `series` contains 1–10 unique keys in order (catalog keys or watchlist stocks), `period` is `all`, `2y`, `1y` or `6m`,
and `mode` is `base_100` or `percent_change`. Periods remain relative to current data.
Invalid bodies and extra fields return 400 `invalid_request`, as on the other routes. Adding requires
every series to exist in the loaded public catalog; derived series are allowed, private
and unknown series share 404, and no loaded snapshot gives 503 `snapshot_unavailable`.
Listing and removal need no snapshot; items remain available if a series leaves the catalog.
Per-person mutation locks enforce totals under simultaneous requests; exceeding a total
returns 409 `conflict`, while repeating an existing follow succeeds even at the limit.
Suspension preserves items; account erasure deletes them through a database trigger,
including direct status updates and older application versions. Neither kind of item
creates audit entries, and names and series keys are excluded from service logs.

All account lists return `{ "items": [...], "next_cursor": "..." }`, with null at the end.
Use `limit` (default 1,000, maximum 10,000) and the returned `cursor` with the same limit.
Cursors are signed and bound to the account and exact list route; tampering, cross-account
reuse and changed routes or limits return 400 `invalid_cursor`. Lists are oldest first,
except audit, which is newest first. Pagination reads live state rather than a frozen snapshot.
Credentials appear only on successful creation and rotation responses, never on lists.

Account failures use the public problem format: 401 `unauthorized` for invalid tokens;
403 `not_admitted`, `owner_required` or `origin_refused`; 404 `not_found` for missing,
unavailable or another holder's object; 409 `conflict` for decided/pending applications,
refusal cooldown or ten active keys, and `last_owner` for removing the last active owner;
503 `database_unavailable` or `identity_keys_unavailable` for dependency failure.
Invalid inputs return 400, oversized bodies 413 and non-JSON bodies 415. Errors and logs
exclude tokens, credentials, email and request reasons. A failed audit insertion rolls back
the mutation. Retrying a successful decision yields 409; lost credential responses cannot be
recovered from a list. No new replay or credential recovery protocol is provided.

Provision a dedicated database owned by a migration role and an unprivileged serving role
(default name `cruzeiro_serving`), without membership in other roles. Run
`ofl cruzeiro-migrate --serving-role cruzeiro_serving` with the migration credentials before
starting request workers. The command needs only `OFL_CRUZEIRO_DATABASE_URL`; pepper and
owner-subject settings are unnecessary. Numbered SQL files and their SHA-256 checksums are recorded in
`cruzeiro_migrations` with a database-generated application ordinal; a transaction advisory lock serializes concurrent starts. Migration
failure rolls back the whole attempt. All names resolve only in the initial current schema; a missing current schema is refused. The applied ledger must be an exact checksum-matching
prefix of uniquely numbered files in numeric order. Missing, changed or reordered history
is refused. A nonempty schema without the migration ledger is refused. Applied SQL files must not be edited.
The ledger format of commit 1444d9b, which had no ordinal, was never deployed, so there is no upgrade path from it.
The migration revokes public database CREATE/TEMP and schema privileges; it is intended
for the dedicated Cruzeiro database, not a shared application schema. Serving receives
SELECT on accounts, requests and invites; column-scoped INSERT/UPDATE
on account identity and subject HMAC, role/status, request creation/decision/erasure and invite issuance/use/revocation/email erasure;
SELECT/INSERT on keys, with UPDATE limited to neutral name erasure, revocation, expiry, last use and the three limits;
SELECT/INSERT/DELETE only on followed series and saved comparisons;
SELECT/INSERT/UPDATE/DELETE on expiring refusal waits and rate counters; and only INSERT/SELECT on audit events. Serving cannot delete
people or invites or rewrite creation times. The `admission_state` table remains only because
migration 003 is already applied; the service never reads it and serving has no SELECT privilege on it. A constrained
DELETE grant on requests permits only refusals older than 90 days. Object privilege changes affect
only Cruzeiro tables and functions. Retention after 12 months requires a separate
maintenance identity. Database backup coverage and a restore drill are operational prerequisites.

Use `keys.create`, `list_keys`, `rotate`, `revoke` and `verify` with a psycopg connection;
creation accepts a typed `KeyRequest`. Lifecycle changes and verification reject isolation levels other than
READ COMMITTED before changing data. Use a
caller-owned transaction (`with psycopg.connect(...) as connection:`). Lifecycle functions
use savepoints and never commit the caller's transaction; audit errors undo the key change
even when the caller catches the error. Bare autocommit key changes and audit writes are rejected.
`audit.write_event` accepts only structured `AuditEvent` fields, including a UUID request
identifier and a UUID or public key identifier as target. It has no free-form payload.

Creation and rotation return an `IssuedKey` with a masked `SecretStr` credential; extract it
once with `.credential.get_secret_value()` for the eventual no-store response. Do not log
that value. Metadata and verification results contain no credential or HMAC. Verification
reads expiry, revocation and owner state on every call and returns `VerifiedKey` or `None`.
Unknown, malformed, not-yet-valid, expired, revoked and credentials without an active member or owner all return `None`;
database errors propagate so callers can fail closed. Key lifetimes are 90, 180 or 365 days
(default 365). Rotation preserves scopes, custom limits and the originally chosen validity, including
when rotating an old key already in overlap,
and shortens the old expiry to the earlier of its existing expiry and the overlap deadline
(default 24 hours, range zero to seven days). Zero overlap immediately revokes the old key.
All overlapping keys count toward the ten-active-key limit; at that limit, revoke a key or
rotate with zero overlap. Member/owner checks apply to key changes. `revoke(connection, actor_id, key_id, request_id=...)`
allows an active member to revoke their own key, or an active owner to revoke any key,
including a suspended user’s. The audit records the actor; another member’s key and a missing
key both return `False`. Other browser-route authorization belongs in the HTTP layer.
The database refuses infinite lifetimes, lifetimes above 365 days and expiry extensions.
Invites have immutable issuance terms and one-time use/revocation fields; revoked or expired
invites cannot be consumed. Audit targets accept only UUIDs or 12-character public key IDs.

Admission uses the same caller-owned READ COMMITTED transactions and savepoint rollback contract.
`IdentitySettings` requires `OFL_CRUZEIRO_ISSUER` (the exact realm issuer) and
`OFL_CRUZEIRO_JWKS_URL` (the explicit realm certificate endpoint). Both require HTTPS, except
HTTP on `localhost`, `127.0.0.1` or `::1`; userinfo, query strings and fragments are refused.
Construct one `identity.IdentityVerifier(issuer, jwks_url)` per worker and call `verify(token)`
before opening a database transaction. Only RS256 with a JWKS `use: sig` RSA key is accepted;
issuer and audience `cruzeiro` are checked, claims `typ: Bearer` and `azp: cruzeiro` are required,
and `exp`, `iat` and nonempty `sub` are required. ID tokens from the same client are refused, and
clock leeway is 30 seconds. The result contains only subject, email, verified-email flag and name.
Keys stay cached for at most one hour in the worker. An older cache or unknown key ID triggers
a refresh, with at most one attempt per minute, including failures, across threads. Fetches have a three-second deadline and a 1 MiB body limit,
with no redirects or encoded bodies. `IdentityKeysUnavailable` distinguishes unavailable or
invalid realm keys from `InvalidIdentity`; both fail closed for missing or expired cached keys.
A failed unknown-key refresh leaves known keys usable while their successful fetch is no
more than one hour old. It never extends that age. Key removal is observed on refresh,
including the next verification after the cache becomes older than one hour.
Never log tokens or exception chains containing token input.

`accounts.sign_in(connection, identity, settings, request_id=...)` creates a pending member unless
the verified realm role grants ownership, and refreshes name/email on later sign-ins. Call it on every browser request; an unchanged existing
identity takes no advisory or row lock, writes nothing and adds no audit event. Keycloak
configuration assigns the realm role `cruzeiro-owner` to each owner's accounts before sign-in.
Only that exact string in the verified access token's `realm_access.roles` grants ownership.
Missing claims mean no grant; a present realm claim must be an object and its roles, when
present, must be a list of strings, or the token is refused. Client roles, groups and headers
have no effect. No owner identity is stored in service settings or bootstrap state; the old
`OFL_CRUZEIRO_FIRST_OWNER_SUBJECT` environment variable is ignored.
Every browser request that succeeds makes a role holder an active owner, including pending, refused,
suspended and member accounts, with one `account.owner_granted` audit event naming
the person as actor. A request that fails saves nothing, the grant included; opening `/account-api/me` is enough
to restore it. An owner may also make another person an owner here. Multiple configured owners are normal, including on an empty or restored
database. An erased account stays deleted; signing in creates a new owner account.
Removing the Keycloak role alone does not revoke database ownership: another owner must demote
the person here. An owner's change to a role holder lasts only until that person's next
role-bearing request. Remove the realm role as well for a lasting demotion or suspension.
API keys continue to follow database role/status, without consulting realm roles.
`admission.request_access` accepts an `AccessRequest(reason=...)` of 1–1000 characters after
removing surrounding whitespace, refuses whitespace-only reasons, and requires a
matching identity with a nonempty verified email. Active, suspended and deleted people cannot
request access. One pending request is allowed; refusal starts a thirty-day cooldown.
`decide_request(..., approve=...)` rechecks the acting owner and admits an active member (preserving ownership)
or refuses exactly once; subsequent decisions raise `AdmissionConflict` without changing state.

`invites.create_invite` accepts an `InviteRequest` with optional
email. It returns an `IssuedInvite` with a masked credential for one-time display in a no-store
response. The 32 random bytes are stored only as an HMAC under the server pepper with the separate
`cruzeiro:invite:v1` domain. Invites expire after seven days. `accept_invite` requires a signed-in,
non-suspended person and matching verified email; a bound email compares case-insensitively.
Consumption requires the creator to remain an active owner, is single-use, admits an active member while preserving
existing ownership and closes a pending request.
Unknown, used, revoked, expired and inactive-creator invites raise the same `InviteUnavailable`, including expiry
during consumption. `preview_invite` applies the same availability rules, except the address binding that only accept checks, and returns the inviter's name, the role and the expiry without consuming the invite. `list_invites` returns metadata only; it and `revoke_invite` require an active owner.

`accounts.change_user` lets an active owner change roles, suspend or reactivate an already active
or suspended person. Pending and refused people require a decision or invite. An unchanged
role/status request writes nothing and adds no audit event.
The database prevents demoting, suspending or deleting the last active owner, including concurrent
changes and direct SQL. `delete_account` revokes every key, erases name/email and all request
reasons, replaces the subject with a random value and marks the account deleted atomically.
All key names, including revoked keys, become `Deleted account`. Used invites lose their email;
unused invites bound to the person's email are revoked and lose their email. Database triggers
permit only these erasures; a cleared invitation cannot be accepted.
While a refusal wait is running, deletion retains only a subject HMAC and its deadline in
`refusal_waits`, without the deleted account identifier. The HMAC uses the external key pepper
and the separate `cruzeiro:refusal:v1` domain. Sign-in computes the current account's HMAC;
deletion clears it from that account. New requests check the surviving wait, and `/account-api/me`
exposes its deadline as `access_request.can_request_at`. Invitations remain usable during the wait.
No API route shows the link, but until the wait ends someone with direct access to the database could
match the deadline to the deleted account's refusal and so to the person's new account.
Deleted accounts are final; the original external identity may sign in again as a new pending
member. Audit retains only account/request/invite identifiers, never identity claims or reasons.
Each mutation includes its audit insertion; any insertion failure rolls back the whole operation.
Admission and key lifecycle calls take the shared admission transaction lock, then person locks
in sorted identifier order, before row changes. This serializes these low-volume writes across
workers and permits composing key creation and admission in one transaction. Verification and rate
counting retain their short transaction contract; finish that transaction before starting a
lifecycle operation. No realm fetch runs inside a database transaction.

Migration `003_admission.sql` upgrades an existing checksum-matching 001/002 database in place.
It seeds owner history from existing owners, normalizes already-deleted identity fields, revokes
their keys, neutralizes key names, clears used-invite emails and erases their request reasons with identifier-only audit events. Historical reasons
longer than 1000 characters remain stored; new request reasons are bounded at the typed boundary
and a database trigger on insertion or changed reasons. Decisions can preserve an unchanged
historical reason without failing the new length bound. Account HTTP routes remain separate
from these domain functions.

Migration `004_members.sql` converts every reader to member, including deleted accounts,
restricts account roles to member and owner, and removes the invitation role column.
All other account data and admission, key and audit history remain unchanged.
Migration `005_saved_items.sql` adds personal followed series and saved comparisons, their
owner pagination indexes, comparison constraints and the account-erasure trigger without
changing existing people or keys. Older application images ignore the new tables while
the trigger continues to erase their rows when an account becomes deleted.
Unused, unexpired invitations issued before the migration still admit active members.
Pending, refused and suspended members cannot create, list or use keys.
Approval and invitation bodies reject `role` as an unknown field with HTTP 400.
After 004, the previous image can no longer create people or invites. Roll back by restoring
the pre-migration database dump together with the previous image; the image alone is insufficient.
Take the dump, migrate, then switch the service at once. Until the switch, the previous image answers 503 to
listing or creating invitations, to approvals without `role` and to first sign-ins; those requests save nothing and can be repeated.
Existing keys and `/api/v1` keep working throughout.

Migration `006_audit_detail.sql` adds a nullable `detail` JSON column to `audit_log`; request decisions and account changes fill it, and rows written earlier keep it empty. Older application images keep working on the migrated schema (they never write the column). The new image writes it on every audit insert, so migrate before switching to it.

Owner reads are `admission.list_requests`, `accounts.list_users`, `owner_operations.list_owner_keys` and
`owner_operations.list_audit`, each taking `(connection, actor_id, cursor=None, limit=200)`. Every call
requires a currently active owner and returns `OwnerPage(items, next_cursor)`. Pending requests
include applicant name, email and reason only while the person is also pending; deleted applicants
remain ineligible for either decision. Keys include `holder_name` and `holder_email` and all
key states. Reads select no authentication digest. The stable order is oldest first by `(created_at, id)`, except
audit events, which are newest first by `(occurred_at, id)`. Pass `next_cursor` directly into the next call; it is an
`OwnerCursor(datetime, UUID)` or `KeyCursor(datetime, str)` with named `created_at` and `id`
fields, without HTTP encoding. Page sizes must be integers from 1 to 10,000. These are live keyset
pages, not a frozen database snapshot; concurrent changes can remove rows from later pages.

`owner_operations.change_limits(connection, actor_id, identifier, KeyLimits(...), request_id=...)` requires
an active owner and accepts `requests_per_minute` from 1 to 600, `requests_per_day` from 1 to
100,000 and `files_per_hour` from 1 to 300. It returns `KeyInfo` and records `key.limits` in the
same transaction. Suspended holders' keys are eligible; revoked or expired keys are refused.

`admission.cleanup_refused(connection, request_id=...)` deletes refusals decided more than
90 days ago and returns their count. Each removed request has one `request.cleanup` audit event
with that request as target and the person's own identifier as actor, in the same transaction.
Expired subject waits are removed in that transaction too. A person still refused with no remaining request, key or
invite use is erased through `delete_account`, with their own identifier as audit actor. Other
history preserves the person. Audit failure rolls the deletion and erasure back together.
The hourly snapshot worker calls this in its own short serving transaction, separate from
rate-window pruning; any exception in either cleanup is logged by type only and leaves
the other maintenance and refresh running.
The serving role can delete requests, but a database trigger permits only refusals older than
90 days. It cannot delete other request states or recent refusals.

`rates.count_and_check(connection, key_id, kind, now=aware_datetime)` atomically increments
one fixed UTC window and returns count, limit, allowed and reset time. Kinds are `minute`,
`day` and `files_hour`, with per-key defaults 60, 10,000 and 30 respectively. Every attempt
counts, including denied attempts. Call it for each applicable window in a transaction that
commits the counters even on a denied request. It assumes the key has already been verified.
`rates.prune_windows(connection, before=aware_datetime)` removes expired counters; schedule
that maintenance separately. Counts are shared across service processes and survive restarts.

Run against a disposable server with a test administrator allowed to create databases and
roles (each test creates and removes its own database and migration/serving roles):

```bash
OFL_CRUZEIRO_TEST_DATABASE_URL='postgresql://postgres@localhost/cruzeiro_test' \
  .venv/bin/python -m pytest -q tests/cruzeiro
OFL_CRUZEIRO_TEST_DATABASE_URL='postgresql://postgres@localhost/cruzeiro_test' \
  .venv/bin/python tools/cruzeiro_mutations.py
# Optional: select only personal-list guards with --match "saved items".
```

The `cruzeiro` CI job supplies PostgreSQL 17, runs the public-function and HTTP integration tests
and removes individual security guarantees to prove the corresponding tests fail. The mutation
command covers token verification, admission, database backstops, keys and the public API in
disposable source copies, with two CPU cores and a 2 GiB address-space cap. A guarantee enforced
by both the service and a database trigger is removed from both layers in the same mutation.
Use `--match TEXT` to select mutation names and baseline their test files; without it the
baseline and mutations cover all Cruzeiro guards. Only a failed behavioral test counts as
a kill; collection errors and skips fail the gate. The unmutated baseline may take up to 360 s (twice the slowest green CI run, `BASELINE_TIMEOUT_SECONDS`); each mutant run keeps 60 s.
Admission tests include separate-connection races, observable lock waits, audit rollback and
upgrades from existing 001/002 and 004 accounts and keys. Personal-list tests cover ownership,
parallel limits, catalog visibility, database constraints, grants and account erasure.

### Weekly API key usage

Migration `007_key_daily_usage.sql` stores one row per key and UTC day. It counts HTTP
requests authenticated by a valid key under `/api/v1/` or `POST /mcp`, including quota
denials. Errors are HTTP 4xx and 5xx responses. MCP replies with HTTP 200 count as requests
even if the JSON-RPC payload reports an error. The three families cover API data, table
downloads and MCP. Each request also increments one kind. The snapshot catalog maps
series and tables to `juros`, `inflação`, `câmbio`, `Tesouro`, `ações` or `outras`.
`outras` includes public accounts, mixed datasets without a single subject, and
unknown IDs. Status, catalog lookups and requests rejected before a data handler
runs count as `catálogo`. The row contains only the public key ID, UTC date and
counters. Series and table IDs, query strings, MCP arguments and IP addresses
are never stored in the usage table.

Run `ofl cruzeiro-usage --weeks 4` with `OFL_CRUZEIRO_DATABASE_URL` set to the migration
owner's connection. The CLI follows the existing migration command's access pattern.
It prints the current and preceding ISO weeks (Monday–Sunday UTC) with days used,
requests, families, errors and request totals by kind per key. Weeks with zero
requests have no row. The current week can be partial. The `--weeks` option
accepts 1 through 8.

Run `ofl cruzeiro-usage --weeks 1 --prune` daily with the migration owner credentials to
retain 56 UTC dates including today. Eight weeks cover the four-week pilot and allow
time to review it. The serving role can increment counters through the write function.
Reading and pruning require the database owner's privileges.

---

## Repo map

```
ofl/                          # the package
  cli.py                      # `ofl ingest | silver | gold | registry`
  config.py                   # pydantic-settings, env-driven
  cruzeiro/                   # public-service database, API keys, audit and rate windows
  registry.py                 # typed loader for sources/registry.yml
  platform/                   # spark session, MinIO/Delta IO, logging, metrics, lineage
  ingestion/                  # 10 Polars extractors + bronze landing
  transform/spark/            # silver: conform MERGEs, dimensions, window KPIs, OPTIMIZE/VACUUM
  transform/gold/             # 10 DuckDB SQL marts + runner
  streaming/                  # Spark Structured Streaming lane: producer, bronze, event-time silver, NRT mart
  quality/                    # Pandera contracts
sources/registry.yml          # single source of truth — drives ingestion, DAGs, dims, catalog
orchestration/airflow/dags/   # Asset DAGs generated from the registry + failure-alert callback
docker/                       # :slim and :spark offline images (see docker/README.md)
docs/                         # architecture/redesign.md · STREAMING.md · DASHBOARD_HANDOFF.md · GOLD_EXPORT.md
tools/                        # gold export + the streaming idempotence harness
tests/                        # pytest suite
notebooks/                    # exploratory analysis
```

Also in the repo: [`GUIA_ACESSO_FERRAMENTAS.md`](GUIA_ACESSO_FERRAMENTAS.md) (pt-BR) — a **generic**
runbook for reaching every service on the cluster: Airflow, MinIO, OpenMetadata,
Grafana/Prometheus/Loki, the event bus, PostgreSQL, Sealed Secrets, Flux CD. It carries placeholders
and the `kubectl` command that reads each credential from its `Secret` — never an external
hostname, a private-range IP, or a credential value. The only addresses it prints are in-cluster
service DNS names (`service.namespace.svc.cluster.local`), which are chart defaults and resolve
nowhere outside the cluster.

---

## Operations & reliability

The parts that make this behave like a system rather than a set of scripts:

- **Idempotency everywhere.** Every silver table is a Delta `MERGE` on its natural key, with
  latest-ingestion dedup upstream. COTAHIST resolves each OHLCV field to its latest known
  nonnull value within bronze and preserves known silver fields when a new field is null;
  nonnull corrections still replace earlier values, and never-known fields remain null.
  Other price providers retain their existing update policy. Daily international reserves
  replace obsolete dates only from a nonempty SGS 13621 bronze snapshot carrying complete
  ingestion provenance, whose newest load has the row count it announced. A day that bronze keeps
  from an older complete load stays in silver too. Missing, legacy or incomplete reserves
  bronze is skipped, preserving silver until a full ingest succeeds. Reserves ingestion requires
  a nonempty response for every SGS window through the configured `start_date`; a 200 empty list
  or 404 in any window fails before overwriting bronze. This conservative rule also rejects an
  empty window before the source's inception: the configured floor must have supported history,
  and absence of data never proves that a destructive replacement is complete. Re-running any lane — or the whole `ofl_backfill` — converges to
  the same state.
- **Data contracts at the door.** Pandera validates every bronze write; a violation fails that
  series only, records a DQ metric, and withholds its asset so silver never sees bad data.
- **A stored day is never lost to a shorter answer.** Most collectors ask for the whole history. The days
  that came replace the stored ones, and a stored day that did not come stays, with its own `ingested_at` and
  `load_id`. A complete day also stays when the source sends it again without its main value, such as the
  close of a fund; a complete revision replaces it. A day counts per fund, per bond and maturity, or per
  Copom meeting, so one fund missing from an answer loses nothing either. An empty answer writes nothing.
  Everything happens in one Delta commit. The B3 instrument register, which is a snapshot, and a Demab rebuild
  with `from_month` still replace the table.
  - *An incomplete day is not kept.* A complete day that disappears is a loss to be reported, while a day stored
    without its main value that the source takes back was only sent too early, so it leaves the table with the
    log line `days_taken_back` and is not counted. While the source still sends it, it stays as sent, until a complete answer replaces it. The main value of each fact is in
    `DAY_RULES_BY_FACT` (`ofl/ingestion/stored_days.py`).
  - *The alert.* `ofl_stored_days_not_sent` counts the complete stored days that the last answer lacked or brought
    incomplete, one per fund, bond or meeting, with `ofl_stored_days_not_sent_first_timestamp_seconds` and
    `..._last_timestamp_seconds` beside it. The task stays green. The alert service needs the rule
    `max by (series) (ofl_stored_days_not_sent) > 0`. The alert clears by itself when the source sends the days
    complete, and the log line `stored_days_not_sent` names the newest 20. A fund taken out of the registry keeps
    its days and is not counted.
  - *Taking a day out on purpose.* List it in [`sources/withdrawn_days.yml`](sources/withdrawn_days.yml) with the
    reason. The next collection that brings data takes it out of bronze, and it raises no alert. Every
    landing reads the file, so an invalid entry, such as an unknown series, stops them all until it is corrected. The
    log line `withdrawn_days_still_sent` tells of a listed day that the source still sends, which stays stored, and
    `withdrawn_symbols_unknown` of a symbol that the series does not have. A series that only appends is not
    changed, and neither is a day older than the years that a series asks for: delete such a day by hand. Silver merges and never deletes a day, except for the reserves, so a withdrawn day must also be deleted from the silver table. Gold
    follows silver on its next build.
- **Post-build checks at the other end.** Each gold mart's `checks/*.sql` run against the freshly
  computed result *before* it overwrites the published table — plain SELECTs returning violating
  rows, in the same DuckDB connection that built the mart. They assert what fixture tests can't:
  the monthly panel is a dense month grid (a single missing month silently corrupts every
  12-month `ROWS BETWEEN 11 PRECEDING` window), every DI curve point lies between its bracketing
  legs, and the published 12-month IPCA compounding is reconciled to 1e-9 against an independent
  recomputation (calendar-interval `product()` vs the mart's row-window `exp/sum/ln`). A
  violation fails the gold task and pushes the same DQ metrics the bronze gate does. The marts in
  `SELF_WITHHELD_MARTS` (today `mart_copom_decisions`) are the exception: a violation holds back only
  that mart, whose last good version stays, and the rest of the run and the publication go on. The
  metrics of a mart clear on its next build that passes.
- **Per-series observability.** Ingest pods push `ofl_series_last_success_timestamp_seconds` (the
  latest landed *data* date, not wall-clock) with `ofl_series_freshness_limit_seconds` (how old it
  may be: `freshness_sla` of the series, or the budget of its frequency in `ofl/registry.py`, the same number the public catalog gives as `freshness_limit_days`; a series on a planned pause of its source
  gets the time to the end of its `expected_back_by` day), plus DQ
  and failure gauges, keyed by
  `{series, source, domain, cadence}` — the same series key joins Prometheus, OpenMetadata and the
  OpenLineage job name. Alerts fire per series, only after retries are exhausted.
- **A series that never runs.** A collection that does not start pushes nothing, so no gauge of its own can
  tell of it. The DAG `ofl_expected_series` therefore runs `ofl expected-series` once a day, at 22:20 in
  São Paulo, outside the ingest pool. It replaces the list `ofl_series_expected`, with one line per active
  series, in the Pushgateway group
  `job="ofl_registry"`. A paused or planned series is not in it. A failed push, or a registry without active
  series, fails the task and leaves the last list in place. Every run that ends without failing pushes
  `ofl_ingest_finished_timestamp_seconds`, even when it brought no data, and a failed run pushes its failure. So
  a group without any push means that nothing ran. The alert service needs two rules, and Prometheus must scrape
  the Pushgateway with `honor_labels: true`:
  - *No push for 26 hours*, a day plus two hours for the queue:
    `(time() - max by (series) (push_time_seconds{job="ofl_ingest"}) > 26 * 3600) and on (series) ofl_series_expected`.
  - *Never pushed*: `ofl_series_expected unless on (series) push_time_seconds{job="ofl_ingest"}`, held for 26 hours
    (`for: 26h`), because a new series is on the list before its first collection.

  Both are silent while the list itself is missing; `absent(ofl_series_expected)` tells of that. A B3 series held
  back because an earlier one failed did not run, so it counts as silent too. A run that ends
  without data is not a silent series here: the freshness limit and the missing trading days cover it.

  After a release later than 22:20 that retires a series, run `ofl_expected_series` by hand, with no collection
  running. Otherwise the series stays on the list until the next evening, and the first rule raises a false alert.
- **Resilient extractors.** The BACEN SGS lane walks the API's forced 10-year windows and dedups the
  overlap; the B3 portal lane retries its two-step token handshake, logs why a day brought no data
  (`no_file`, `empty_answer`, `unreadable_file`, `no_answer`) and goes on with the others. A refusal by B3
  (HTTP 401, 403 or 429) stops the run, which fails after storing the days that arrived. The yearly price
  files treat a web page sent instead of a ZIP as a refusal too, and store nothing unless every file that is due arrived;
  timeouts, server errors and damaged ZIPs are tried 3 times.
- **Missing trading days.** After each run, the days `b3_deriv_quotes` stored since its `history_from` are
  compared with B3's trading days (`ofl/b3_trading_days.py`), and each must have DI1, DAP and CPM. The gauge
  `ofl_missing_trading_days` counts what lacks, with the first and last dates beside it as
  `ofl_missing_trading_days_first_timestamp_seconds` and `..._last_timestamp_seconds`. The alert service needs
  the rule `max by (series) (ofl_missing_trading_days) > 0`. All open gaps of a series share that one alert,
  which clears by itself once every missing day is stored or listed as absent at B3. A gap that grows while an
  older one is open needs one more notice: the sender decides it, by keeping the largest count already
  announced. The task stays green. A day is due only
  after the next session has ended, because B3 does not say when its files come out. Nothing is loaded again
  by itself: the log line `b3_missing_days` gives the command, such as
  `OFL_B3_WINDOW=2026-10-19..2026-12-02 ofl ingest --series b3_deriv_quotes`. A day that B3's own file lacks
  goes in `sources/b3_known_absences.yml`, with the reason. `b3_oi` is checked for whole days only.
- **Delta housekeeping.** A `maintain()` routine compacts and `ZORDER`s the conformed fact by
  `(series_id, date)` and `VACUUM`s old files — implemented and callable, not yet on a schedule,
  because at this scale it isn't earning its run time.
- **Right-sized for one node.** Pods request 256Mi and burst to their limits; the silver Spark pod
  gets a 4g driver heap because the largest fact (`fact_derivatives_quote`) is re-merged in full
  each run and OOMs on pyspark's 1g default. No row count is quoted for it anywhere in this repo:
  it moves with every backfill, and an unmeasured number in a comment is worse than none — see
  [ADR-0001](docs/adr/0001-no-dbt-sdp-or-sqlmesh-in-the-mart-layer.md) for the query that reports
  the current value.

---

## Streaming lane

The batch lanes run on a schedule over closed periods. This lane runs **continuously over a live
market feed**, so the platform tells a **batch + streaming (Lambda/Kappa)** story rather than a
batch-only one — same storage format (Delta), same medallion layers, same lineage columns, a
different clock. Code lives in [`ofl/streaming/`](ofl/streaming/); the full write-up is
[`docs/STREAMING.md`](docs/STREAMING.md).

```
 public trade WS      ofl stream-produce      ofl stream-bronze       ofl stream-silver
 <symbol>@trade  ───► _landing/*.jsonl  ───►  bronze/trades/    ───►  silver/fact_trade_ohlc_1m/
 (free, no auth)                              bronze/trades_dead_letter/        │
                                        _checkpoints/bronze_trades/             ▼
                                        _checkpoints/silver_ohlc_1m/     NRT DuckDB mart
```

```bash
uv sync --extra spark --extra streaming
uv run ofl stream-produce --symbols btcusdt,ethusdt --max-seconds 170
uv run ofl stream-bronze  --available-now      # landing → bronze Delta
uv run ofl stream-silver  --available-now      # bronze → 1-min event-time OHLC bars
uv run ofl stream-mart                         # bars → served near-real-time mart
```

The parts that are the actual engineering, not the demo:

- **Event-time, not processing-time.** 1-minute OHLC windows keyed on the exchange's trade
  timestamp with an explicit watermark, so late and out-of-order arrivals land in the bar they
  belong to instead of the bar that happened to be open.
- **Idempotent by checkpoint *and* by Delta transaction.** Offsets and commits live in per-query
  checkpoint directories, and each `foreachBatch` Delta write carries `txnAppId`/`txnVersion`, so a
  batch replayed after a mid-write crash is recognised by the Delta log and skipped instead of
  double-written. [`tools/streaming_idempotence.py`](tools/streaming_idempotence.py) runs two
  `Trigger.AvailableNow` passes in separate processes and compares counts, so this is a *measured*
  claim rather than an asserted one.
- **`Trigger.AvailableNow`, so the lane costs ~nothing.** The expensive thing about streaming is a
  cluster left on, not Spark. Each run drains what has arrived and exits, which makes the whole
  lane cron-shaped and free to operate.
- **Never schema-inferred.** The wire format is pinned as DDL in
  [`ofl/streaming/schema.py`](ofl/streaming/schema.py). Reading with the *text* source and applying
  `from_json` ourselves turns a malformed record into **a row we can route** — rejects go to
  `bronze/trades_dead_letter` verbatim with a `reason`, replayable once the cause is understood,
  instead of failing the task or vanishing.
- **Bounded by design.** Producer and Spark jobs both terminate on explicit caps, and each stage is
  decoupled from the next by durable storage, so nothing has to be alive for anything else to run.

---

## Roadmap

The **streaming lane** has shipped — see [Streaming lane](#streaming-lane) above. What is left:

- **Streaming: promote the cron tier to *live*.** The lane runs `Trigger.AvailableNow` end to end
  today; making the scheduled tier durable needs an always-on object store for Delta +
  checkpoints between ephemeral runs. Provisioning that bucket is human-gated and deliberately
  not automated — see [`docs/STREAMING.md`](docs/STREAMING.md) §Roadmap.
- **Streaming: converge on the batch star schema.** The lane keeps its own
  `silver/fact_trade_ohlc_1m` rather than merging into `fact_security_price`; unifying the two
  grains is the remaining Lambda/Kappa step.
- **RAG project over the gold marts** — a retrieval layer answering natural-language questions about
  Brazilian macro directly from `fact_observation` + `dim_series` + the marts, using the registry as
  the semantic dictionary.
- **BI dashboard** — a front end over the gold marts; the contract it builds against is already
  written up in [`docs/DASHBOARD_HANDOFF.md`](docs/DASHBOARD_HANDOFF.md).
- **ANBIMA production data** — keep the series paused until production Feed API access is
  available and collection is explicitly enabled.
- **Screenshots** — the Airflow asset graph, a gold mart preview and the per-series Grafana
  panel, captured from the running cluster.

---

## Author, license & data sources

Built by **Rodrigo Monteiro Pereira** as a portfolio-grade data platform.

The code in this repository is released under the **MIT License** — see [`LICENSE`](LICENSE).

All data comes from public APIs and files published by BACEN, IBGE, IPEA, Tesouro Nacional, ANBIMA,
B3 and Yahoo Finance — each remains subject to its own terms of use, which the MIT license on this
code does not extend to. Nothing here is investment advice.

Reusing the data:

- **Open Database License (ODbL).** Banco Central and Tesouro Transparente declare the
  [ODbL](https://opendatacommons.org/licenses/odbl/1-0/) for 23 of the collected series. Credit the source,
  and if you publicly use a database made from this data, offer it under the same licence.
- **No confirmed licence.** For the other series, including IPCA, IGP-M and CDI, no open licence was
  confirmed. Credit the source and check its terms before you republish them.

Every public API answer, the MCP server and the published catalog carry the terms of each series in
`attribution` (`name`, `url`, `license`, `license_url`, `condition`). Tables list one entry per set of
terms. CSV and Parquet replies link to the public catalog of the same snapshot, without requiring a key;
the `Link` titles name each input series, source and reuse condition, and its licence when declared.
Published Parquet files also embed a JSON `attribution` map keyed by input series in their key/value metadata;
each table and observations manifest entry carries the same map. Older snapshots without these fields remain readable.
`ofl/attribution.py` holds the terms; a new central bank series claims the ODbL only after it is added there.

A aplicação web pública usa `CRUZEIRO_PUBLIC_ORIGIN` para mostrar os endereços de API e MCP (por exemplo, `https://cruzeiro.example.org`). Sem essa variável, mostra “endereço ainda não configurado”. `SNAPSHOT_URL` indica apenas a origem dos dados e não substitui o endereço público.

A página `/conectar` também traz exemplos prontos com esse endereço: uma função do Google Planilhas e uma consulta do Excel (Power Query) para Selic, IPCA e um título do Tesouro, e a configuração do MCP para o Claude Code e o Claude Desktop. Os textos ficam em `web/cruzeiro/domain/connect-examples.ts`. A chave vai sempre no cabeçalho `Authorization`, nunca no endereço, e os exemplos de planilha repetem o crédito da fonte (`attribution`).

A seção pública de renda fixa (`/renda-fixa` e `/renda-fixa/<bond>`) mostra curva de juros, cotações e fluxos de vendas/recompras do Tesouro Direto, com crédito Tesouro Transparente / ODbL. O mart completo `mart_yield_curve` continua privado; o publicador libera somente sua fatia `tesouro_direto`, com colunas fixas, como `mart_equity_daily`. A lista exclui títulos vencidos e mantém seus históricos acessíveis. Veja o [guia web](web/README.md) para os endereços, filtros, cache e estados de ausência de dados.

Cruzeiro uses responsive CSS for the shell and public page layouts, so phone navigation and content geometry are available on the first paint, before JavaScript hydration. Series actions mount once and move through CSS grid ordering, preserving follow state across the 900px breakpoint. Repeated selectors coordinate portals by instance identity; catalog phone and desktop pages clamp the original requested page independently.

Comparação visual local das telas públicas: [instruções de teste](web/cruzeiro/test-support/README.md). O snapshot de comparação nunca deve ser publicado ou usado em produção.

Cruzeiro serve Manrope e Geist Mono em WOFF2 com subconjuntos latinos e carrega antecipadamente só Manrope. As [instruções do frontend](web/README.md) mostram como regenerar os arquivos e testar os caracteres nas telas públicas.

## Documents lane: manager letters

Separate from the series pipeline: an archive of the letters and management reports that
Brazilian asset managers publish on their own sites. `sources/letters.yml` lists the
managers and how each one publishes; `ofl letters collect` lists what is there, keeps what
looks like a letter, and stores each PDF once (keyed by content hash) with a manifest per
manager, so a second run only fetches what is new. A run downloads at most 20 new letters per
manager and leaves the rest for the next one, counted as `deferred`; `--limit N` changes that number.
`ofl letters coverage` reports what the
archive holds. A letter's title is the link text on the listing page, except when that
text is a generic button ("Mais informações", "Leia aqui", "PDF"): then the PDF's file name
becomes the title. On a listing page that groups letters under year headings ("2026",
"2025"), the collector also records the year each link sits under; tabbed pages, where
the headings do not section the links, give no year. The research catalog applies these
rules when it syncs letters: generic titles are replaced, and a title that names a month
without its year ("Jun", "Carta Mensal Julho") gets the year from the file name, the
listing page, the upload date or the letter's first page, in that order. No year is
guessed when none of them states it. When a manager's letters name more than one fund,
each title starts with its fund ("Alfa FIA - Dezembro 2024"), taken from the link text,
the file name, the manifest or the letter's first page, and never guessed. Letters stored
before are retitled by the next
`ofl research sync --kind letters` (see `docs/research/WORKBENCH.md`). The collector
identifies itself, obeys `robots.txt` and waits between
requests; sites behind bot challenges are not collected. The files go to a private bucket
(`DOCUMENTS_BUCKET`, default `documents`) and are not redistributed: most letters carry a
notice against it. Background: `docs/research/fund-letters-sources.md`.

## Documents lane: news

Same archive, second source: `sources/news.yml` lists feeds from public bodies (BCB, IBGE,
IPEA, CVM, Fazenda, Agência Brasil) and from news outlets, each with a tier that decides
how much is kept. Public bodies and outlets that publish full text in their own feed
without a clause against automated collection are kept whole. Outlets whose terms forbid
automated collection or AI use are kept as headline, link, date and a 300-character
summary; the body is dropped even when the feed carries it. Reuters is not collected.
`ofl news collect` adds only items not seen before. Background: `docs/research/news-sources.md`.

## Versões

Cada push na branch `main` cria sozinho uma tag SemVer `vX.Y.Z` e uma Release no GitHub com as notas geradas (workflow `.github/workflows/version.yml`).

- Sem tags anteriores, a primeira versão é `v0.1.0`. Com tags, a contagem continua da maior `vX.Y.Z`.
- O incremento vem das mensagens dos commits desde a última tag. Commits `feat:` sobem a versão minor, `tipo!:` ou `BREAKING CHANGE:` sobem a major, e qualquer outra mensagem sobe a patch.
- Para forçar minor ou major sem seguir Conventional Commits, escreva `[minor]` ou `[major]` na mensagem de algum commit do push.
- O workflow só cria a tag e a Release. Não altera arquivos de versão do projeto.

Treasury flow chart end labels follow the last published observation when the quote window extends beyond it. Other charts retain their right-margin labels.
