# OFL Lakehouse — Dashboard Handoff

**Audience:** an agent (or engineer) building a BI dashboard on top of the
Open-Finance-LakeHouse. This is everything you need to **connect, query, and know
what's in the data** — without reading the pipeline source.

> TL;DR — The data is **Delta tables in MinIO** (S3-compatible), bucket
> **`lakehouse`**. The dashboard should read the **`gold/` marts** (ready-to-plot)
> and the **`silver/` star schema** (for custom cuts). Query them with **DuckDB**
> (`delta_scan`) or **Polars** (`read_delta`). Credentials come from the k8s
> secret `minio-creds` — they are **not** in this doc.

---

## 1. Architecture in one paragraph

Medallion lakehouse, engine-per-lane: **Polars** extracts public financial/macro
APIs → **bronze** (one Delta table per series); **Spark** conforms bronze →
**silver** star schema (idempotent Delta MERGE); **DuckDB** builds **gold** marts
from silver. Everything is driven by a metadata registry (`sources/registry.yml`,
51 series). All three layers are **Delta Lake** tables in MinIO. A dashboard only
needs the **silver** and **gold** layers.

```
public APIs ──Polars──▶ bronze/ ──Spark MERGE──▶ silver/ (star schema) ──DuckDB──▶ gold/ (marts)
                         (per series)              fact_* + dim_*                    mart_*
```

---

## 2. How to connect (ACCESS)

| Thing | Value |
|---|---|
| Object store | MinIO (S3-compatible) |
| **In-cluster endpoint** | `http://minio.minio.svc.cluster.local:9000` |
| Bucket | `lakehouse` |
| Table format | Delta Lake (delta-rs / Spark-written) |
| Region | `us-east-1` (nominal; MinIO ignores it) |
| URL style | **path** (required for MinIO) |
| TLS | none in-cluster (`USE_SSL false`) |
| **Credentials** | k8s secret **`minio-creds`** (namespace `default`), keys `MINIO_USER` / `MINIO_PASSWORD` |

**Getting credentials (do NOT hardcode):**
- If the dashboard runs **in-cluster** (recommended), mount the secret:
  `envFrom: [{ secretRef: { name: minio-creds } }]` → gives `MINIO_USER` /
  `MINIO_PASSWORD` as env. Also set `MINIO_ENDPOINT=http://minio.minio.svc.cluster.local:9000`.
- If running **outside the cluster**, you must expose MinIO (NodePort / ingress /
  `kubectl port-forward svc/minio -n minio 9000:9000`) and read the creds with
  `kubectl get secret minio-creds -n default -o jsonpath='{.data.MINIO_USER}' | base64 -d`
  (likewise `MINIO_PASSWORD`). The creds also live in OpenBao if a shared path is set.

### DuckDB — the one gotcha that matters

DuckDB's `delta_scan` reads S3 creds from the **secret manager** (`CREATE SECRET`),
**not** from the legacy `SET s3_*` session variables. Without the secret it falls
through to the AWS default chain and **hangs on the EC2 metadata endpoint**
(169.254.169.254) inside the cluster. Always register the secret:

```python
import os, duckdb

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs; INSTALL delta; LOAD delta;")
con.execute(f"""
    CREATE OR REPLACE SECRET minio (
        TYPE S3,
        KEY_ID  '{os.environ["MINIO_USER"]}',
        SECRET  '{os.environ["MINIO_PASSWORD"]}',
        ENDPOINT 'minio.minio.svc.cluster.local:9000',   -- host:port, NO scheme
        URL_STYLE 'path',
        USE_SSL  false,
        REGION   'us-east-1'
    )""")

# Ready-to-plot mart:
df = con.execute(
    "SELECT * FROM delta_scan('s3://lakehouse/gold/mart_macro_dashboard')"
).df()
```

> Shortcut: the `ofl` package already encapsulates this. If you `pip install` it
> (or run inside the `ghcr.io/rmonteiro-pereira/open-finance-lakehouse:slim`
> image), call `from ofl.transform.gold.runner import configure_minio; configure_minio(con)`
> and skip the boilerplate. It reads `MINIO_ENDPOINT/MINIO_USER/MINIO_PASSWORD` from env.

### Polars (alternative)

```python
import polars as pl
opts = {
    "AWS_ENDPOINT_URL": "http://minio.minio.svc.cluster.local:9000",
    "AWS_ACCESS_KEY_ID": MINIO_USER,
    "AWS_SECRET_ACCESS_KEY": MINIO_PASSWORD,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
}
df = pl.read_delta("s3://lakehouse/gold/mart_equity_daily", storage_options=opts)
```

---

## 3. Layout & a ⚠️ warning about legacy orphans

```
s3://lakehouse/
  bronze/<fact>/<series_key>      # raw-but-typed, one Delta table per series
  silver/<table>                  # conformed star schema  <-- build dashboards here
  gold/<mart>                     # BI-ready marts          <-- and here
```

⚠️ **The `lakehouse` bucket also contains LEGACY prefixes** from the old (Kedro)
pipeline that predates the current design: e.g. `bronze/bacen_selic`,
`bronze/yahoo_finance`, `gold/selic_kpis`, `gold/*_kpis`, `gold/focus_pib`. **Ignore
these.** The **current** layout is the one documented below: `silver/fact_*`,
`silver/dim_*`, `gold/mart_*`. If a name isn't in sections 4–5, it's legacy — don't use it.

---

## 4. Silver star schema (`s3://lakehouse/silver/<table>`)

Build custom views from these. Grain and columns:

### `fact_observation` — single-value time series (most macro series)
`series_id STRING, date DATE, value DOUBLE, source STRING, ingested_at TIMESTAMP, load_id STRING`
- Grain: one row per `(series_id, date)`. `source` = handler. Partitioned by `source`.
- Join `dim_series` on `series_id` for human names / domain / unit.

### `fact_treasury` — government bond prices & yields (Tesouro Direto + ANBIMA TPF)
`bond STRING, maturity DATE, date DATE, buy_rate DOUBLE, sell_rate DOUBLE, buy_price DOUBLE, sell_price DOUBLE, source STRING, ingested_at TIMESTAMP, load_id STRING`
- Grain: `(bond, maturity, date)`. `sell_rate` is the reference/indicative yield (use this for curves).

### `fact_treasury_flow` — Tesouro Direto buybacks and sales
`bond_type STRING, maturity DATE, date DATE, bond_family STRING, bond_key STRING, flow STRING, quantity DOUBLE, value DOUBLE, unit_price DOUBLE, source STRING, ingested_at TIMESTAMP, load_id STRING`
- Grain: `(bond_key, date, flow)`, `flow` is `buyback` or `sale`. `unit_price` is the sale price weighted by quantity and null for buybacks. No investor-level field is kept.

### `fact_bond_trade` — secondary-market trades of federal bonds (BCB Demab, private)
`date DATE, acronym STRING, bond_family STRING, selic_code STRING, isin STRING, issue_date DATE, maturity DATE, bond_key STRING, trades BIGINT, quantity BIGINT, value DOUBLE, value_is_derived BOOLEAN, price_min/avg/max/backing DOUBLE, par_value DOUBLE, rate_min/avg/max DOUBLE, brokered_trades BIGINT, brokered_quantity BIGINT, source, ingested_at, load_id`
- Grain: `(selic_code, maturity, date)`; `isin` is blank on some rows. Rates are null where the source leaves them blank. `value` is derived (quantity x `price_avg`) when `value_is_derived`.

### `fact_copom_expectation` — Selic expected after each Copom meeting (Focus survey)
`date DATE, meeting STRING, median DOUBLE, minimum DOUBLE, maximum DOUBLE, mean DOUBLE, std_dev DOUBLE, respondents BIGINT, published_date DATE, source STRING, ingested_at TIMESTAMP, load_id STRING`
- Grain: `(date, meeting)`. `date` is the survey day and `meeting` the survey's name for the meeting, `R1/2027` for the first of 2027 (same name in `mart_copom_decisions`). `published_date` is the scheduled publication date, the first business day of the week after the survey; it is not read from the source. Use only surveys with `published_date` up to day X to show day X. The values are the latest revision, so a revised one may differ from what was public that day. `mart_copom_survey` is the open file with these forecasts.

### `fact_security_price` — daily OHLCV (equities, ETFs, indices, FX, commodities)
`symbol STRING, date DATE, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE, source STRING, ingested_at TIMESTAMP, load_id STRING`
- Grain: `(symbol, date)`. Sources: `yahoo` (global + BR ETFs/commodities/FX), `b3` (Ibovespa index), `b3_cotahist` (official B3 cash-market equities).

### `fact_open_interest` — daily B3 derivatives open interest (per contract)
`symbol STRING, date DATE, asset STRING, expiration_code STRING, segment STRING, isin STRING, open_interest DOUBLE, open_interest_var DOUBLE, source STRING, ingested_at TIMESTAMP, load_id STRING`
- Grain: `(symbol, date)`. `asset` is the underlying (DI1, DOL, IND, WIN, WDO, agro…); `expiration_code` the maturity code (e.g. `F27`). Futures segments only (`FINANCIAL` + `AGRIBUSINESS`).

### `fact_derivatives_quote` — daily B3 derivatives prices + settlement
`symbol STRING, date DATE, segment STRING, isin STRING, min_price DOUBLE, max_price DOUBLE, avg_price DOUBLE, last_price DOUBLE, oscillation_pct DOUBLE, settlement_price DOUBLE, settlement_rate DOUBLE, ref_price DOUBLE, trades DOUBLE, contracts DOUBLE, notional DOUBLE, source STRING, ingested_at TIMESTAMP, load_id STRING`
- Grain: `(symbol, date)`. `settlement_rate` is the daily ajuste rate (e.g. DI in % p.a.); `settlement_price` the ajuste PU. `contracts` = volume, `notional` = financial volume (R$).

### `dim_instrument` — B3 instrument registry (latest snapshot, the contract dimension)
`symbol STRING, asset STRING, asset_desc STRING, segment STRING, market STRING, security_category STRING, expiration_date DATE, expiration_code STRING, isin STRING, cfi_code STRING, option_type STRING, contract_multiplier DOUBLE, round_lot DOUBLE, trading_ccy STRING, strike DOUBLE, option_style STRING, underlying STRING, date DATE, source STRING, ingested_at TIMESTAMP`
- Grain: `symbol` (latest day). Join to the derivatives facts on `symbol` for maturity, multiplier, strike, ISIN. Full-universe (all segments), but only the contracts listed on the snapshot day: one that expired before or was listed later is absent. The gold marts then compute the expiry of a DI1 contract from its code; other contracts have no maturity.

### `dim_series` — business metadata for every series (the catalog as a table)
`series_id STRING, name STRING, domain STRING, source STRING, category STRING, unit STRING, frequency STRING, fact STRING`

### `dim_date` — calendar (1980–2035)
`date DATE, date_key INT, year INT, quarter INT, month INT, day INT, day_of_week INT, is_month_end BOOL`

### `series_metrics` — pre-computed pct-change + rolling stats over `fact_observation`
`series_id STRING, date DATE, value DOUBLE, pct_change DOUBLE, rolling_3_avg DOUBLE, rolling_12_avg DOUBLE, rolling_12_vol DOUBLE`

---

## 5. Gold marts (`s3://lakehouse/gold/<mart>`) — ready to plot

| Mart | Grain | Key columns | What it shows |
|---|---|---|---|
| **mart_macro_dashboard** | month | `month, selic_target, ipca_mom, usd_brl, debt_to_gdp_pct` | Wide monthly macro panel (policy rate, inflation, FX, gross debt/GDP). The natural landing page. |
| **mart_real_interest** | month | `month, selic_target, ipca_accum_12m, real_interest_rate` | Ex-post real interest (Selic deflated by 12m IPCA). |
| **mart_inflation_panel** | month | `month, ipca_mom, ipca15_mom, inpc_mom, igpm_mom, igpm_12m, igpdi_mom, ...` | All inflation indices side by side + 12m accumulation. |
| **mart_fx** | symbol × date | `series_id, date, rate, daily_return_pct, vol_21d, mtd_return_pct` | USD/BRL & EUR/BRL levels, returns, 21d realized vol. |
| **mart_yield_curve** | bond × maturity × date | `date, bond, maturity, years_to_maturity, yield, buy_rate, sell_price, bond_type, bond_key, source` | Treasury yields. |
| **mart_treasury_flow_daily** | bond × date | `date, bond_key, bond_family, bond_type, maturity, sale_quantity, sale_value, sale_unit_price, buyback_quantity, buyback_value` | Tesouro Direto sales to and buybacks from investors, side by side. Open (ODbL). |
| **mart_bond_secondary_daily** | bond × date | `date, bond_key, bond_family, isin, maturity, trades, quantity, value, value_is_derived, price_min, price_avg, price_max, rate_min, rate_avg, rate_max, brokered_trades, brokered_quantity` | Secondary-market trades of federal bonds (BCB Demab). Private until its licence is checked: never published. |
| **mart_equity_daily** | symbol × date | `symbol, date, source, open, high, low, close, volume, daily_return_pct, sma_21, vol_21d, high_52w, low_52w` | Per-security daily analytics for all equities/indices/FX/commodities. |
| **mart_futures_curve** | symbol × date | `date, asset, symbol, expiration_code, maturity, days_to_maturity, segment, last_price, settlement_price, settlement_rate, ref_price, contracts, notional, open_interest, open_interest_var, contract_multiplier, trading_ccy` | Daily futures **term structure** (DI1, DOL, IND, WIN, agro…). Plot `settlement_rate` vs `days_to_maturity` for the DI curve; animate over `date`. |
| **mart_open_interest** | asset × date | `date, asset, segment, total_open_interest, total_open_interest_var, n_contracts` | Daily **open interest** by underlying (crowd positioning), summed across all live maturities. |
| **mart_di_curve_points** | tenor × date | `trade_date, tenor_label, target_tenor_years, curve_point_key, lower_symbol, upper_symbol, lower_tenor_years, upper_tenor_years, lower_rate_pct, upper_rate_pct, di_rate_pct, max_leg_gap_years, both_legs_have_open_interest` | The DI1 strip resampled onto a fixed tenor grid (`6m/1y/2y/3y/5y/10y`) by bracketed linear interpolation — **comparable across dates** (contract symbols roll; grid tenors don't). Never extrapolated: a tenor the strip doesn't straddle has no row. Due for removal once the interest rate curve page is live: use `mart_rate_futures_curve_terms`, which has no 6-month point. |
| **mart_di_curve_slope** | date | `trade_date, rate_6m_pct … rate_10y_pct, n_curve_points, slope_2s10s_pp, slope_1s5s_pp, slope_6m2y_pp, curve_shape` | One row per day: grid rates pivoted wide, standard slopes, and a `normal/flat/inverted` label (±10 bp dead band on the 2s10s). The "is the curve inverted?" tile. Due for removal with `mart_di_curve_points`: a slope is the difference of two rows of `mart_rate_futures_curve_terms`, which has no 6-month point. |
| **mart_copom_decisions** | Copom meeting | `meeting, meeting_date, effective_date, selic_target, previous_target, in_force_since` | Selic target decided at each meeting since 2020. The rate is in force from `effective_date`, never on the meeting day; `in_force_since` is the start of the current level, across meetings that kept it. An open file of the public snapshot. |
| **mart_treasury_curve_terms** | term × date | `trade_date, term_years, term_date, nominal_rate, real_rate, implied_inflation` | Tesouro Direto curves at 1, 2, 3, 4, 5, 7 and 10 years, flat-forward on 252 business days, since 2021-09-13. A term outside a curve keeps its row and date with a null rate. A slope is the difference of two rows. An open file of the public snapshot. |
| **mart_treasury_bond_daily** | bond × date | `trade_date, bond_key, maturity, business_days, rate, drawn_on_curve, implied_inflation, forward_rate, first_quote_date` | Every Tesouro Direto bond since 2021-09-13. `drawn_on_curve` is `nominal`, `real` or null when the bond is not drawn. Bonds without coupons come first and longer ones with coupons extend the curve. `forward_rate` starts at the previous row that has one, or at the trade date. `first_quote_date` covers the source since 2004. Follow a history by `bond_key`, never by maturity. An open file of the public snapshot. |
| **mart_rate_futures_curve_terms** | term × date | `trade_date, term_years, term_date, nominal_rate, real_rate, implied_inflation` | Curves of B3's DI1 (nominal) and DAP (real) at 1, 2, 3, 4, 5, 7 and 10 years, flat-forward on 252 business days. A term outside a curve, or a day without DAP, keeps its row and date with a null rate. A slope is the difference of two rows. Private and not published yet: once released, a site slice for the screen only, never a download, the API or MCP. |
| **mart_rate_futures_daily** | contract × date | `trade_date, symbol, expiry, business_days, rate, contracts_traded, drawn_on_curve, implied_inflation, forward_rate` | Every DI1 and DAP contract with a settlement rate. `drawn_on_curve` is `nominal`, `real` or null when the contract is not drawn that day; to compare days, take the symbols drawn on the chosen day and read their `rate` on the other. `forward_rate` starts at the expiry of the previous row that has one, or at the trade date. Private, as above. |
| **mart_copom_survey** | meeting × survey day | `survey_date, published_date, meeting, meeting_date, median, minimum, maximum, respondents` | Focus: the Selic expected after each Copom meeting, since 2025-11-17. To show day X, take the newest `survey_date` with `published_date <= X`. `meeting_date` is null while no calendar had announced the meeting. An open file of the public snapshot. |
| **mart_copom_meeting_daily** | meeting × date | `trade_date, meeting, meeting_date, di_rate, di_missing, largest_fit_error, cut, keep, hike, total, contracts_traded, chance_missing` | Every Copom meeting ahead on each trade date since 2025-12-19. `di_rate` is an estimate of the Selic after the meeting from DI1, never a quote: label it so. `largest_fit_error` is in basis points and the same on every row of a day. Filter by `trade_date` for one day and by `meeting` for its history. For Focus, join the last survey of `fact_copom_expectation` with `published_date <= trade_date` on `meeting`. A null has its reason beside it. `di_missing`: `calendar_not_published`, `no_usable_contract`, `past_last_contract`, `poor_fit` (a contract missed by more than 3 basis points; the error stays), `target_not_published` (the first two trade dates of a new decision). `chance_missing`: `calendar_not_published`, `no_options`, `no_option_price`. Private: for the screen only, never a download, the API or MCP. |
| **mart_copom_option_prices** | change × meeting × date | `trade_date, meeting, change, price` | Option price, in percent, of each change of the Selic target in basis points; 0 keeps it. As published, so a meeting may not add up to 100. A meeting without prices has no row here. Private, as above. |
| **mart_copom_decision_eve** | meeting | `meeting, trade_date, survey_date, di_rate, di_missing, chance, chance_missing` | The last trade date before each decision since 2025-12-19, with the DI estimate and the option price of what was decided. `di_missing` and `chance_missing` have the same reasons as the daily mart, plus `no_trade_date_before`, and `no_price_for_decision` for the chance. Join `mart_copom_decisions` on `meeting` for the decision, and `fact_copom_expectation` on `meeting` and `date = survey_date` for Focus. Private, as above. |

> Marts are full overwrites each gold run. They're small — safe to load entirely
> into the dashboard process and slice client-side.

---

## 6. Series catalog (51 series)

`domain` → `series_id` (what it is). Query `dim_series` for the live list. All land
in `fact_observation` unless marked **[T]** (fact_treasury), **[S]** (fact_security_price),
**[OI]** (fact_open_interest), **[DQ]** (fact_derivatives_quote), **[CE]** (fact_copom_expectation) or **[I]** (dim_instrument).

- **rates:** `selic` (Selic over, daily), `cdi` (CDI daily), `over` (Selic annualized),
  `selic_meta` (Copom target), `tlp`, `cdi_anual` (CDI annualized base-252), `tr`,
  `poupanca`, `focus_selic_fim_ano` (Focus survey: Selic, end-of-year median),
  `focus_selic_por_reuniao` **[CE]** (Focus survey: Selic per Copom meeting).
- **inflation:** `ipca`, `ipca_15`, `inpc`, `igp_m`, `igp_di`, `igp_10`, `ipc_fipe`,
  `ipca_nucleo_ms`/`_ma`/`_dp`/`_ex3` (IPCA cores), `focus_ipca_12m` (Focus: 12m-ahead IPCA).
- **fx:** `usd_brl` (PTAX sell), `eur_brl`, `usd_brl_compra` (PTAX buy), `focus_cambio_fim_ano`.
- **fiscal:** `divida_pib` (**gross** DBGG %GDP), `dlsp_pib` (**net** DLSP %GDP),
  `ibc_br` (activity index, GDP proxy), `resultado_primario` (R$ mn), `reservas_internacionais`
  (US$ mn), `ipea_nfsp_primario`, `ipea_divida_liquida`, `ipea_pib`.
- **credit:** `credito_total` (R$ mn), `inadimplencia_pf` (household NPL %), `inadimplencia_pj` (firm NPL %).
- **market:** `tesouro_direto` **[T]**, `anbima` **[T]** (secondary-market TPF, sandbox),
  `anbima_ima_b`/`anbima_ima_b5`/`anbima_irf_m` (ANBIMA IMA index levels),
  `b3` **[S]** (Ibovespa index via Yahoo), `ibge` (unemployment %).
- **equities [S]:** `yahoo_etf`, `yahoo_commodity`, `yahoo_currency`, `yahoo_global`
  (S&P/Nasdaq/VIX/US10Y/DXY/Brent/EUR-USD/USD-MXN), `b3_cotahist` (official B3 cash-market OHLCV).
- **derivatives:** `b3_oi` **[OI]** (open interest per futures contract), `b3_deriv_quotes`
  **[DQ]** (futures prices + daily settlement rate). Both from the free B3 public portal
  (`arquivos.b3.com.br`), **futures segments only** (FINANCIAL + AGRIBUSINESS); history from ~Oct 2019.
- **reference:** `b3_instruments` **[I]** (B3 instrument registry → `dim_instrument`).

**Notes / caveats**
- BRL macro series are floored at the **Plano Real (1994-07-01)**; no pre-1994 history.
- ANBIMA series (`anbima*`) run against the **sandbox** → values are *fictitious but
  format-real*. Fine for demos; not real market data.
- `value` units differ by series (percent, R$ million, index, BRL) — always read
  `dim_series.unit`; don't mix units on one axis.
- Annualized rates (`cdi_anual`, `over`) legitimately reach ~173% in 1994-97.
- Derivatives (`fact_open_interest` / `fact_derivatives_quote`) cover **futures only**
  by default (FINANCIAL + AGRIBUSINESS); single-stock equity options are excluded.
  History starts ~**Oct 2019** (the public portal's earliest). Securities lending /
  BTB (`LoanBalance`) is **not** ingested — it's gated to B3's paid Up2Data tier.
- For the DI curve, `fact_derivatives_quote.settlement_rate` (or `mart_futures_curve`)
  is the daily ajuste in **% p.a.**; `last_price` is the last traded rate. Use
  `mart_futures_curve.maturity`: it is `dim_instrument.expiration_date`, or the expiry computed
  from the code for a DI1 contract missing from the register.

---

## 7. Suggested dashboard pages (low effort, high signal)

1. **Macro overview** — `mart_macro_dashboard` (Selic target, IPCA, USD/BRL, debt/GDP) as KPI tiles + lines.
2. **Real interest** — `mart_real_interest` (nominal vs real) + the Focus *ex-ante* read (`focus_selic_fim_ano` − `focus_ipca_12m`).
3. **Inflation** — `mart_inflation_panel` (headline vs cores vs IGP family).
4. **FX** — `mart_fx` (USD/BRL level + 21d vol) with global context from `mart_equity_daily` (DXY, ^TNX).
5. **Yield curve** — `mart_yield_curve` (animate `yield` vs `years_to_maturity` over `date`; color by `bond_type`).
6. **Equities** — `mart_equity_daily` (blue-chip watchlist: close, 21d vol, 52w range).
7. **DI futures curve** — `mart_futures_curve` filtered to `asset='DI1'` (animate `settlement_rate` vs `days_to_maturity` over `date`); pair with `mart_open_interest` for OI by maturity.
8. **Positioning / open interest** — `mart_open_interest` (`total_open_interest` by `asset` over time: DI1, DOL, IND, WIN, agro) as a crowd-positioning panel.

---

## 8. Refresh / ops

The pipeline runs on the cluster via **Airflow 3 DAGs** (`ofl_ingest_<handler>` →
`ofl_silver` → `ofl_gold`, data-aware Assets). Marts refresh automatically when
upstream bronze updates. A dashboard just re-reads the Delta tables — no coupling
to the pipeline. To force a rebuild manually: run the `:slim`/`:spark` images with
`ofl ingest` / `ofl silver` / `ofl gold` (env: `MINIO_*` + the bucket default `lakehouse`).
