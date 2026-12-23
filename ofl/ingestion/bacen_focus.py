"""BACEN Focus / Expectativas de Mercado extractor (Polars).

A second BACEN lane: the weekly market-expectations survey (Focus), served by
the open Olinda OData API (no auth). Each registered ``bacen_focus`` series pins
one indicator + horizon and lands a tidy ``(date, value)`` frame of the survey
*median*, conforming to the same ``fact_observation`` star as the realized SGS
series. This unlocks *ex-ante* reads — e.g. real interest = Selic − expected IPCA.

Two horizon shapes are supported via ``extra``:
- rolling (default): a resource that is already a single forward-looking series
  (``ExpectativasMercadoInflacao12Meses`` / ``...24Meses``) — taken as-is.
- ``horizon: current_year``: an annual resource (``ExpectativasMercadoAnuais``)
  carrying every reference year per survey date; we keep only the row whose
  ``DataReferencia`` equals the survey-date year, collapsing it to one series
  (the "end of current year" expectation).

A series with ``fact: copom_expectation`` reads the Selic expected at each Copom meeting
(``ExpectativasMercadoSelic``) instead. It keeps one row per survey day and meeting with every
statistic the survey gives, because a day has one forecast for each of the next meetings.
"""

from __future__ import annotations

from datetime import date, timedelta
from urllib.parse import quote, urlencode

import polars as pl

from ofl.business_calendar import business_day_on_or_after
from ofl.ingestion.landing import land_bronze
from ofl.platform import http
from ofl.platform.logging import get_logger
from ofl.registry import Series

log = get_logger(__name__)

FOCUS_BASE = "https://olinda.bcb.gov.br/olinda/servico/Expectativas/versao/v1/odata"
_PAGE = 10000  # Olinda caps an OData page at 10k rows
_DAYS_A_WEEK = 7

MEETING_EXPECTATION_COLUMNS = [
    "date",
    "meeting",
    "median",
    "minimum",
    "maximum",
    "mean",
    "std_dev",
    "respondents",
    "published_date",
]


def _odata_filter(extra: dict, since: str | None = None) -> str:
    """Build the ``$filter`` clause pinning one indicator (and survey base), from the ``since`` survey day on."""
    parts = [f"Indicador eq '{extra['indicador']}'"]
    if extra.get("suavizada"):
        parts.append(f"Suavizada eq '{extra['suavizada']}'")
    if extra.get("base_calculo") is not None:
        parts.append(f"baseCalculo eq {int(extra['base_calculo'])}")
    if since:
        parts.append(f"Data ge '{since}'")
    return " and ".join(parts)


def fetch_focus(extra: dict, since: str | None = None, order_by: str = "Data") -> list[dict]:
    """Page through one Focus OData resource for a single indicator.

    ``requests`` percent-encodes the OData params (so non-ASCII indicators like
    ``Câmbio`` are handled). Pages in 10k blocks until a short page ends it.
    ``order_by`` must tell every row apart when a day has several, or a row could move between pages.
    """
    url = f"{FOCUS_BASE}/{extra['resource']}"
    rows: list[dict] = []
    skip = 0
    while True:
        params = {
            "$format": "json",
            "$orderby": order_by,
            "$top": str(_PAGE),
            "$skip": str(skip),
            "$filter": _odata_filter(extra, since),
        }
        # Olinda rejects '+'-encoded spaces in $filter — force %20 via quote_via.
        query = urlencode(params, quote_via=quote)
        resp = http.get(f"{url}?{query}", timeout=90)
        resp.raise_for_status()
        batch = resp.json().get("value", [])
        rows.extend(batch)
        if len(batch) < _PAGE:
            return rows
        skip += _PAGE


def survey_publication_date(survey_day: date) -> date:
    """The day the statistics of ``survey_day`` are scheduled to be published: the first business day of the next week.

    The central bank computes them daily but publishes them once a week, so a view of day X may only use
    surveys whose publication date is X or earlier. The date comes from that schedule, not from the source.
    The values kept are the latest revision, so a revised one may differ from what was public that day.
    """
    next_monday = survey_day + timedelta(days=_DAYS_A_WEEK - survey_day.weekday())
    return business_day_on_or_after(next_monday)


def parse_meeting_expectations(rows: list[dict]) -> pl.DataFrame:
    """Type the answers of ``ExpectativasMercadoSelic``, one row per survey day and Copom meeting."""
    survey_days = [date.fromisoformat(row["Data"]) for row in rows]
    columns = {
        "date": survey_days,
        "meeting": [row["Reuniao"] for row in rows],
        "median": [row["Mediana"] for row in rows],
        "minimum": [row["Minimo"] for row in rows],
        "maximum": [row["Maximo"] for row in rows],
        "mean": [row["Media"] for row in rows],
        "std_dev": [row["DesvioPadrao"] for row in rows],
        "respondents": [row["numeroRespondentes"] for row in rows],
        "published_date": [survey_publication_date(day) for day in survey_days],
    }
    statistics = dict.fromkeys(["median", "minimum", "maximum", "mean", "std_dev"], pl.Float64)
    schema = {"date": pl.Date, "meeting": pl.String, "respondents": pl.Int64} | statistics
    typed = pl.DataFrame(columns, schema_overrides=schema | {"published_date": pl.Date})
    return typed.select(MEETING_EXPECTATION_COLUMNS).sort("date", "meeting")


def _ingest_meeting_expectations(series: Series) -> dict:
    """Land the whole survey from ``start_date`` on.

    The central bank revises days and adds rows late without saying which, so any shorter overlap could miss one.
    A year is about 4,000 rows, less than half of one page, so reading everything again costs one request.
    """
    rows = fetch_focus(series.extra, since=series.start_date, order_by="Data,Reuniao")
    if not rows:
        # The survey is never empty over years, so this is a failure of the source and not an answer.
        raise RuntimeError(f"{series.key}: the survey returned no rows since {series.start_date}")
    expectations = parse_meeting_expectations(rows)
    log.info("focus_meetings_fetched", series=series.key, rows=expectations.height)
    return land_bronze(series, expectations)


def ingest_bacen_focus(series: Series) -> dict:
    e = series.extra
    if not e.get("resource") or not e.get("indicador"):
        raise ValueError(
            f"series '{series.key}' has handler bacen_focus but needs extra.resource + extra.indicador"
        )

    if series.fact == "copom_expectation":
        return _ingest_meeting_expectations(series)

    rows = fetch_focus(e)
    if not rows:
        log.warning("focus_empty", series=series.key, resource=e["resource"])
        return land_bronze(series, pl.DataFrame(schema={"date": pl.Date, "value": pl.Float64}))

    value_field = e.get("value_field", "Mediana")
    horizon = e.get("horizon")
    # Build only the columns we need (the raw OData rows carry nulls/mixed types
    # like IndicadorDetalhe that trip Polars' dict schema inference).
    data: dict[str, list] = {
        "date": [r.get("Data") for r in rows],
        "value": [r.get(value_field) for r in rows],
    }
    if horizon == "current_year":
        data["_ref"] = [str(r.get("DataReferencia")) for r in rows]

    df = pl.DataFrame(data).select(
        pl.col("date").str.to_date("%Y-%m-%d"),
        pl.col("value").cast(pl.Float64, strict=False),
        *([pl.col("_ref")] if horizon == "current_year" else []),
    )
    if horizon == "current_year":
        df = df.filter(pl.col("_ref") == pl.col("date").dt.year().cast(pl.Utf8)).drop("_ref")

    df = df.drop_nulls(["date", "value"]).unique(subset="date", keep="last").sort("date")
    log.info("focus_fetched", series=series.key, resource=e["resource"], rows=df.height)
    return land_bronze(series, df)
