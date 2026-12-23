"""BCB Demab secondary-market trades (Polars) — federal bonds negotiated and settled in Selic.

The central bank publishes one ZIP per month with one semicolon CSV inside (Latin-1, comma decimals,
dd/mm/yyyy dates) holding one row per bond and day, from January 2003. The current month is rebuilt
daily up to the previous business day. ``fact: bond_trade``: every column is kept as a typed row.

The traded value column is empty in recent files, so the value is derived as quantity times the average
price and flagged, never mixed silently with a reported value.
"""

from __future__ import annotations

import io
import zipfile
from datetime import date

import polars as pl

from ofl.bond_identity import bond_key, family_of_selic_code
from ofl.ingestion.brazilian_decimal import brazilian_decimal
from ofl.ingestion.landing import land_bronze
from ofl.platform import http
from ofl.platform.logging import get_logger
from ofl.registry import Series

log = get_logger(__name__)

BASE_URL = "https://www4.bcb.gov.br/pom/demab/negociacoes/download"
_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; ofl-lakehouse/1.0)"}
FIRST_MONTH = (2003, 1)
MONTHS_PER_YEAR = 12
HTTP_NOT_FOUND = 404

# Source column -> canonical name, in the order the file carries them.
_TEXT_COLUMNS = {"SIGLA": "acronym", "CODIGO": "selic_code", "CODIGO ISIN": "isin"}
_DATE_COLUMNS = {"DATA MOV": "date", "EMISSAO": "issue_date", "VENCIMENTO": "maturity"}
_COUNT_COLUMNS = {
    "NUM DE OPER": "trades",
    "QUANT NEGOCIADA": "quantity",
    "NUM OPER COM CORRETAGEM": "brokered_trades",
    "QUANT NEG COM CORRETAGEM": "brokered_quantity",
}
_DECIMAL_COLUMNS = {
    "VALOR NEGOCIADO": "reported_value",
    "PU MIN": "price_min",
    "PU MED": "price_avg",
    "PU MAX": "price_max",
    "PU LASTRO": "price_backing",
    "VALOR PAR": "par_value",
    "TAXA MIN": "rate_min",
    "TAXA MED": "rate_avg",
    "TAXA MAX": "rate_max",
}
# The header the parser was written for, in file order. Any other layout is refused.
# Files before 2015 stop at TAXA MAX: the two brokerage columns were added later.
SOURCE_COLUMNS = [
    "DATA MOV",
    "SIGLA",
    "CODIGO",
    "CODIGO ISIN",
    "EMISSAO",
    "VENCIMENTO",
    "NUM DE OPER",
    "QUANT NEGOCIADA",
    "VALOR NEGOCIADO",
    "PU MIN",
    "PU MED",
    "PU MAX",
    "PU LASTRO",
    "VALOR PAR",
    "TAXA MIN",
    "TAXA MED",
    "TAXA MAX",
    "NUM OPER COM CORRETAGEM",
    "QUANT NEG COM CORRETAGEM",
]

BROKERAGE_COLUMNS = ["NUM OPER COM CORRETAGEM", "QUANT NEG COM CORRETAGEM"]

TRADE_COLUMNS = [
    "date",
    "acronym",
    "bond_family",
    "selic_code",
    "isin",
    "issue_date",
    "maturity",
    "bond_key",
    "trades",
    "quantity",
    "value",
    "value_is_derived",
    "price_min",
    "price_avg",
    "price_max",
    "price_backing",
    "par_value",
    "rate_min",
    "rate_avg",
    "rate_max",
    "brokered_trades",
    "brokered_quantity",
]


class DemabFormatError(RuntimeError):
    """The Demab file does not have the layout this parser was written for."""


def _month_index(year: int, month: int) -> int:
    """Count months from year 0 so a run of months is a plain range of integers."""
    return year * MONTHS_PER_YEAR + month - 1


def months_to_fetch(extra: dict, today: date) -> list[str]:
    """List the monthly file codes (``YYYYMM``) a run must read, oldest first.

    ``from_month`` ("2003-01") reads every month from there to today, for a full rebuild. Otherwise the
    current month and the ``months_back`` before it are read, because the current file is rebuilt daily
    and the last days of the previous month may still be corrected.
    """
    this_month = _month_index(today.year, today.month)
    if extra.get("from_month"):
        year, month = (int(part) for part in str(extra["from_month"]).split("-"))
        first = _month_index(year, month)
        if first < _month_index(*FIRST_MONTH):
            raise ValueError(f"the first Demab file is 2003-01, not {extra['from_month']}")
    else:
        first = this_month - int(extra.get("months_back", 1))
    return [
        f"{i // MONTHS_PER_YEAR:04d}{i % MONTHS_PER_YEAR + 1:02d}"
        for i in range(first, this_month + 1)
    ]


def parse_negotiations(raw: bytes) -> pl.DataFrame:
    """Parse one monthly CSV (bytes) into typed trade rows, with the derived value and the bond key."""
    # The file is Latin-1; decoding it here keeps accented characters intact in any text column.
    frame = pl.read_csv(
        io.StringIO(raw.decode("latin-1")), separator=";", infer_schema_length=0
    ).rename(lambda name: name.strip())
    older_layout = [name for name in SOURCE_COLUMNS if name not in BROKERAGE_COLUMNS]
    if frame.columns == older_layout:
        frame = frame.with_columns(
            *[pl.lit(None, dtype=pl.String).alias(n) for n in BROKERAGE_COLUMNS]
        )
    if frame.columns != SOURCE_COLUMNS:
        raise DemabFormatError(f"unexpected Demab columns: {frame.columns}")
    return _typed_trades(frame)


def _typed_trades(frame: pl.DataFrame) -> pl.DataFrame:
    parsed = frame.select(
        *[pl.col(src).str.strip_chars().alias(dst) for src, dst in _TEXT_COLUMNS.items()],
        *[pl.col(src).str.to_date("%d/%m/%Y").alias(dst) for src, dst in _DATE_COLUMNS.items()],
        *[pl.col(src).cast(pl.Int64).alias(dst) for src, dst in _COUNT_COLUMNS.items()],
        *[brazilian_decimal(src).alias(dst) for src, dst in _DECIMAL_COLUMNS.items()],
    )
    derived_value = pl.col("quantity") * pl.col("price_avg")
    return (
        parsed.with_columns(
            pl.col("reported_value").is_null().alias("value_is_derived"),
            pl.coalesce("reported_value", derived_value).alias("value"),
            family_of_selic_code(pl.col("acronym"), pl.col("selic_code")).alias("bond_family"),
        )
        .with_columns(
            bond_key(pl.col("bond_family"), pl.col("maturity")).alias("bond_key"),
        )
        .select(TRADE_COLUMNS)
        .sort("date", "isin")
    )


def _download(month_code: str, *, is_current_month: bool) -> bytes | None:
    """Fetch one monthly ZIP and return its CSV, or None when the current month is not published yet.

    The new month's file appears only after its first business day, so a 404 there is expected.
    A 404 for any earlier month means a file went missing and must stop the run.
    """
    url = f"{BASE_URL}/NegT{month_code}.ZIP"
    response = http.get(url, headers=_HEADERS, timeout=120)
    if response.status_code == HTTP_NOT_FOUND and is_current_month:
        return None
    response.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        return archive.read(archive.namelist()[0])


def ingest_bacen_demab(series: Series) -> dict:
    today = date.today()
    current_month = f"{today.year:04d}{today.month:02d}"
    if series.extra.get("from_month"):
        http.allow_backfill()
    frames = []
    for code in months_to_fetch(series.extra, today):
        csv_bytes = _download(code, is_current_month=code == current_month)
        if csv_bytes is None:
            log.warning("bacen_demab_month_not_published", series=series.key, month=code)
            continue
        frames.append(parse_negotiations(csv_bytes))
    if not frames:
        return {"series": series.key, "rows": 0, "skipped": True, "reason": "no_month_published"}
    df = pl.concat(frames)
    # A full rebuild replaces the table; a daily run appends and silver keeps the latest copy of each row.
    mode = "overwrite" if series.extra.get("from_month") else "append"
    log.info(
        "bacen_demab_fetched", series=series.key, months=len(frames), rows=df.height, mode=mode
    )
    return land_bronze(series, df, mode=mode)
