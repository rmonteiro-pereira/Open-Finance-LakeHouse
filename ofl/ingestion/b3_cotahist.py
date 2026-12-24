"""B3 COTAHIST extractor — official historical cash-market quotes (Polars).

The authoritative, free source of daily OHLCV for every B3-listed equity: a
fixed-width, positional, Latin-1 file (245 bytes/record) published as annual /
monthly / daily ZIPs. Distinct from the ``b3`` handler (Ibovespa *index* via
Yahoo) — this is per-security cash-market data straight from the exchange.

``fact: security_price`` (same lane as Yahoo): lands a long OHLCV frame in bronze
and is consumed directly by gold (no silver MERGE).

Record layout (TIPREG=01), 1-based positions per the official B3 layout PDF, here
as 0-based ``str.slice(offset, length)``. Prices carry 2 implied decimals (/100);
VOLTOT likewise. We keep cash quotes only (TPMERC=010): the round lot of the listed
shares (CODBDI=02) and the index funds under ``funds`` in the registry (CODBDI=14).
"""

from __future__ import annotations

import io
import time
import zipfile
import zlib
from datetime import date, timedelta

import polars as pl
import requests

from ofl.ingestion.landing import land_bronze
from ofl.platform import http
from ofl.platform.http import REFUSAL_STATUSES, SourceRefusedError
from ofl.platform.logging import get_logger
from ofl.registry import Series

log = get_logger(__name__)

# Legacy static host still serves the files; the www.b3.com.br page just links here.
BASE_URL = "https://bvmf.bmfbovespa.com.br/InstDados/SerHist"
# Bare scripted requests are sometimes 403'd — send a browser-like UA.
_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; ofl-lakehouse/1.0)"}

# Airflow does not retry this source, so a passing error is tried again here.
_TRIES = 3
_PAUSE_SECONDS = 5
_FIRST_SERVER_ERROR = 500
_PAGE_START_BYTES = 200
_NOT_FOUND = 404
_SATURDAY = 5
_NEW_YEAR_MARGIN = timedelta(days=7)

_FINAL_COLS = [
    "symbol",
    "date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "volume_brl",
    "trades",
    "fatcot",
]
_EMPTY = {
    "symbol": pl.String,
    "date": pl.Date,
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Int64,
    "volume_brl": pl.Float64,
    "trades": pl.Int64,
    "fatcot": pl.Int64,
}


def _file_names(extra: dict) -> list[str]:
    """Resolve the ZIP file name(s) for this series from its registry ``extra``.

    ``years_back: N`` -> annual backfill of the current year and the N before it,
    resolved at run time so the window rolls on 1 January without a registry edit.
    ``years: [..]`` -> the same with a fixed list. Otherwise a single daily file for
    ``day`` (``DDMMAAAA``) or today.
    """
    years = extra.get("years")
    if extra.get("years_back") is not None:
        this_year = date.today().year
        years = list(range(this_year - int(extra["years_back"]), this_year + 1))
    if years:
        return [f"COTAHIST_A{y}.ZIP" for y in years]
    if extra.get("month"):
        return [f"COTAHIST_M{extra['month']}.ZIP"]  # MMAAAA
    day = extra.get("day") or date.today().strftime("%d%m%Y")  # DDMMAAAA
    return [f"COTAHIST_D{day}.ZIP"]


def _first_session(year: int) -> date:
    """B3's first session of the year: 2 January, or the Monday after it when that is a weekend."""
    day = date(year, 1, 2)
    while day.weekday() >= _SATURDAY:
        day += timedelta(days=1)
    return day


def _file_not_due(today: date) -> str | None:
    """The file of the current year while it may not exist yet, or None once it must.

    It has nothing to hold before the first session. Nobody has recorded how soon after that B3 creates it, so a
    week is allowed: a file that exists earlier is stored earlier, and only the failure waits.
    """
    if today < _first_session(today.year) + _NEW_YEAR_MARGIN:
        return f"COTAHIST_A{today.year}.ZIP"
    return None


def _is_web_page(answer: requests.Response) -> bool:
    is_markup = answer.content[:_PAGE_START_BYTES].lstrip().startswith(b"<")
    return is_markup or "text/html" in answer.headers.get("content-type", "")


def _request_file(name: str, *, may_be_missing: bool) -> bytes | None:
    """Ask once for a ZIP and unpack it. Raises ``SourceRefusedError`` when B3 will not serve it."""
    answer = http.get(f"{BASE_URL}/{name}", headers=_HEADERS, timeout=180)
    if answer.status_code in REFUSAL_STATUSES:
        raise SourceRefusedError(f"B3 refused {name} with HTTP {answer.status_code}")
    if answer.status_code == _NOT_FOUND and may_be_missing:
        return None
    answer.raise_for_status()
    if _is_web_page(answer):
        # We have no record of such a page. A notice or a block is the likely cause, so asking again would insist.
        raise SourceRefusedError(f"B3 sent a web page instead of {name}")
    with zipfile.ZipFile(io.BytesIO(answer.content)) as archive:
        return archive.read(archive.namelist()[0])  # one .TXT per ZIP


def _is_final(error: Exception) -> bool:
    """True for an HTTP answer that another try would not change, such as a file that does not exist."""
    answer = getattr(error, "response", None)
    return answer is not None and answer.status_code < _FIRST_SERVER_ERROR


def _download(name: str, *, may_be_missing: bool = False) -> bytes | None:
    """Fetch one file and return its text, or None for a missing file (404) that is not due yet.

    Timeouts, server errors and damaged ZIPs are tried again with a growing pause.
    """
    for attempt in range(1, _TRIES):
        try:
            return _request_file(name, may_be_missing=may_be_missing)
        except (requests.RequestException, zipfile.BadZipFile, zlib.error) as exc:
            if _is_final(exc):
                raise
            log.warning("b3_cotahist_retry", file=name, attempt=attempt, error=type(exc).__name__)
        time.sleep(_PAUSE_SECONDS * attempt)
    return _request_file(name, may_be_missing=may_be_missing)


def _parse_number(
    raw: pl.Series, offset: int, width: int, dtype: pl.DataType, field: str
) -> pl.Expr:
    values = raw.str.slice(offset, width)
    parsed = values.cast(dtype, strict=False)
    invalid = values.filter(parsed.is_null())
    if len(invalid):
        log.warning(
            "b3_cotahist_invalid_number",
            field=field,
            count=len(invalid),
            sample=invalid.head(5).to_list(),
        )
    return pl.col("raw").str.slice(offset, width).cast(dtype, strict=False).alias(field)


def parse_cotahist(raw: bytes) -> pl.DataFrame:
    """Parse a COTAHIST .TXT (bytes) into a typed quote frame (all record-01 rows).

    Latin-1 is single-byte, so each line is exactly 245 chars and char offsets ==
    byte offsets; slicing stays aligned even on accented (unused) name fields.
    """
    lines = [ln for ln in raw.decode("latin-1").splitlines() if ln[:2] == "01"]
    if not lines:
        return pl.DataFrame(schema={**_EMPTY, "codbdi": pl.String, "tpmerc": pl.String})
    records = pl.DataFrame({"raw": lines})
    raw_values = records["raw"]
    return records.select(
        pl.col("raw").str.slice(2, 8).str.to_date("%Y%m%d").alias("date"),
        pl.col("raw").str.slice(10, 2).alias("codbdi"),
        pl.col("raw").str.slice(12, 12).str.strip_chars().alias("symbol"),
        pl.col("raw").str.slice(24, 3).alias("tpmerc"),
        (_parse_number(raw_values, 56, 13, pl.Float64, "open") / 100).alias("open"),
        (_parse_number(raw_values, 69, 13, pl.Float64, "high") / 100).alias("high"),
        (_parse_number(raw_values, 82, 13, pl.Float64, "low") / 100).alias("low"),
        (_parse_number(raw_values, 108, 13, pl.Float64, "close") / 100).alias("close"),
        _parse_number(raw_values, 147, 5, pl.Int64, "trades").alias("trades"),
        _parse_number(raw_values, 152, 18, pl.Int64, "volume").alias("volume"),  # QUATOT (shares)
        (_parse_number(raw_values, 170, 18, pl.Float64, "volume_brl") / 100).alias(
            "volume_brl"
        ),  # VOLTOT
        _parse_number(raw_values, 210, 7, pl.Int64, "fatcot").alias("fatcot"),
    )


def _select(df: pl.DataFrame, extra: dict) -> pl.DataFrame:
    """Keep only the market segment, tickers and index funds this series asks for."""
    df = df.filter(pl.col("tpmerc").is_in(extra.get("tpmerc", ["010"])))
    selected = df.filter(pl.col("codbdi").is_in(extra.get("codbdi", ["02"])))
    tickers = extra.get("tickers")
    if tickers:
        selected = selected.filter(pl.col("symbol").is_in(tickers))
    funds = extra.get("funds")
    if funds:
        selected = pl.concat([selected, _select_funds(df, funds)])
    return selected.select(_FINAL_COLS)


def _select_funds(df: pl.DataFrame, funds: dict) -> pl.DataFrame:
    """The index funds from the first day that B3 is their source, under the symbol of their older history."""
    symbol_by_ticker = funds["symbol_by_ticker"]
    return df.filter(
        pl.col("codbdi").is_in(funds["codbdi"])
        & pl.col("symbol").is_in(list(symbol_by_ticker))
        & (pl.col("date") >= date.fromisoformat(funds["first_day"]))
    ).with_columns(pl.col("symbol").replace_strict(symbol_by_ticker, return_dtype=pl.String))


def _read_quotes(name: str, extra: dict, *, may_be_missing: bool) -> pl.DataFrame | None:
    """The rows this series keeps of one file. Only they outlive the call: a full year is about 2 GiB in memory."""
    raw = _download(name, may_be_missing=may_be_missing)
    if raw is None:
        log.warning("b3_cotahist_year_not_published", file=name)
        return None
    return _select(parse_cotahist(raw), extra)


def _years_asked_for(names: list[str]) -> str:
    """Delta predicate for the years of the yearly files ``names``, so that no other stored year is touched.

    A year counts even when its file is not published yet or came without these tickers: its stored prices then stay
    and are reported, instead of passing for a year nobody asked for.
    """
    years = [name.removeprefix("COTAHIST_A").removesuffix(".ZIP") for name in names]
    return " OR ".join(f"(date >= DATE '{year}-01-01' AND date <= DATE '{year}-12-31')" for year in years)


def ingest_b3_cotahist(series: Series) -> dict:
    extra = series.extra
    names = _file_names(extra)
    if extra.get("years"):
        http.allow_backfill()
    # Nothing is stored until every file that is due has arrived, so a refusal or an error leaves the stored rows as they were.
    not_due = _file_not_due(date.today())
    # Each file is filtered before the next one is read, so the memory peak is one year however many are requested.
    quotes = [_read_quotes(name, extra, may_be_missing=name == not_due) for name in names]
    frames = [frame for frame in quotes if frame is not None]
    df = pl.concat(frames, how="vertical_relaxed") if frames else pl.DataFrame(schema=_EMPTY)
    # A later malformed record must not erase a valid field from the same batch.
    df = df.with_columns(
        pl.col("open", "high", "low", "close", "volume").forward_fill().over("symbol", "date")
    )
    df = df.unique(subset=["symbol", "date"], keep="last").sort("symbol", "date")

    # Annual files bring the years asked for again, and older stored years stay; a daily pull appends the new day.
    annual = bool(extra.get("years")) or extra.get("years_back") is not None
    mode = "overwrite" if annual else "append"
    log.info("b3_cotahist_fetched", series=series.key, files=len(frames), rows=df.height, mode=mode)
    return land_bronze(series, df, mode=mode, predicate=_years_asked_for(names) if annual else None)
