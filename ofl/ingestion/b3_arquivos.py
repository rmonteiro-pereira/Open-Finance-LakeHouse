"""B3 public market-data portal extractor — ``arquivos.b3.com.br`` (Polars).

The free, public subset of B3's market-data files (regulator-mandated): daily
**CSV**, ``;``-separated, Latin-1, decimal comma. This is the modern channel that
replaced most of the legacy positional/BDI files. Three files are wired here, all
free (no auth, no recaptcha):

- ``DerivativesOpenPosition``     -> ``fact: open_interest``    (OI per contract)
- ``TradeInformationConsolidated``-> ``fact: derivatives_quote`` (prices + settlement)
- ``InstrumentsConsolidated``     -> ``fact: instrument``        (instrument snapshot/dim)

Download is a two-step handshake: ``requestname`` returns a one-shot token, then
``/api/download/?token=`` streams the file. A date without a file (holiday, or not yet
published) returns HTTP 400 with no token. Such a day is logged with its reason and the
others go on (``NoDataReason``); a refusal by B3 stops the run and fails it, after the
days that did arrive are stored.

Date window (per series ``extra`` or the ``OFL_B3_WINDOW`` env override):
- ``OFL_B3_WINDOW="YYYY-MM-DD..YYYY-MM-DD"`` (env) or ``start:``/``end:`` (registry)
  -> walk every weekday in the inclusive range (backfill, replace only returned dates).
- otherwise -> the last ``lookback_days`` weekdays (steady-state daily, append).

``LoanBalance``/``LendingOpenPosition`` (securities lending / BTB) are NOT wired:
they 400 on the public endpoint (moved to the paid Up2Data tier).
"""

from __future__ import annotations

import io
import os
import time
from dataclasses import dataclass
from datetime import date, timedelta
from enum import StrEnum

import polars as pl
import requests

from ofl.b3_trading_days import is_trading_day, last_day_with_a_file_due
from ofl.ingestion.b3_missing_days import report_missing_days
from ofl.ingestion.landing import land_bronze
from ofl.platform import http
from ofl.platform.http import REFUSAL_STATUSES, RequestLimitExceeded, SourceRefusedError
from ofl.platform.logging import get_logger
from ofl.registry import Series

log = get_logger(__name__)

BASE_URL = "https://arquivos.b3.com.br/api/download"
_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; ofl-lakehouse/1.0)"}
# Futures-only by default: the index/rate (FINANCIAL: DI1, DOL, IND, WIN, WDO...)
# and commodity (AGRIBUSINESS: boi, milho, café, soja, etanol) contracts. Equity
# single-stock options (EQUITY CALL/PUT) are excluded by default — they multiply
# the row count ~25x; add them to a series' `segments` list to opt in.
_DEFAULT_SEGMENTS = ["FINANCIAL", "AGRIBUSINESS"]
_INSTRUMENTS_FILE = "InstrumentsConsolidated"


# --------------------------------------------------------------------------- io
_BAD_REQUEST = 400
_UNAUTHORIZED = 401
_FORBIDDEN = 403
_NOT_FOUND = 404
_TOO_MANY_REQUESTS = 429
_OK = 200


class NoDataReason(StrEnum):
    """Why a day brought no data, as written in the log."""

    NO_FILE = "no_file"  # B3 has no file for that date
    EMPTY = "empty_answer"  # a file without content, as for dates older than B3 keeps
    UNREADABLE = "unreadable_file"  # the layout is not the one the parser knows
    NO_ANSWER = "no_answer"  # timeouts and server errors on every try


class DayWithoutData(Exception):
    """One day brought nothing. The other days of the run are still worth asking for."""

    def __init__(self, reason: NoDataReason, detail: str = ""):
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason}: {detail}" if detail else str(reason))


class B3RefusedError(SourceRefusedError):
    """B3 refused to serve us. Asking for more days would only insist, so the run must stop."""

    def __init__(self, day: date, status: int):
        self.day = day
        self.status = status
        super().__init__(f"B3 refused the file of {day} with HTTP {status}; the run stopped there")


class B3NoAnswerError(RuntimeError):
    """B3's portal answered none of the days, so the run brought nothing and is worth trying again."""


class _WorthRetrying(Exception):
    """An HTTP status that may change on the next try."""

    def __init__(self, status: int):
        self.status = status
        super().__init__(f"HTTP {status}")


def _request_token(file_name: str, day: date) -> str:
    """First step of the handshake: ask for the file and get the one-shot token that downloads it."""
    answer = http.get(
        f"{BASE_URL}/requestname",
        params={"fileName": file_name, "date": day.isoformat()},
        headers=_HEADERS,
        timeout=120,
    )
    if answer.status_code in REFUSAL_STATUSES:
        raise B3RefusedError(day, answer.status_code)
    if answer.status_code in {_BAD_REQUEST, _NOT_FOUND}:
        raise DayWithoutData(NoDataReason.NO_FILE, f"HTTP {answer.status_code}")
    if answer.status_code != _OK:
        raise _WorthRetrying(answer.status_code)
    token = (answer.json() or {}).get("token")
    if not token:
        raise DayWithoutData(NoDataReason.NO_FILE, "no token")
    return token


def _request_file(token: str, day: date) -> bytes:
    """Second step of the handshake: exchange the token for the file."""
    answer = http.get(f"{BASE_URL}/", params={"token": token}, headers=_HEADERS, timeout=300)
    if answer.status_code in {_FORBIDDEN, _TOO_MANY_REQUESTS}:
        raise B3RefusedError(day, answer.status_code)
    if answer.status_code != _OK:  # a token may expire (401) before it is used, so ask for another one
        raise _WorthRetrying(answer.status_code)
    if not answer.content.strip():
        raise DayWithoutData(NoDataReason.EMPTY)
    return answer.content


def _download(file_name: str, day: date, *, retries: int = 3) -> bytes:
    """Fetch one daily file, or say why there is none.

    Timeouts, server errors and expired tokens are tried again with a growing pause. Raises
    ``DayWithoutData`` when only this day failed and ``B3RefusedError`` when B3 will not serve us.
    """
    for attempt in range(1, retries + 1):
        try:
            return _request_file(_request_token(file_name, day), day)
        except (requests.RequestException, _WorthRetrying) as exc:
            failure = exc
        if attempt < retries:
            time.sleep(1.5 * attempt)
    if isinstance(failure, _WorthRetrying):
        if failure.status == _UNAUTHORIZED:
            raise B3RefusedError(day, _UNAUTHORIZED) from failure
        raise DayWithoutData(NoDataReason.NO_ANSWER, f"HTTP {failure.status}") from failure
    # The text of a connection error carries the address with its token, so only its type is kept.
    raise DayWithoutData(NoDataReason.NO_ANSWER, type(failure).__name__) from failure


def _read_csv(raw: bytes) -> pl.DataFrame:
    """Parse a B3 portal CSV (``;``-sep, Latin-1) with all columns as strings.

    Some files carry a ``Status do Arquivo: Final`` preamble line before the
    header — skipped by detecting the real header row (starts with ``RptDt``).
    """
    text = raw.decode("latin-1")
    skip = 0 if text.lstrip().startswith("RptDt") else 1
    return pl.read_csv(
        io.BytesIO(text.encode("utf-8")),
        separator=";",
        skip_rows=skip,
        has_header=True,
        infer_schema_length=0,  # every column as Utf8; we cast explicitly below
        truncate_ragged_lines=True,
    )


def _num_simple(col: str) -> pl.Expr:
    """B3 decimal-comma string -> Float64 (empty -> null). B3 omits thousands
    separators, so only the decimal comma needs swapping for a dot."""
    return pl.col(col).str.replace(",", ".", literal=True).cast(pl.Float64, strict=False)


def _to_date(col: str) -> pl.Expr:
    return pl.col(col).str.to_date("%Y-%m-%d", strict=False)


# ----------------------------------------------------------------- parsers ---
def parse_open_position(raw: bytes) -> pl.DataFrame:
    df = _read_csv(raw)
    return df.select(
        _to_date("RptDt").alias("date"),
        pl.col("TckrSymb").alias("symbol"),
        pl.col("ISIN").alias("isin"),
        pl.col("Asst").alias("asset"),
        pl.col("XprtnCd").alias("expiration_code"),
        pl.col("SgmtNm").alias("segment"),
        _num_simple("OpnIntrst").alias("open_interest"),
        _num_simple("VartnOpnIntrst").alias("open_interest_var"),
    )


def parse_trade_information(raw: bytes) -> pl.DataFrame:
    df = _read_csv(raw)
    return df.select(
        _to_date("RptDt").alias("date"),
        pl.col("TckrSymb").alias("symbol"),
        pl.col("ISIN").alias("isin"),
        pl.col("SgmtNm").alias("segment"),
        _num_simple("MinPric").alias("min_price"),
        _num_simple("MaxPric").alias("max_price"),
        _num_simple("TradAvrgPric").alias("avg_price"),
        _num_simple("LastPric").alias("last_price"),
        _num_simple("OscnPctg").alias("oscillation_pct"),
        _num_simple("AdjstdQt").alias("settlement_price"),    # PU de ajuste (futuros)
        _num_simple("AdjstdQtTax").alias("settlement_rate"),  # taxa de ajuste (DI/DAP...)
        _num_simple("RefPric").alias("ref_price"),
        _num_simple("TradQty").alias("trades"),
        _num_simple("FinInstrmQty").alias("contracts"),
        _num_simple("NtlFinVol").alias("notional"),
    )


def parse_instruments(raw: bytes) -> pl.DataFrame:
    df = _read_csv(raw)
    return df.select(
        _to_date("RptDt").alias("date"),
        pl.col("TckrSymb").alias("symbol"),
        pl.col("Asst").alias("asset"),
        pl.col("AsstDesc").alias("asset_desc"),
        pl.col("SgmtNm").alias("segment"),
        pl.col("MktNm").alias("market"),
        pl.col("SctyCtgyNm").alias("security_category"),
        _to_date("XprtnDt").alias("expiration_date"),
        pl.col("XprtnCd").alias("expiration_code"),
        pl.col("ISIN").alias("isin"),
        pl.col("CFICd").alias("cfi_code"),
        pl.col("OptnTp").alias("option_type"),
        _num_simple("CtrctMltplr").alias("contract_multiplier"),
        _num_simple("AllcnRndLot").alias("round_lot"),
        pl.col("TradgCcy").alias("trading_ccy"),
        _num_simple("ExrcPric").alias("strike"),
        pl.col("OptnStyle").alias("option_style"),
        pl.col("UndrlygTckrSymb1").alias("underlying"),
    )


_PARSERS = {
    "DerivativesOpenPosition": parse_open_position,
    "TradeInformationConsolidated": parse_trade_information,
    "InstrumentsConsolidated": parse_instruments,
}


# ------------------------------------------------------------- date window ---
def _weekdays(start: date, end: date) -> list[date]:
    days, d = [], start
    while d <= end:
        if d.weekday() < 5:  # Mon-Fri (holidays just 400 and are skipped)
            days.append(d)
        d += timedelta(days=1)
    return days


def _resolve_window(extra: dict, *, allow_env: bool = True) -> tuple[list[date], bool]:
    """Return (dates, is_backfill). Backfill walks an explicit inclusive range.

    ``allow_env=False`` ignores the ``OFL_B3_WINDOW`` backfill override — used by
    the instrument snapshot, which must always pull just the latest day even while
    a range backfill of the fact tables is in flight.
    """
    env = os.environ.get("OFL_B3_WINDOW", "") if allow_env else ""
    start = end = None
    if ".." in env:
        a, b = env.split("..", 1)
        start, end = date.fromisoformat(a.strip()), date.fromisoformat(b.strip())
    elif allow_env and extra.get("start"):
        start = date.fromisoformat(str(extra["start"]))
        end = date.fromisoformat(str(extra["end"])) if extra.get("end") else date.today()
    if start:
        return _weekdays(start, end), True

    # Steady-state: the last `lookback_days` weekdays ending today (inclusive).
    lookback = int(extra.get("lookback_days", 3))
    days, d = [], date.today()
    while len(days) < lookback:
        if d.weekday() < 5:
            days.append(d)
        d -= timedelta(days=1)
    return sorted(days), False


# ----------------------------------------------------------------- handler ---
@dataclass
class _CollectedDays:
    """What a run brought: how many days it asked for, a frame per day that arrived, and the error that must fail it at the end."""

    asked: int
    frames: list[pl.DataFrame]
    failure: Exception | None = None


def _collect_day(file_name: str, day: date) -> pl.DataFrame:
    raw = _download(file_name, day)
    try:
        frame = _PARSERS[file_name](raw)
    except Exception as exc:  # noqa: BLE001 - whatever the parser trips on, the file is unreadable
        raise DayWithoutData(NoDataReason.UNREADABLE, str(exc)) from exc
    if frame.is_empty():
        raise DayWithoutData(NoDataReason.EMPTY, "a header without rows")
    return frame


def _collect_days(series: Series, file_name: str, dates: list[date]) -> _CollectedDays:
    """Ask for each day in turn, logging why a day brought nothing. A refusal ends the walk."""
    collected = _CollectedDays(asked=len(dates), frames=[])
    last_day_due = last_day_with_a_file_due(date.today())
    unanswered = 0
    for day in dates:
        try:
            collected.frames.append(_collect_day(file_name, day))
        except DayWithoutData as exc:
            unanswered += exc.reason == NoDataReason.NO_ANSWER
            # A holiday has no file, and the newest file may still be on its way.
            expected = is_trading_day(day) and day <= last_day_due
            report = log.warning if expected or exc.reason != NoDataReason.NO_FILE else log.info
            report(
                "b3_day_without_data",
                series=series.key,
                date=day.isoformat(),
                reason=exc.reason.value,
                detail=exc.detail,
                expected=expected,
            )
        except (B3RefusedError, RequestLimitExceeded) as exc:
            log.error("b3_run_stopped", series=series.key, date=day.isoformat(), reason="refused", detail=str(exc))
            collected.failure = exc
            return collected
    if unanswered and not collected.frames:
        collected.failure = B3NoAnswerError(f"B3's portal gave no answer for {unanswered} day(s) of {file_name}")
    return collected


def _land_history(series: Series, df: pl.DataFrame, *, is_backfill: bool, run_failed: bool) -> dict:
    """Store the futures of the days that arrived. A back-fill replaces those days and no other."""
    df = df.filter(pl.col("segment").is_in(series.extra.get("segments", _DEFAULT_SEGMENTS)))
    if not is_backfill:
        return land_bronze(series, df, mode="append", run_failed=run_failed)
    returned_dates = df.get_column("date").drop_nulls().unique().sort().to_list()
    date_literals = ", ".join(f"DATE '{day.isoformat()}'" for day in returned_dates)
    predicate = f"date IN ({date_literals})" if returned_dates else "false"
    return land_bronze(series, df, mode="replace", predicate=predicate, run_failed=run_failed)


def _store_and_check(series: Series, collected: _CollectedDays, *, is_backfill: bool) -> dict:
    """Store the days that arrived, then compare what is stored with B3's trading days."""
    result = {"series": series.key, "skipped": True, "reason": "no_files"}
    if collected.frames:
        # Grain hygiene: one row per (symbol, date), latest wins within the run.
        df = pl.concat(collected.frames, how="vertical_relaxed")
        df = df.unique(subset=["symbol", "date"], keep="last").sort("symbol", "date")
        log.info(
            "b3_arquivos_fetched",
            series=series.key,
            file=series.extra["file"],
            dates=collected.asked,
            files=len(collected.frames),
            rows=df.height,
            backfill=is_backfill,
        )
        if series.extra["file"] == _INSTRUMENTS_FILE:
            # The register of one day replaces the one before it on purpose.
            result = land_bronze(series, df, mode="replace")
        else:
            result = _land_history(series, df, is_backfill=is_backfill, run_failed=collected.failure is not None)
    else:
        log.warning("b3_arquivos_no_files", series=series.key, file=series.extra["file"], dates=collected.asked)
    report_missing_days(series, date.today())
    return result


def ingest_b3_arquivos(series: Series) -> dict:
    """Collect the days of one B3 file, store those that arrived, and only then fail when B3 refused the run."""
    extra = series.extra
    file_name = extra["file"]

    # The instrument file is a dimension: only the latest snapshot is meaningful, so it looks back a few
    # weekdays (today's file may not be out yet) and never walks the range of a back-fill.
    instruments = file_name == _INSTRUMENTS_FILE
    if instruments:
        lookback = {"lookback_days": extra.get("lookback_days", 3)}
        dates, is_backfill = _resolve_window(lookback, allow_env=False)
    else:
        dates, is_backfill = _resolve_window(extra)
    if is_backfill:
        http.allow_backfill()

    collected = _collect_days(series, file_name, dates)
    if instruments and collected.failure:
        # The days that did arrive may be older than the stored snapshot, which they would replace.
        raise collected.failure
    try:
        result = _store_and_check(series, collected, is_backfill=is_backfill)
    except Exception:
        if collected.failure is None:
            raise
        # The refusal came first, and it is what keeps `ofl ingest` from asking B3 again.
        log.exception("b3_store_or_check_failed", series=series.key)
    if collected.failure:
        raise collected.failure
    return result
