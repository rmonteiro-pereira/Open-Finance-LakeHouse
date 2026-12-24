"""What happens to the days already stored when a source answers without them.

A source that asks for its whole history can come back with a day fewer. That says nothing about the day, so its rows
stay until the source sends the day again or a person withdraws it. The same holds for a day that comes back without
its main value. A stored day that never had one is the exception: the source sent it before it was ready and took it
back, and nothing usable is lost with it.
"""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl

from ofl.platform.logging import get_logger
from ofl.platform.metrics import record_stored_days_not_sent
from ofl.registry import Series
from ofl.withdrawn_days import Withdrawal

log = get_logger(__name__)


@dataclass(frozen=True)
class DayRules:
    """How a fact tells one stored day from another, and a usable day from an incomplete one.

    ``instrument_columns`` name the instrument of a row. A day counts once per instrument: when one fund is missing
    from an answer, its days stay even though the other funds sent theirs. A fact without such columns has whole
    days: one value a day, or one source file that holds the full day, so a day that came replaces all that was
    stored for it.

    ``main_value`` is the column without which a row is of no use, or None when the fact has no such column.
    """

    instrument_columns: tuple[str, ...] = ()
    main_value: str | None = None


DAY_RULES_BY_FACT: dict[str, DayRules] = {
    "observation": DayRules(main_value="value"),
    "copom_expectation": DayRules(("meeting",), main_value="median"),
    "security_price": DayRules(("symbol",), main_value="close"),
    # The yield curve reads the selling rate and skips a quote without it.
    "treasury": DayRules(("bond", "maturity"), main_value="sell_rate"),
    "treasury_flow": DayRules(("bond_type", "maturity"), main_value="value"),
    "open_interest": DayRules(),
    # A file loaded again without one contract type replaces the whole day, so the stored rows of that type go too.
    # The check of the missing trading days is what notices it (ofl/ingestion/b3_missing_days.py).
    "derivatives_quote": DayRules(),
    "bond_trade": DayRules(),
    "instrument": DayRules(),
}

NEWEST_IN_THE_LOG = 20


@dataclass(frozen=True)
class Settlement:
    """Which rows the table holds after an answer, and the stored ones that left without a replacement.

    ``to_store`` has the rows of the answer, without those that would hide a complete stored row.
    ``kept`` has the complete stored rows that the answer did not bring, or brought without their main value.
    ``taken_back`` has the incomplete stored rows that the source no longer sends.
    """

    to_store: pl.DataFrame
    kept: pl.DataFrame
    taken_back: pl.DataFrame


def settle(
    stored: pl.DataFrame,
    answer: pl.DataFrame,
    series: Series,
    withdrawals: list[Withdrawal],
) -> Settlement:
    """Decide between the ``stored`` rows and those of ``answer``, day by day and instrument by instrument.

    A complete stored row leaves only for a complete one, or because a person withdrew it. An incomplete stored row
    leaves for whatever the source says.
    """
    if "sgs_id" in answer.columns:
        stored = _rows_of_sgs_id(stored, series)
    rules = DAY_RULES_BY_FACT[series.fact]
    day_of_instrument = [*rules.instrument_columns, "date"]
    # A table stored without that column gives nothing to compare, so every row counts as complete.
    main_value = rules.main_value if rules.main_value in stored.columns else None
    stored = stored.filter(~_is_withdrawn(series, withdrawals))
    stored_is_complete = _is_complete(stored, main_value)
    complete_answer = answer.filter(_is_complete(answer, main_value))

    def without_days_of(rows: pl.DataFrame, others: pl.DataFrame) -> pl.DataFrame:
        # A bond may have no maturity, and it is still the same bond in both frames.
        days = others.select(day_of_instrument).unique()
        return rows.join(
            days, on=day_of_instrument, how="anti", nulls_equal=True, maintain_order="left"
        )

    kept = without_days_of(stored.filter(stored_is_complete), complete_answer)
    return Settlement(
        to_store=without_days_of(answer, kept),
        kept=kept,
        taken_back=without_days_of(stored.filter(~stored_is_complete), answer),
    )


def _rows_of_sgs_id(stored: pl.DataFrame, series: Series) -> pl.DataFrame:
    """Leave out the rows that came from another SGS code, or from before the code was recorded.

    The reserves were once the yearly series and are now the daily one. The old dates are not days that the daily
    series failed to send, and silver refuses a table that mixes both.
    """
    if "sgs_id" in stored.columns:
        same_code = stored.filter(pl.col("sgs_id") == series.sgs_id)
    else:
        same_code = stored.clear()
    dropped = stored.height - same_code.height
    if dropped:
        log.warning(
            "rows_of_another_sgs_code_dropped",
            series=series.key,
            rows=dropped,
            sgs_id=series.sgs_id,
        )
    return same_code


def _is_complete(rows: pl.DataFrame, main_value: str | None) -> pl.Expr:
    """Whether a row has its main value. Without a ``main_value`` to look at, every row is complete."""
    if main_value is None:
        return pl.lit(True)
    if main_value not in rows.columns:
        return pl.lit(False)
    return pl.col(main_value).fill_nan(None).is_not_null()


def log_days_taken_back(series: Series, dropped: pl.DataFrame) -> None:
    """Log the days that left the table because the source took them back before they were complete."""
    if dropped.is_empty():
        return
    days = _days_of_instruments(series, dropped)
    log.warning(
        "days_taken_back",
        series=series.key,
        days=days.height,
        newest=_readable(days.tail(NEWEST_IN_THE_LOG)),
        reason=f"stored without {DAY_RULES_BY_FACT[series.fact].main_value}, and the source no longer sends them",
    )


def report_days_not_sent(series: Series, kept: pl.DataFrame) -> None:
    """Set the gauge of the ``kept`` days that the source should have sent, and log the newest of them.

    A fund that left the registry is no longer asked for: its days stay stored and are not counted.
    """
    asked_for = _symbols_asked_for(series)
    if asked_for:
        kept = kept.filter(pl.col("symbol").is_in(asked_for))
    days = _days_of_instruments(series, kept)
    record_stored_days_not_sent(series, days["date"].to_list())
    if days.is_empty():
        return
    log.error(
        "stored_days_not_sent",
        series=series.key,
        days=days.height,
        first=str(days["date"].min()),
        last=str(days["date"].max()),
        newest=_readable(days.tail(NEWEST_IN_THE_LOG)),
        cause="the answer lacked them, or brought them without their main value",
        kept="the days stay stored until the source sends them complete",
        if_a_day_is_wrong="add it to sources/withdrawn_days.yml",
    )


def warn_of_wrong_withdrawals(
    series: Series, stored: pl.DataFrame, answer: pl.DataFrame, withdrawals: list[Withdrawal]
) -> None:
    """Log the withdrawals that cannot work: the source still sends the day, or nobody knows the symbol.

    An entry whose day is already gone is the normal lasting state, so it says nothing.
    """
    still_sent = _days_of_instruments(series, answer.filter(_is_withdrawn(series, withdrawals)))
    if not still_sent.is_empty():
        log.warning(
            "withdrawn_days_still_sent",
            series=series.key,
            days=still_sent.height,
            newest=_readable(still_sent.tail(NEWEST_IN_THE_LOG)),
            check="sources/withdrawn_days.yml",
        )
    unknown = _unknown_symbols(series, stored, answer, withdrawals)
    if unknown:
        log.warning(
            "withdrawn_symbols_unknown",
            series=series.key,
            symbols=unknown[:NEWEST_IN_THE_LOG],
            check="sources/withdrawn_days.yml",
        )


def _unknown_symbols(
    series: Series, stored: pl.DataFrame, answer: pl.DataFrame, withdrawals: list[Withdrawal]
) -> list[str]:
    withdrawn = {withdrawal.symbol for withdrawal in withdrawals if withdrawal.symbol is not None}
    if not withdrawn:
        return []
    if DAY_RULES_BY_FACT[series.fact].instrument_columns:
        if stored.is_empty():
            return []  # the stored rows were not read, so a symbol may be there
        for rows in (stored, answer):
            withdrawn -= set(rows.select(_instrument_name(series)).to_series())
        withdrawn -= set(_symbols_asked_for(series))
    return sorted(withdrawn)


def _symbols_asked_for(series: Series) -> list[str]:
    """The symbols that the registry lists for ``series``, or none when it does not choose them."""
    if DAY_RULES_BY_FACT[series.fact].instrument_columns != ("symbol",):
        return []
    if series.symbols:
        return [entry["symbol"] for entry in series.symbols]
    tickers = series.extra.get("tickers", [])
    if not tickers:
        return []
    funds = series.extra.get("funds", {})
    return [*tickers, *funds.get("symbol_by_ticker", {}).values()]


def _instrument_name(series: Series) -> pl.Expr:
    columns = DAY_RULES_BY_FACT[series.fact].instrument_columns
    if not columns:
        return pl.lit("")
    return pl.concat_str(
        [pl.col(column).cast(pl.String) for column in columns], separator=" ", ignore_nulls=True
    )


def _is_withdrawn(series: Series, withdrawals: list[Withdrawal]) -> pl.Expr:
    withdrawn = pl.lit(False)
    for withdrawal in withdrawals:
        on_the_day = pl.col("date").is_in(withdrawal.days)
        if withdrawal.symbol is not None:
            on_the_day &= _instrument_name(series) == withdrawal.symbol
        withdrawn |= on_the_day
    return withdrawn.fill_null(False)


def _days_of_instruments(series: Series, rows: pl.DataFrame) -> pl.DataFrame:
    """One row per day and instrument, oldest first."""
    return (
        rows.select("date", _instrument_name(series).alias("instrument"))
        .unique()
        .sort("date", "instrument")
    )


def _readable(days: pl.DataFrame) -> list[str]:
    return [f"{instrument} {day}".strip() for day, instrument in days.iter_rows()]
