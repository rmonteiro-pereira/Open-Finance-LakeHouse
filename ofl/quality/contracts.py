"""Pandera contracts for the lakehouse, validated on Polars frames at ingest time."""

from __future__ import annotations

from collections.abc import Callable

import pandera.polars as pa
import polars as pl


class ContractBreach(ValueError):
    """A series broke its contract. Its data quality failure is already recorded when this is raised."""


#: Structural contract: dtypes, non-null keys, one row per (series_id, date).
#: Extra lineage columns (source, ingested_at, load_id) are allowed.
observation_schema = pa.DataFrameSchema(
    {
        "series_id": pa.Column(pl.String, nullable=False),
        "date": pa.Column(pl.Date, nullable=False),
        "value": pa.Column(pl.Float64, nullable=True),
    },
    strict=False,
    unique=["series_id", "date"],
)


def validate_observation(df: pl.DataFrame, *, max_value: float | None = None) -> pl.DataFrame:
    """Validate ``df`` against the observation contract; raises on violation.

    Structure (dtype/null/uniqueness) is enforced by Pandera; the optional
    per-series upper bound is a direct Polars check.
    """
    observation_schema.validate(df)
    if max_value is not None:
        breaches = df.filter(pl.col("value") > max_value).height
        if breaches:
            raise ValueError(f"{breaches} value(s) exceed the max bound {max_value}")
    return df


#: One row per survey day and Copom meeting, named as the survey does (``R1/2027``).
copom_expectation_schema = pa.DataFrameSchema(
    {
        "series_id": pa.Column(pl.String, nullable=False),
        "date": pa.Column(pl.Date, nullable=False),
        "meeting": pa.Column(pl.String, pa.Check.str_matches(r"^R\d{1,2}/\d{4}$"), nullable=False),
        "median": pa.Column(pl.Float64, nullable=False),
        "minimum": pa.Column(pl.Float64, nullable=False),
        "maximum": pa.Column(pl.Float64, nullable=False),
        "respondents": pa.Column(pl.Int64, pa.Check.ge(1), nullable=False),
        "published_date": pa.Column(pl.Date, nullable=False),
    },
    strict=False,
    unique=["series_id", "date", "meeting"],
)


def validate_copom_expectation(df: pl.DataFrame, *, max_value: float | None = None) -> pl.DataFrame:
    """Validate the Selic expected per meeting; raises when a median falls outside its own range."""
    copom_expectation_schema.validate(df)
    unordered = df.filter(~pl.col("median").is_between(pl.col("minimum"), pl.col("maximum"))).height
    if unordered:
        raise ValueError(f"{unordered} median(s) outside the minimum and maximum of the survey")
    if max_value is not None:
        breaches = df.filter(pl.col("maximum") > max_value).height
        if breaches:
            raise ValueError(f"{breaches} value(s) exceed the max bound {max_value}")
    return df


#: The contract each fact must meet before it reaches bronze. A fact that is not here lands unchecked.
VALIDATOR_BY_FACT: dict[str, Callable[..., pl.DataFrame]] = {
    "observation": validate_observation,
    "copom_expectation": validate_copom_expectation,
}
