"""Parse numbers written the Brazilian way (comma as decimal mark, dots as thousand separators)."""

from __future__ import annotations

import polars as pl


def brazilian_decimal(column: str) -> pl.Expr:
    """Turn a text column such as ``1.234,56`` into a float, leaving blanks and bad text as null."""
    return (
        pl.col(column)
        .str.strip_chars()
        .str.replace_all(".", "", literal=True)
        .str.replace(",", ".", literal=True)
        .cast(pl.Float64, strict=False)
    )
