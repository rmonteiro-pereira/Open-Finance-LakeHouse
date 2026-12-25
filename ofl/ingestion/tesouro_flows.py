"""Tesouro Direto buybacks and sales (Polars) — Tesouro Transparente, ``treasury_flow`` fact.

Two daily CSVs of the retail programme: "Recompras" (the Treasury buys bonds back from investors
before maturity) and "Vendas" (sales to investors). Both are read as one row per bond product,
maturity and day, so nothing about an individual investor is kept. The investor-level "Operações"
dataset is deliberately not collected.
"""

from __future__ import annotations

import io

import polars as pl

from ofl.bond_identity import bond_key, family_of_tesouro_product
from ofl.ingestion.brazilian_decimal import brazilian_decimal
from ofl.ingestion.landing import land_bronze
from ofl.ingestion.tesouro import CKAN, HEADERS
from ofl.platform import http
from ofl.platform.logging import get_logger
from ofl.registry import Series

log = get_logger(__name__)

BUYBACK = "buyback"
SALE = "sale"

# Only these source columns are read, so an extra column in a future file can never reach bronze.
_COLUMNS_BY_FLOW: dict[str, dict[str, str]] = {
    BUYBACK: {
        "Tipo Titulo": "bond_type",
        "Vencimento do Titulo": "maturity",
        "Data Resgate": "date",
        "Quantidade": "quantity",
        "Valor": "value",
    },
    SALE: {
        "Tipo Titulo": "bond_type",
        "Vencimento do Titulo": "maturity",
        "Data de Liquidacao da Venda": "date",
        "PU": "unit_price",
        "Quantidade": "quantity",
        "Valor": "value",
    },
}

FLOW_COLUMNS = [
    "bond_type",
    "maturity",
    "date",
    "bond_family",
    "bond_key",
    "flow",
    "quantity",
    "value",
    "unit_price",
]


class TesouroFlowError(RuntimeError):
    """The Tesouro file does not look like the dataset the series asked for."""


def _typed_rows(content: bytes, flow: str) -> pl.DataFrame:
    """Read the known columns of one flow file into typed rows, with a null price when it has none."""
    columns = _COLUMNS_BY_FLOW[flow]
    raw = pl.read_csv(
        io.BytesIO(content), separator=";", infer_schema_length=0, encoding="utf8-lossy"
    )
    missing = sorted(set(columns) - set(raw.columns))
    if missing:
        raise TesouroFlowError(f"{flow} file lacks the columns {missing}; it has {raw.columns}")

    typed = (
        raw.select(list(columns))
        .rename(columns)
        .with_columns(
            pl.col("date").str.to_date("%d/%m/%Y"),
            pl.col("maturity").str.to_date("%d/%m/%Y"),
            brazilian_decimal("quantity").alias("quantity"),
            brazilian_decimal("value").alias("value"),
        )
    )
    if "unit_price" in columns.values():
        return typed.with_columns(brazilian_decimal("unit_price").alias("unit_price"))
    return typed.with_columns(pl.lit(None, dtype=pl.Float64).alias("unit_price"))


def parse_flow(content: bytes, flow: str) -> pl.DataFrame:
    """Aggregate one flow CSV to a row per bond product, maturity and day.

    The unit price, when the source has one, is the average weighted by quantity. Where the source
    has none (buybacks) it stays null rather than being derived from the value.
    """
    weighted_price = (pl.col("unit_price") * pl.col("quantity")).sum() / pl.col("quantity").sum()
    return (
        _typed_rows(content, flow)
        .group_by("bond_type", "maturity", "date")
        .agg(
            pl.col("quantity").sum(),
            pl.col("value").sum(),
            pl.when(pl.col("unit_price").is_not_null().any())
            .then(weighted_price)
            .alias("unit_price"),
        )
        .with_columns(
            family_of_tesouro_product(pl.col("bond_type")).alias("bond_family"),
            pl.lit(flow).alias("flow"),
        )
        .with_columns(bond_key(pl.col("bond_family"), pl.col("maturity")).alias("bond_key"))
        .select(FLOW_COLUMNS)
        .sort("bond_key", "date")
    )


def _flow_csv_url(dataset_id: str, resource_name: str) -> str:
    resp = http.get(
        f"{CKAN}/package_show", params={"id": dataset_id}, headers=HEADERS, timeout=30
    )
    resp.raise_for_status()
    resources = resp.json()["result"]["resources"]
    for resource in resources:
        is_csv = str(resource.get("format", "")).upper() == "CSV"
        if is_csv and resource_name.lower() in str(resource.get("name", "")).lower():
            return resource["url"]
    raise TesouroFlowError(f"dataset {dataset_id} has no CSV resource named like {resource_name!r}")


def ingest_tesouro_flows(series: Series) -> dict:
    extra = series.extra
    flow = extra.get("flow")
    if flow not in _COLUMNS_BY_FLOW:
        raise ValueError(
            f"series '{series.key}' needs flow: {' | '.join(_COLUMNS_BY_FLOW)}, got {flow!r}"
        )
    dataset_id = extra.get("dataset_id")
    resource_name = extra.get("resource_name")
    if not dataset_id or not resource_name:
        raise ValueError(
            f"series '{series.key}' has handler tesouro_flows but no dataset_id or resource_name"
        )

    response = http.get(_flow_csv_url(dataset_id, resource_name), headers=HEADERS, timeout=180)
    response.raise_for_status()
    df = parse_flow(response.content, flow)
    log.info(
        "tesouro_flow_fetched", series=series.key, rows=df.height, bonds=df["bond_key"].n_unique()
    )
    return land_bronze(series, df)
