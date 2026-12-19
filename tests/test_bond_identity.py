"""Shared retail identities join quotes and flows without changing source names."""

from datetime import date
from pathlib import Path

import duckdb
import polars as pl

from ofl.bond_identity import bond_family_table, bond_key, family_of_tesouro_product

MODELS = Path(__file__).parents[1] / "ofl" / "transform" / "gold" / "models"


def test_rendamais_quotes_and_flows_share_a_key_without_changing_other_bonds():
    quote_name = "Tesouro Renda+ Aposentadoria Extra"
    flow_name = "Tesouro RendA+"
    other_names = [
        "Tesouro Prefixado",
        "Tesouro Prefixado com Juros Semestrais",
        "Tesouro IPCA+ com Juros Semestrais",
        "Tesouro IPCA+",
        "Tesouro Selic",
        "Tesouro IGPM+ com Juros Semestrais",
        "Tesouro Educa+",
        "Tesouro Reserva",
        "Unknown product",
    ]
    names = [quote_name, *other_names]
    maturity = date(2064, 12, 15)
    quotes = pl.DataFrame(
        {
            "bond": names,
            "maturity": [maturity] * len(names),
            "date": [date(2026, 1, 2)] * len(names),
            "sell_rate": [7.0] * len(names),
            "buy_rate": [6.9] * len(names),
            "sell_price": [100.0] * len(names),
            "source": ["tesouro_direto"] * len(names),
        }
    )
    flows = (
        pl.DataFrame(
            {
                "bond_type": [flow_name, flow_name, *other_names],
                "maturity": [maturity] * (len(names) + 1),
                "date": [date(2026, 1, 2)] * (len(names) + 1),
                "flow": ["buyback", "sale", *(["sale"] * len(other_names))],
                "quantity": [2.0, 3.0, *([1.0] * len(other_names))],
                "value": [20.0, 30.0, *([10.0] * len(other_names))],
                "unit_price": [None, 10.0, *([10.0] * len(other_names))],
            }
        )
        .with_columns(
            family_of_tesouro_product(pl.col("bond_type")).alias("bond_family"),
        )
        .with_columns(
            bond_key(pl.col("bond_family"), pl.col("maturity")).alias("bond_key"),
        )
    )
    with duckdb.connect() as connection:
        connection.register("fact_treasury", quotes.to_arrow())
        connection.register("fact_treasury_flow", flows.to_arrow())
        families = bond_family_table()
        # The old map on identical inputs exposes accidental row loss or multiplication.
        connection.register(
            "dim_bond_family",
            families.filter(pl.col("tesouro_product") != quote_name).to_arrow(),
        )
        old_quotes = connection.execute((MODELS / "mart_yield_curve.sql").read_text()).pl()
        old_flows = connection.execute((MODELS / "mart_treasury_flow_daily.sql").read_text()).pl()
        connection.register("dim_bond_family", families.to_arrow())
        new_quotes = connection.execute((MODELS / "mart_yield_curve.sql").read_text()).pl()
        new_flows = connection.execute((MODELS / "mart_treasury_flow_daily.sql").read_text()).pl()

    expected_key = "Tesouro RendA+:2064-12-15"
    assert new_quotes.height == old_quotes.height == len(names)
    assert new_flows.height == old_flows.height == len(names)
    assert new_quotes.filter(pl.col("bond") != quote_name).equals(
        old_quotes.filter(pl.col("bond") != quote_name)
    )
    assert new_flows.equals(old_flows)
    assert new_quotes.filter(pl.col("bond") == quote_name)["bond_key"].to_list() == [expected_key]
    renda_flow = new_flows.filter(pl.col("bond_key") == expected_key).row(0, named=True)
    assert renda_flow["bond_type"] == flow_name
    assert renda_flow["bond_family"] == flow_name
    assert {
        name: renda_flow[name]
        for name in ("sale_quantity", "sale_value", "buyback_quantity", "buyback_value")
    } == {
        "sale_quantity": 3.0,
        "sale_value": 30.0,
        "buyback_quantity": 2.0,
        "buyback_value": 20.0,
    }
    assert new_quotes.filter(pl.col("bond") == "Tesouro Prefixado")["bond_key"].item() == (
        "LTN:2064-12-15"
    )
