"""The silver facts for bond trades, flows and Copom expectations must carry exactly the columns their handlers land."""

import re

import pytest

from ofl.ingestion.bacen_demab import TRADE_COLUMNS
from ofl.ingestion.bacen_focus import MEETING_EXPECTATION_COLUMNS
from ofl.ingestion.tesouro_flows import FLOW_COLUMNS
from ofl.registry import load_registry
from ofl.transform.spark import silver

LINEAGE_COLUMNS = ["source", "ingested_at", "load_id"]


def _ddl_names(ddl: str) -> list[str]:
    return re.findall(r"(?:^|, )(\w+) [A-Z]+", ddl)


@pytest.mark.parametrize(
    ("ddl", "selected", "handler_columns"),
    [
        (silver._FACT_BOND_TRADE_DDL, silver._BOND_TRADE_COLS, TRADE_COLUMNS),
        (silver._FACT_TREASURY_FLOW_DDL, silver._TREASURY_FLOW_COLS, FLOW_COLUMNS),
        (
            silver._FACT_COPOM_EXPECTATION_DDL,
            silver._COPOM_EXPECTATION_COLS,
            MEETING_EXPECTATION_COLUMNS,
        ),
    ],
)
def test_silver_columns_match_what_the_handler_lands(ddl, selected, handler_columns):
    assert selected == handler_columns
    assert _ddl_names(ddl) == [*handler_columns, *LINEAGE_COLUMNS]


def test_every_new_fact_is_declared_by_a_registered_series():
    facts = {series.fact for series in load_registry().active()}
    assert {"treasury_flow", "bond_trade", "copom_expectation"} <= facts


def test_bond_trades_are_keyed_without_the_isin_because_real_rows_have_none():
    assert "isin" not in silver._BOND_TRADE_KEYS
    assert set(silver._BOND_TRADE_KEYS) <= set(silver._BOND_TRADE_COLS)
