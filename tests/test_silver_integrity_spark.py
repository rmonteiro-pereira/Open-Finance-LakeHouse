"""Local Delta regressions, enabled explicitly with OFL_TEST_SPARK=1."""

import os
import sys
from datetime import date, datetime

import pytest

from ofl.registry import Registry, load_registry
from ofl.transform.spark import silver

pytestmark = pytest.mark.skipif(os.getenv("OFL_TEST_SPARK") != "1", reason="local Spark extra")


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip  # noqa: PLC0415 - Spark tests are opt-in.
    from pyspark.sql import SparkSession  # noqa: PLC0415 - Spark tests are opt-in.

    os.environ["PYSPARK_PYTHON"] = sys.executable
    root = tmp_path_factory.mktemp("spark-integrity")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("silver-integrity")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.warehouse.dir", str(root / "warehouse"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def lake(monkeypatch, tmp_path):
    monkeypatch.setattr(
        silver, "bronze_uri", lambda fact, key: str(tmp_path / "bronze" / fact / key)
    )
    monkeypatch.setattr(silver, "silver_uri", lambda table: str(tmp_path / "silver" / table))
    return tmp_path


def _registry(*keys):
    original = load_registry()
    return Registry(version=original.version, series={key: original.series[key] for key in keys})


def _write(spark, path, rows, schema):
    spark.createDataFrame(rows, schema).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(str(path))


def _observations(spark, path, rows):
    records = [
        (key, day, value, "bacen_sgs", datetime(2026, 12, 4), "seed") for key, day, value in rows
    ]
    _write(spark, path, records, silver._FACT_OBSERVATION_DDL)


def _treasury_quote(maturity, rate, loaded_at):
    return (
        "Tesouro Prefixado",
        maturity,
        date(2026, 12, 16),
        rate,
        rate,
        900.0,
        890.0,
        "tesouro_direto",
        loaded_at,
        loaded_at.isoformat(),
    )


@pytest.mark.parametrize("existing_maturity", [date(2028, 1, 1), None])
def test_treasury_preserves_maturities_and_replays_null_maturity(spark, lake, existing_maturity):
    key = "tesouro_direto"
    target = lake / "silver/fact_treasury"
    older = datetime(2026, 12, 16)
    newer = datetime(2026, 12, 17)
    _write(
        spark,
        target,
        [_treasury_quote(existing_maturity, 9.0, older)],
        silver._FACT_TREASURY_DDL,
    )
    quotes = [
        _treasury_quote(date(2028, 1, 1), 10.0, older),
        _treasury_quote(date(2028, 1, 1), 11.0, newer),
        _treasury_quote(date(2032, 1, 1), 12.0, newer),
        _treasury_quote(None, 13.0, older),
        _treasury_quote(None, 14.0, newer),
    ]
    bronze_rows = [quote + (key, "renda_fixa") for quote in quotes]
    schema = silver._FACT_TREASURY_DDL + ", series_id STRING, domain STRING"
    _write(spark, lake / "bronze/treasury" / key, bronze_rows, schema)
    expected_rates = {date(2028, 1, 1): 11.0, date(2032, 1, 1): 12.0, None: 14.0}

    for _ in range(2):
        result = silver.conform_treasury(spark, _registry(key))
        actual = spark.read.format("delta").load(str(target)).collect()
        assert result["merged"] == len(actual) == len(expected_rates)
        assert {row.maturity: row.sell_rate for row in actual} == expected_rates
        assert all(row.ingested_at == newer for row in actual)


def test_reserves_reconcile_complete_daily_snapshot_and_retry(spark, lake):
    key = "reservas_internacionais"
    target = lake / "silver/fact_observation"
    _observations(
        spark,
        target,
        [
            (key, date(2024, 1, 1), 1.0),
            (key, date(2025, 1, 2), 2.0),
            ("selic", date(2025, 1, 1), 9.0),
        ],
    )
    bronze = lake / "bronze/observation" / key
    schema = (
        silver._FACT_OBSERVATION_DDL + ", sgs_id INT, snapshot_complete BOOLEAN, snapshot_rows LONG"
    )
    rows = [
        (key, day, value, "bacen_sgs", datetime(2026, 12, 4), "daily", 13621, True, 3)
        for day, value in [
            (date(2025, 1, 1), 10.0),
            (date(2025, 1, 2), 20.0),
            (date(2025, 1, 3), 30.0),
        ]
    ]
    _write(spark, bronze, rows, schema)
    for _ in range(2):
        silver.conform_observations(spark, _registry(key))
        actual = {
            (row.series_id, row.date): row.value
            for row in spark.read.format("delta").load(str(target)).collect()
        }
        assert actual == {
            (key, date(2025, 1, 1)): 10.0,
            (key, date(2025, 1, 2)): 20.0,
            (key, date(2025, 1, 3)): 30.0,
            ("selic", date(2025, 1, 1)): 9.0,
        }


@pytest.mark.parametrize("announced_rows", [2, 3], ids=["whole load", "a value came empty"])
def test_reserves_day_kept_from_an_older_load_needs_a_whole_newest_load(spark, lake, announced_rows):
    key = "reservas_internacionais"
    target = lake / "silver/fact_observation"
    _observations(spark, target, [(key, date(2024, 1, 1), 1.0), (key, date(2025, 1, 2), 2.0)])
    schema = (
        silver._FACT_OBSERVATION_DDL + ", sgs_id INT, snapshot_complete BOOLEAN, snapshot_rows LONG"
    )
    older, newer = datetime(2026, 12, 4), datetime(2026, 12, 5)
    kept_from_a_load_of_three = (key, date(2025, 1, 2), 20.0, "bacen_sgs", older, "older", 13621, True, 3)
    newest_load = [
        (key, date(2025, 1, day), value, "bacen_sgs", newer, "newer", 13621, True, announced_rows)
        for day, value in [(1, 10.0), (3, 30.0)]
    ]
    bronze = lake / "bronze/observation" / key
    _write(spark, bronze, [kept_from_a_load_of_three, *newest_load], schema)

    silver.conform_observations(spark, _registry(key))
    rows = spark.read.format("delta").load(str(target)).collect()
    reconciled = {"2025-01-01": 10.0, "2025-01-02": 20.0, "2025-01-03": 30.0}
    as_before = {"2024-01-01": 1.0, "2025-01-02": 2.0}
    expected = reconciled if announced_rows == len(newest_load) else as_before
    assert {row.date.isoformat(): row.value for row in rows} == expected


@pytest.mark.parametrize(
    "state", ["missing", "empty", "legacy", "wrong_id", "incomplete", "truncated"]
)
def test_untrusted_reserves_do_not_change_existing_silver(spark, lake, state):
    key = "reservas_internacionais"
    target = lake / "silver/fact_observation"
    _observations(spark, target, [(key, date(2025, 1, 1), 1.0), (key, date(2025, 1, 2), 2.0)])
    bronze = lake / "bronze/observation" / key
    record = (key, date(2025, 1, 2), 99.0, "bacen_sgs", datetime(2026, 12, 4), "daily")
    if state == "legacy":
        _write(spark, bronze, [record], silver._FACT_OBSERVATION_DDL)
    elif state != "missing":
        schema = (
            silver._FACT_OBSERVATION_DDL
            + ", sgs_id INT, snapshot_complete BOOLEAN, snapshot_rows LONG"
        )
        rows = []
        if state != "empty":
            identity = 3545 if state == "wrong_id" else 13621
            snapshot_rows = 2 if state == "truncated" else 1
            rows.append(record + (identity, state != "incomplete", snapshot_rows))
        _write(spark, bronze, rows, schema)
    _observations(spark, lake / "bronze/observation/selic", [("selic", date(2025, 1, 2), 0.2)])
    silver.conform_observations(spark, _registry(key, "selic"))
    actual = {
        (row.series_id, row.date): row.value
        for row in spark.read.format("delta").load(str(target)).collect()
    }
    assert actual == {
        (key, date(2025, 1, 1)): 1.0,
        (key, date(2025, 1, 2)): 2.0,
        ("selic", date(2025, 1, 2)): 0.2,
    }


def _prices(spark, path, rows):
    records = [
        (
            symbol,
            date(2024, 3, 5),
            opening,
            39.0,
            None,
            closing,
            volume,
            "b3_cotahist",
            datetime(2026, 12, day),
            f"load-{day}",
        )
        for symbol, opening, closing, volume, day in rows
    ]
    _write(spark, path, records, silver._FACT_SECURITY_PRICE_DDL)


def test_cotahist_replay_preserves_known_fields_and_applies_corrections(spark, lake):
    bronze = lake / "bronze/security_price/b3_cotahist"
    target = lake / "silver/fact_security_price"
    registry = _registry("b3_cotahist")
    _prices(spark, bronze, [("PETR4", 38.0, 38.8, 500.0, 1)])
    silver.conform_security_prices(spark, registry)
    _prices(spark, bronze, [("PETR4", None, 40.0, None, 2), ("VALE3", None, 60.0, 20.0, 2)])
    for _ in range(2):
        silver.conform_security_prices(spark, registry)
        actual = {
            row.symbol: (row.open, row.close, row.volume, row.low)
            for row in spark.read.format("delta").load(str(target)).collect()
        }
        assert actual == {"PETR4": (38.0, 40.0, 500.0, None), "VALE3": (None, 60.0, 20.0, None)}


def test_cotahist_dedup_keeps_older_known_fields_in_bronze(spark, lake):
    bronze = lake / "bronze/security_price/b3_cotahist"
    _prices(spark, bronze, [("PETR4", 38.0, 38.8, 500.0, 1), ("PETR4", None, 40.0, None, 2)])
    silver.conform_security_prices(spark, _registry("b3_cotahist"))
    row = spark.read.format("delta").load(str(lake / "silver/fact_security_price")).first()
    assert (row.open, row.close, row.volume, row.low) == (38.0, 40.0, 500.0, None)


def test_a_fund_that_moved_from_yahoo_to_b3_has_one_history(spark, lake):
    yahoo = lake / "bronze/security_price/yahoo_etf"
    b3 = lake / "bronze/security_price/b3_cotahist"
    last_yahoo_day, first_b3_day = date(2026, 12, 17), date(2026, 12, 18)
    before_the_move, after_the_move = datetime(2026, 12, 18), datetime(2026, 12, 24)

    def price(day, closing, source, loaded_at):
        return ("BOVA11.SA", day, 10.0, 12.0, 9.0, closing, 500.0, source, loaded_at, source)

    kept = price(last_yahoo_day, 10.5, "yahoo", before_the_move)
    without_close = price(first_b3_day, None, "yahoo", before_the_move)
    _write(spark, yahoo, [kept, without_close], silver._FACT_SECURITY_PRICE_DDL)
    silver.conform_security_prices(spark, _registry("yahoo_etf"))

    from_b3 = price(first_b3_day, 11.0, "b3_cotahist", after_the_move)
    _write(spark, b3, [from_b3], silver._FACT_SECURITY_PRICE_DDL)
    # Bronze may still hold Yahoo's row of that day, or have dropped it: silver ends the same.
    for yahoo_rows in ([kept, without_close], [kept]):
        _write(spark, yahoo, yahoo_rows, silver._FACT_SECURITY_PRICE_DDL)
        silver.conform_security_prices(spark, _registry("yahoo_etf", "b3_cotahist"))
        stored = spark.read.format("delta").load(str(lake / "silver/fact_security_price"))
        history = [(row.date, row.close, row.source) for row in stored.orderBy("date").collect()]
        assert history == [
            (last_yahoo_day, 10.5, "yahoo"),
            (first_b3_day, 11.0, "b3_cotahist"),
        ]


def test_empty_reserves_fetch_preserves_bronze_and_silver(monkeypatch, spark, lake):
    from ofl.ingestion import bacen, landing  # noqa: PLC0415 - Keep optional runtime tests local.

    key = "reservas_internacionais"
    registry = _registry(key)
    bronze = lake / "bronze/observation" / key
    target = lake / "silver/fact_observation"
    day = date(2025, 1, 2)
    schema = (
        silver._FACT_OBSERVATION_DDL + ", sgs_id INT, snapshot_complete BOOLEAN, snapshot_rows LONG"
    )
    rows = [(key, day, 20.0, "bacen_sgs", datetime(2026, 12, 4), "complete", 13621, True, 1)]
    _write(spark, bronze, rows, schema)
    _observations(spark, target, [(key, day, 20.0)])
    previous = spark.read.format("delta").load(str(bronze)).collect()
    monkeypatch.setattr(landing, "bronze_uri", lambda *_args: str(bronze))
    monkeypatch.setattr(landing, "delta_storage_options", dict)
    monkeypatch.setattr(bacen, "_get_window", lambda *_args: ("empty", None))
    with pytest.raises(RuntimeError, match="13621.*empty"):
        bacen.ingest_bacen_sgs(registry.series[key])
    assert spark.read.format("delta").load(str(bronze)).collect() == previous
    silver.conform_observations(spark, registry)
    actual = [
        (row.date, row.value) for row in spark.read.format("delta").load(str(target)).collect()
    ]
    assert actual == [(day, 20.0)]


def _trade(day, quantity, loaded_at, load_id):
    """One bond trade whose source left the ISIN blank, in the column order of the silver fact."""
    row = {
        "date": day,
        "acronym": "NTN-B",
        "bond_family": "NTN-B Principal",
        "selic_code": "760198",
        "isin": None,
        "issue_date": date(2024, 9, 23),
        "maturity": date(2060, 8, 15),
        "bond_key": "NTN-B Principal:2060-08-15",
        "trades": 1,
        "quantity": quantity,
        "value": 1.0,
        "value_is_derived": True,
        "price_min": 1.0,
        "price_avg": 1.0,
        "price_max": 1.0,
        "price_backing": 1.0,
        "par_value": None,
        "rate_min": None,
        "rate_avg": None,
        "rate_max": None,
        "brokered_trades": 0,
        "brokered_quantity": 0,
        "source": "bacen_demab",
        "ingested_at": loaded_at,
        "load_id": load_id,
    }
    return tuple(row.values())


def test_two_appends_of_the_same_month_leave_one_row_per_trade_key(spark, lake):
    key = "bacen_demab_trades"
    bronze = lake / "bronze/bond_trade" / key
    first_run = datetime(2026, 12, 15)
    second_run = datetime(2026, 12, 16)
    day = date(2024, 9, 25)
    # The ISIN is blank in the source for this bond, so the two runs must still meet on the key.
    _write(spark, bronze, [_trade(day, 1, first_run, "run1")], silver._FACT_BOND_TRADE_DDL)
    second = spark.createDataFrame(
        [_trade(day, 2, second_run, "run2")], silver._FACT_BOND_TRADE_DDL
    )
    second.write.format("delta").mode("append").save(str(bronze))

    for _ in range(2):
        silver.conform_bond_trades(spark, _registry(key))

    rows = spark.read.format("delta").load(str(lake / "silver/fact_bond_trade")).collect()
    assert len(rows) == 1
    assert rows[0].quantity == 2
