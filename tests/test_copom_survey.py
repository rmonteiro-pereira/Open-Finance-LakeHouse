"""The open table of the Focus survey per Copom meeting, from real answers of the central bank."""

import json
from datetime import date
from pathlib import Path

import duckdb
import polars as pl
import pytest

from ofl.ingestion.bacen_focus import parse_meeting_expectations
from ofl.publish import UNRELEASED_MARTS, LocalTarget, mart_tier, publish
from ofl.registry import load_registry
from ofl.transform.gold.computed_tables import register_copom_meetings
from ofl.transform.gold.runner import SELF_WITHHELD_MARTS, _check_sql, _model_sql

MART = "mart_copom_survey"
CHECK = "assert_copom_survey_has_one_forecast_per_meeting"
SAMPLE = json.loads((Path(__file__).parent / "fixtures/copom/focus_selic_sample.json").read_text())
FIRST_SURVEY = date(2025, 11, 17)


def _con(survey: pl.DataFrame) -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    register_copom_meetings(connection)
    connection.register("fact_copom_expectation", survey.to_arrow())
    connection.register(MART, connection.execute(_model_sql(MART)).to_arrow_table())
    return connection


@pytest.fixture
def con():
    connection = _con(parse_meeting_expectations(SAMPLE))
    yield connection
    connection.close()


def test_each_forecast_keeps_its_range_and_the_day_it_became_public(con):
    row = con.execute(
        f"SELECT published_date, meeting_date, median, minimum, maximum, respondents FROM {MART} "
        "WHERE survey_date = ? AND meeting = 'R1/2026'",
        [FIRST_SURVEY],
    ).fetchone()
    assert row == (date(2025, 11, 24), date(2026, 1, 28), 14.75, 13.75, 15.0, 139)
    assert con.execute(f"SELECT count(*) FROM {MART}").fetchone() == (len(SAMPLE),)


def test_a_meeting_has_a_date_only_once_its_calendar_was_public(con):
    def dated(survey_day):
        rows = con.execute(
            f"SELECT right(meeting, 4), count(meeting_date) FROM {MART} WHERE survey_date = ? GROUP BY 1",
            [survey_day],
        ).fetchall()
        return {year: count > 0 for year, count in rows}

    # The calendar of 2027 came out in June 2026, and the one of 2028 is not public yet.
    assert dated(FIRST_SURVEY) == {"2025": True, "2026": True, "2027": False}
    assert dated(date(2026, 12, 11)) == {"2027": True, "2028": False}


@pytest.mark.parametrize(
    ("tampered", "reason"),
    [
        ("SELECT * FROM {mart} UNION ALL SELECT * FROM {mart}", "repeated_forecast"),
        (
            "SELECT * REPLACE (survey_date AS published_date) FROM {mart}",
            "published_before_it_was_taken",
        ),
        ("SELECT * REPLACE (maximum + 1 AS median) FROM {mart}", "median_outside_the_range"),
    ],
)
def test_the_check_finds_each_mistake(con, tampered, reason):
    assert MART in SELF_WITHHELD_MARTS
    assert con.execute(_check_sql(CHECK)).fetchall() == []
    con.register(MART, con.execute(tampered.format(mart=MART)).to_arrow_table())
    assert {row[-1] for row in con.execute(_check_sql(CHECK)).fetchall()} == {reason}


def test_the_table_is_an_open_file_with_its_series_in_the_catalog(con, tmp_path):
    registry = load_registry()
    assert MART not in UNRELEASED_MARTS
    assert mart_tier(MART, registry) == "open"
    manifest = publish(
        con,
        LocalTarget(tmp_path),
        registry=registry,
        relation=lambda _layer, table: table,
        run_id="r1",
    )
    [entry] = [mart for mart in manifest["marts"] if mart["name"] == MART]
    assert (entry["redistribution"], entry["download"]) == ("open", True)
    assert (entry["date_column"], entry["min_date"]) == ("survey_date", str(FIRST_SURVEY))
    # The API refuses a release in which an open table names a series that the catalog does not have.
    catalog = json.loads((tmp_path / manifest["catalog"]).read_text())["series"]
    listed = {series["key"]: series for series in catalog}
    [series] = entry["inputs"]
    assert listed[series]["redistribution"] == "open"
    assert listed[series]["rows"] is None
    assert entry["attribution"][series]["license"] == "ODbL-1.0"
