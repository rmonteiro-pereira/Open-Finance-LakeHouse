"""The Selic the Focus survey expects after each Copom meeting."""

import json
from datetime import date
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import deltalake
import polars as pl
import pytest
from pandera.errors import SchemaError

from ofl.ingestion import bacen_focus, landing
from ofl.ingestion.bacen_focus import parse_meeting_expectations, survey_publication_date
from ofl.registry import load_registry

# Real answers of three survey days: the first one collected and the last two Fridays.
SAMPLE = json.loads(
    (Path(__file__).parent / "fixtures" / "copom" / "focus_selic_sample.json").read_text()
)
MEETINGS_A_SURVEY = 16
KEY = "focus_selic_por_reuniao"


class _Answer:
    def __init__(self, rows):
        self.rows = rows

    def raise_for_status(self):
        return None

    def json(self):
        return {"value": self.rows}


@pytest.fixture
def collect(monkeypatch, tmp_path):
    """Run the registered series against stubbed answers; gives the landed frame and the requested URLs."""
    landed = []
    monkeypatch.setattr(landing, "bronze_uri", lambda _fact, key: str(tmp_path / key))
    monkeypatch.setattr(landing, "delta_storage_options", dict)
    monkeypatch.setattr(
        deltalake, "write_deltalake", lambda _uri, table, **_options: landed.append(table)
    )

    def run(rows):
        urls = []

        def answer(url, **_options):
            urls.append(url)
            return _Answer(rows)

        monkeypatch.setattr(bacen_focus.http, "get", answer)
        bacen_focus.ingest_bacen_focus(load_registry().series[KEY])
        return pl.from_arrow(landed[-1]), urls

    run.landed = landed
    return run


def _changed(**fields):
    return [SAMPLE[0] | fields, *SAMPLE[1:]]


def test_every_statistic_of_every_meeting_is_kept(collect):
    frame, _ = collect(SAMPLE)
    assert frame.height == len(SAMPLE)
    row = frame.filter(date=date(2025, 11, 17), meeting="R1/2026").row(0, named=True)
    assert (row["median"], row["minimum"], row["maximum"]) == (14.75, 13.75, 15.0)
    assert (row["mean"], row["std_dev"], row["respondents"]) == (14.7896, 0.2531, 139)
    assert set(frame.group_by("date").len()["len"]) == {MEETINGS_A_SURVEY}


def test_the_whole_history_is_read_again_with_the_thirty_day_base(collect):
    _, urls = collect(SAMPLE)
    assert len(urls) == 1
    assert urlparse(urls[0]).path.endswith("/ExpectativasMercadoSelic")
    query = parse_qs(urlparse(urls[0]).query)
    # A day has sixteen meetings, so the day alone would not keep the pages stable.
    assert query["$orderby"] == ["Data,Reuniao"]
    assert (
        query["$filter"][0] == "Indicador eq 'Selic' and baseCalculo eq 0 and Data ge '2025-11-17'"
    )


@pytest.mark.parametrize(
    ("survey_day", "published"),
    [
        (date(2026, 12, 14), date(2026, 12, 21)),  # a Monday waits for the next week
        (date(2026, 12, 18), date(2026, 12, 21)),
        (date(2026, 2, 13), date(2026, 2, 18)),  # Carnival Monday and Tuesday
        (date(2025, 4, 17), date(2025, 4, 22)),  # Tiradentes on the Monday after Easter
    ],
)
def test_a_survey_is_published_on_the_first_business_day_of_the_next_week(survey_day, published):
    assert survey_publication_date(survey_day) == published


@pytest.mark.parametrize(
    ("viewed_day", "latest_survey"),
    [(date(2026, 12, 18), date(2026, 12, 11)), (date(2026, 12, 21), date(2026, 12, 18))],
)
def test_a_day_sees_only_the_surveys_already_published(viewed_day, latest_survey):
    public = parse_meeting_expectations(SAMPLE).filter(pl.col("published_date") <= viewed_day)
    assert public["date"].max() == latest_survey


@pytest.mark.parametrize(
    "rows",
    [
        [*SAMPLE, SAMPLE[0]],  # the same day and meeting twice
        _changed(Mediana=99.0),  # median above the maximum
        _changed(numeroRespondentes=0),
        _changed(Reuniao="2027"),
        _changed(Maximo=130.0),
        _changed(Minimo=None),
    ],
)
def test_a_wrong_answer_never_reaches_storage(collect, rows):
    with pytest.raises((ValueError, SchemaError)):
        collect(rows)
    assert collect.landed == []


def test_an_empty_answer_keeps_the_previous_copy(collect):
    with pytest.raises(RuntimeError, match="no rows"):
        collect([])
    assert collect.landed == []
