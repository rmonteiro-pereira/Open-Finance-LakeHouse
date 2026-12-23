import io
import zipfile
from datetime import date

import polars as pl
import pytest
import requests
from deltalake import DeltaTable
from structlog.testing import capture_logs

from ofl.ingestion import b3_cotahist, landing
from ofl.ingestion.b3_cotahist import parse_cotahist
from ofl.registry import load_registry

# One COTAHIST detail record (TIPREG=01), built field-by-field to the official
# 245-byte layout. Numeric fields are zero-filled; text fields are space-padded.
_FIELDS = [
    ("01", 2),  # TIPREG
    ("20240305", 8),  # DATA
    ("02", 2),  # CODBDI (round lot)
    ("PETR4", 12),  # CODNEG
    ("010", 3),  # TPMERC (cash)
    ("PETROBRAS", 12),  # NOMRES
    ("PN", 10),  # ESPECI
    ("", 3),  # PRAZOT
    ("R$", 4),  # MODREF
    ("0000000003800", 13),  # PREABE 38.00
    ("0000000003900", 13),  # PREMAX 39.00
    ("0000000003750", 13),  # PREMIN 37.50
    ("0000000003850", 13),  # PREMED
    ("0000000003880", 13),  # PREULT 38.80
    ("0000000003879", 13),  # PREOFC
    ("0000000003881", 13),  # PREOFV
    ("01234", 5),  # TOTNEG 1234
    ("000000000005000000", 18),  # QUATOT 5,000,000
    ("000000019400000000", 18),  # VOLTOT 194,000,000.00
    ("0000000000000", 13),  # PREEXE
    ("0", 1),  # INDOPC
    ("99991231", 8),  # DATVEN
    ("0000001", 7),  # FATCOT 1
    ("0000000000000", 13),  # PTOEXE
    ("BRPETRACNPR6", 12),  # CODISI
    ("100", 3),  # DISMES
]


def _record() -> str:
    line = "".join(v.rjust(w, "0") if v.isdigit() else v.ljust(w) for v, w in _FIELDS)
    assert len(line) == 245, len(line)
    return line


def test_parse_round_lot_record():
    df = parse_cotahist((_record() + "\r\n").encode("latin-1"))
    assert df.height == 1
    r = df.row(0, named=True)
    assert r["symbol"] == "PETR4"
    assert r["codbdi"] == "02"
    assert r["tpmerc"] == "010"
    assert r["date"] == date(2024, 3, 5)
    assert (r["open"], r["high"], r["low"], r["close"]) == (38.00, 39.00, 37.50, 38.80)
    assert r["volume"] == 5_000_000
    assert r["volume_brl"] == 194_000_000.00
    assert r["trades"] == 1234
    assert r["fatcot"] == 1


def test_header_and_trailer_skipped():
    header = "00" + " " * 243
    trailer = "99" + " " * 243
    df = parse_cotahist((header + "\r\n" + trailer + "\r\n").encode("latin-1"))
    assert df.height == 0


def test_years_back_rolls_with_the_calendar(monkeypatch):
    from datetime import date as real_date

    from ofl.ingestion import b3_cotahist

    class _Date(real_date):
        @classmethod
        def today(cls):
            return cls(2027, 1, 4)

    monkeypatch.setattr(b3_cotahist, "date", _Date)
    assert b3_cotahist._file_names({"years_back": 2}) == [
        "COTAHIST_A2025.ZIP",
        "COTAHIST_A2026.ZIP",
        "COTAHIST_A2027.ZIP",
    ]
    assert b3_cotahist._file_names({"years_back": 0}) == ["COTAHIST_A2027.ZIP"]


def test_malformed_price_is_null_and_counted():
    valid_record = _record()
    malformed_price = "00000000X3800"
    malformed_record = valid_record[:56] + malformed_price + valid_record[69:]
    raw = (valid_record + "\r\n" + malformed_record + "\r\n").encode("latin-1")

    with capture_logs() as events:
        frame = parse_cotahist(raw)

    assert frame.height == len([valid_record, malformed_record])
    assert frame["open"].to_list() == [38.0, None]
    assert frame["close"].to_list() == pytest.approx([38.8, 38.8])
    assert events == [
        {
            "event": "b3_cotahist_invalid_number",
            "field": "open",
            "count": 1,
            "sample": [malformed_price],
            "log_level": "warning",
        }
    ]


def test_ingest_dedup_preserves_known_fields_and_sibling_corrections(monkeypatch):
    earlier = _record()
    corrected = earlier[:56] + "00000000X3800" + earlier[69:108] + "0000000004000" + earlier[121:]
    raw = (earlier + "\r\n" + corrected + "\r\n").encode("latin-1")
    monkeypatch.setattr(b3_cotahist, "_download", lambda _name, **_options: raw)
    monkeypatch.setattr(b3_cotahist, "_file_names", lambda _extra: ["COTAHIST_A2024.ZIP"])
    landed = []
    monkeypatch.setattr(
        b3_cotahist, "land_bronze", lambda _series, frame, **_kwargs: landed.append(frame)
    )
    b3_cotahist.ingest_b3_cotahist(load_registry().series["b3_cotahist"])
    assert landed[0].select("symbol", "open", "close", "volume").rows() == [
        ("PETR4", 38.0, 40.0, 5_000_000)
    ]


# The first weekday from 2 January 2027 on is Monday the 4th.
DECEMBER_31, JANUARY_1 = date(2026, 12, 31), date(2027, 1, 1)
FIRST_SESSION, DAY_AFTER = date(2027, 1, 4), date(2027, 1, 5)
LAST_DAY_OF_THE_MARGIN, FILE_IS_DUE = date(2027, 1, 10), date(2027, 1, 11)


def _records_of(*days):
    return "".join(_record().replace("20240305", f"{day:%Y%m%d}") + "\r\n" for day in days)


class _YearlyFiles:
    """B3's yearly files on an invented day: ``sessions`` holds the days each published year has."""

    def __init__(self):
        self.sessions = {year: [date(year, 3, 5)] for year in (2024, 2025, 2026)}
        self.asked = []

    def get(self, url, **_options):
        year = int(url[-8:-4])
        self.asked.append(year)
        response = requests.Response()
        response.url = url
        response.status_code = 200 if year in self.sessions else 404
        body = io.BytesIO()
        with zipfile.ZipFile(body, "w") as archive:
            archive.writestr("COTAHIST.TXT", _records_of(*self.sessions.get(year, [])))
        response._content = body.getvalue()
        return response


@pytest.fixture
def files(monkeypatch):
    fake = _YearlyFiles()
    monkeypatch.setattr(b3_cotahist.requests, "get", fake.get)
    return fake


@pytest.fixture
def collect_on(monkeypatch, tmp_path):
    """Run the registered series on an invented day; gives the days stored afterwards."""
    monkeypatch.delenv("OFL_PUSHGATEWAY_URL", raising=False)
    monkeypatch.setattr(landing, "bronze_uri", lambda _fact, key: str(tmp_path / key))
    monkeypatch.setattr(landing, "delta_storage_options", dict)
    series = load_registry().series["b3_cotahist"]

    def run(today):
        clock = type("Clock", (date,), {"today": classmethod(lambda _cls: today)})
        monkeypatch.setattr(b3_cotahist, "date", clock)
        b3_cotahist.ingest_b3_cotahist(series)
        stored = pl.from_arrow(DeltaTable(str(tmp_path / series.key)).to_pyarrow_table())
        return stored["date"].sort().to_list()

    return run


def test_the_oldest_year_stays_and_the_last_sessions_arrive_when_the_year_changes(files, collect_on):
    before = collect_on(DECEMBER_31)
    assert before == [date(2024, 3, 5), date(2025, 3, 5), date(2026, 3, 5)]

    last_session = date(2026, 12, 30)
    files.sessions[2026].append(last_session)
    files.asked.clear()
    assert collect_on(JANUARY_1) == [*before, last_session]
    assert files.asked == [2025, 2026, 2027]

    # On the first session the new file does not exist yet; the day after, it brings that session.
    assert collect_on(FIRST_SESSION) == [*before, last_session]
    files.sessions[2027] = [FIRST_SESSION]
    assert collect_on(DAY_AFTER) == [*before, last_session, FIRST_SESSION]


def test_a_year_that_is_asked_for_again_is_replaced_and_not_repeated(files, collect_on):
    collect_on(DECEMBER_31)
    corrected_day = date(2026, 3, 6)
    files.sessions[2026] = [corrected_day]
    assert collect_on(DECEMBER_31) == [date(2024, 3, 5), date(2025, 3, 5), corrected_day]


@pytest.mark.parametrize("today", [JANUARY_1, FIRST_SESSION, DAY_AFTER, LAST_DAY_OF_THE_MARGIN])
def test_the_new_file_may_be_missing_until_a_week_after_the_first_session(files, collect_on, today):
    with capture_logs() as logs:
        assert collect_on(today) == [date(2025, 3, 5), date(2026, 3, 5)]
    skipped = [entry["file"] for entry in logs if entry["event"] == "b3_cotahist_year_not_published"]
    assert skipped == ["COTAHIST_A2027.ZIP"]


@pytest.mark.parametrize(
    ("today", "missing_year"),
    [(FILE_IS_DUE, 2027), (DECEMBER_31, 2026), (JANUARY_1, 2026), (JANUARY_1, 2025)],
    ids=["new file is due", "current year in December", "last year", "two years ago"],
)
def test_any_other_missing_file_fails_the_run(files, collect_on, today, missing_year):
    files.sessions.setdefault(2027, [FIRST_SESSION])
    del files.sessions[missing_year]
    with pytest.raises(requests.HTTPError, match="404"):
        collect_on(today)


@pytest.mark.parametrize(
    ("year", "expected"),
    [(2026, date(2026, 1, 2)), (2027, date(2027, 1, 4)), (2028, date(2028, 1, 3))],
)
def test_the_first_session_is_the_second_of_january_or_the_monday_after_it(year, expected):
    assert b3_cotahist._first_session(year) == expected
