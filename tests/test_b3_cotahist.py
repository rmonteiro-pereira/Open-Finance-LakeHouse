import io
import zipfile
from datetime import date

import polars as pl
import pytest
import requests
from deltalake import DeltaTable
from structlog.testing import capture_logs

from ofl import cli
from ofl.ingestion import b3_cotahist, landing, run_ingestion
from ofl.ingestion.b3_cotahist import parse_cotahist
from ofl.platform.http import SourceRefusedError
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
    monkeypatch.setattr(b3_cotahist, "_download", lambda _name: raw)
    monkeypatch.setattr(b3_cotahist, "_file_names", lambda _extra: ["COTAHIST_A2024.ZIP"])
    landed = []
    monkeypatch.setattr(
        b3_cotahist, "land_bronze", lambda _series, frame, **_kwargs: landed.append(frame)
    )
    b3_cotahist.ingest_b3_cotahist(load_registry().series["b3_cotahist"])
    assert landed[0].select("symbol", "open", "close", "volume").rows() == [
        ("PETR4", 38.0, 40.0, 5_000_000)
    ]


# The run asks for these three files, oldest first.
FILES = [f"COTAHIST_A{year}.ZIP" for year in range(date.today().year - 2, date.today().year + 1)]
SERIES = "b3_cotahist"


def _zip_of(text):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("COTAHIST.TXT", text)
    return buffer.getvalue()


class _Site:
    """B3's site of yearly files. ``answers`` holds what each file gets in turn; without one, a good ZIP."""

    def __init__(self):
        self.answers = {}
        self.asked = []

    def send(self, request, **_options):
        name = request.url.rsplit("/", 1)[-1]
        self.asked.append(name)
        waiting = self.answers.get(name)
        answer = waiting.pop(0) if waiting else (200, _zip_of(_record()))
        if isinstance(answer, Exception):
            raise answer
        response = requests.Response()
        response.status_code, body = answer
        response.raw = io.BytesIO(body)
        response.url = request.url
        response.request = request
        return response


@pytest.fixture
def site(monkeypatch):
    fake = _Site()
    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", fake.send)
    monkeypatch.setattr(b3_cotahist.time, "sleep", lambda _seconds: None)
    return fake


@pytest.fixture
def stored_rows(monkeypatch, tmp_path):
    """Start with one stored price that the invented files do not bring; gives a reader of the table."""
    monkeypatch.delenv("OFL_PUSHGATEWAY_URL", raising=False)
    monkeypatch.setattr(landing, "bronze_uri", lambda _fact, key: str(tmp_path / key))
    monkeypatch.setattr(landing, "delta_storage_options", dict)
    already_stored = b3_cotahist._select(parse_cotahist(_record().encode()), {}).with_columns(
        pl.lit("OLD3").alias("symbol")
    )
    landing.land_bronze(load_registry().series[SERIES], already_stored)

    def read():
        return pl.from_arrow(DeltaTable(str(tmp_path / SERIES)).to_pyarrow_table())

    return read


def _collect():
    return run_ingestion(load_registry().series[SERIES])


PAGE = b"\n<!DOCTYPE html><html><body>Acesso negado</body></html>"


@pytest.mark.parametrize("refused", [FILES[0], FILES[1]], ids=["first file", "second file"])
@pytest.mark.parametrize(
    "answer", [(401, b""), (403, PAGE), (429, b""), (200, PAGE)], ids=["401", "403", "429", "page"]
)
def test_a_refusal_stops_the_run_and_leaves_the_stored_rows(site, stored_rows, refused, answer):
    before = stored_rows()
    site.answers = {refused: [answer]}
    with pytest.raises(SourceRefusedError, match=refused):
        _collect()
    # The refused file is asked for once, and the files after it never.
    assert site.asked == FILES[: FILES.index(refused) + 1]
    assert stored_rows().equals(before)


@pytest.mark.parametrize(
    "passing_error",
    [(503, PAGE), (200, _zip_of(_record())[:-30]), requests.ConnectionError("reset")],
    ids=["server error", "damaged ZIP", "connection lost"],
)
def test_a_passing_error_is_tried_three_times(site, stored_rows, passing_error):
    site.answers = {FILES[1]: [passing_error, passing_error]}
    _collect()
    assert site.asked == [FILES[0], FILES[1], FILES[1], FILES[1], FILES[2]]
    assert stored_rows()["symbol"].to_list() == ["PETR4"]


def test_an_error_that_lasts_fails_the_run_and_leaves_the_stored_rows(site, stored_rows):
    before = stored_rows()
    site.answers = {FILES[1]: [(503, b"")] * 3}
    with pytest.raises(requests.HTTPError, match="503"):
        _collect()
    assert site.asked == [FILES[0], FILES[1], FILES[1], FILES[1]]
    assert stored_rows().equals(before)


def test_a_file_that_does_not_exist_is_asked_for_once(site, stored_rows):
    site.answers = {FILES[2]: [(404, PAGE)]}
    with pytest.raises(requests.HTTPError, match="404"):
        _collect()
    assert site.asked == FILES


def test_a_bad_day_for_every_file_stays_under_the_request_limit(site, stored_rows):
    site.answers = {name: [(503, b""), (503, b"")] for name in FILES}
    _collect()
    assert len(site.asked) == len(FILES) * b3_cotahist._TRIES


def test_the_command_ends_with_the_refusal(site, stored_rows, monkeypatch):
    monkeypatch.setattr(cli, "configure_logging", lambda: None)
    site.answers = {FILES[0]: [(403, b"")]}
    with pytest.raises(SourceRefusedError, match="HTTP 403"):
        cli.main(["ingest", "--series", SERIES])
    assert site.asked == FILES[:1]
