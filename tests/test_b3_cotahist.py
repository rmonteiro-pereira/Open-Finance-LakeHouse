from datetime import date

import pytest
from structlog.testing import capture_logs

from ofl.ingestion import b3_cotahist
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
