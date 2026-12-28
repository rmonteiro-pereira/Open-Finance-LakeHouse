"""The check of `conftest.py` on the Delta writer sees what the collectors hand over."""

import deltalake
import polars as pl
import pytest

TEXTS = ["short", "a text longer than twelve characters"]


def test_a_polars_frame_is_refused(tmp_path):
    frame = pl.DataFrame({"text": TEXTS})
    with pytest.raises(AssertionError, match="to_arrow"):
        deltalake.write_deltalake(str(tmp_path / "table"), frame)


def test_long_texts_read_from_arrow_are_stored_unchanged(tmp_path):
    uri = str(tmp_path / "table")
    frame = pl.DataFrame(pl.DataFrame({"text": TEXTS}).to_arrow())
    deltalake.write_deltalake(uri, frame.to_arrow())
    assert deltalake.DeltaTable(uri).to_pyarrow_table()["text"].to_pylist() == TEXTS
