"""Rules that hold for every test of the suite."""

import functools

import deltalake
import polars as pl


def _refuse_polars_frames(write_deltalake):
    """Fail any test in which code hands a polars frame directly to the Delta writer.

    Polars 1.43.1 swapped long text values on that path, without an error. Converting with `.to_arrow()` first was not affected.
    """

    @functools.wraps(write_deltalake)
    def checked_write(table_or_uri, data, *args, **options):
        if isinstance(data, (pl.DataFrame, pl.LazyFrame, pl.Series)):
            raise AssertionError("convert the polars frame with .to_arrow() before write_deltalake")
        return write_deltalake(table_or_uri, data, *args, **options)

    return checked_write


def pytest_configure():
    """Replace the writer before any test module imports it, so modules that import it by name get the check too."""
    deltalake.write_deltalake = _refuse_polars_frames(deltalake.write_deltalake)
