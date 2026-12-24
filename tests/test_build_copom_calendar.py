"""The copy of the Copom calendar that the site's loading page counts."""

import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).parents[1] / "tools/build_copom_calendar.py"
SPEC = importlib.util.spec_from_file_location("build_copom_calendar", SCRIPT)
build_copom_calendar = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(build_copom_calendar)


def test_the_site_has_the_meetings_of_the_source():
    written = build_copom_calendar.SITE_CALENDAR.read_text(encoding="utf-8")
    assert written == build_copom_calendar.site_calendar(), (
        "run `uv run python tools/build_copom_calendar.py` after a change in sources/copom_meetings.yml"
    )
    assert '"R1/2027": "2027-01-27"' in written
