"""Write the Copom meeting dates that the site's loading page counts, from `sources/copom_meetings.yml`.

    uv run python tools/build_copom_calendar.py

Run it after each new calendar in the source. The site keeps this small copy because a loading page is drawn before
any data is read, and its browser code should not carry a YAML parser.
"""

import json
from pathlib import Path

from ofl.copom_calendar import load_copom_calendars

SITE_CALENDAR = Path(__file__).parents[1] / "web/cruzeiro/domain/copom-calendar.json"


def site_calendar() -> str:
    """The day of each meeting by its name in the Focus survey, for the years that the interest rate pages cover.

    Those are the years with a recorded announcement date.
    """
    dates = {
        name: meeting.date.isoformat()
        for calendar in load_copom_calendars()
        if calendar.published
        for name, meeting in calendar.named_meetings()
    }
    return json.dumps(dates, indent=2) + "\n"


if __name__ == "__main__":
    SITE_CALENDAR.write_text(site_calendar(), encoding="utf-8")
