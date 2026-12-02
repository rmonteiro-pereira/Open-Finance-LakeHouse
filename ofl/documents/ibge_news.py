"""Read the IBGE news API into the same item shape that ``feeds.parse_feed`` returns.

IBGE's RSS page sits behind a web application firewall that refuses automated clients
(503 "Bloqueio de Aplicação Web" since at least 2026-12-02). IBGE publishes the same news
through its public data API, https://servicodados.ibge.gov.br/api/docs/noticias, which
answers JSON and is meant for programs.
"""

from __future__ import annotations

import json
from datetime import datetime
from zoneinfo import ZoneInfo

# IBGE stamps its news in Brasília time without saying so.
IBGE_TIMEZONE = ZoneInfo("America/Sao_Paulo")


def _published_utc(raw: str) -> str:
    """'02/12/2026 09:00:00' in Brasília time -> ISO 8601 in UTC, or '' when it cannot be read."""
    try:
        local = datetime.strptime(raw.strip(), "%d/%m/%Y %H:%M:%S").replace(tzinfo=IBGE_TIMEZONE)
    except (AttributeError, ValueError):
        return ""
    return local.astimezone(ZoneInfo("UTC")).isoformat(timespec="seconds")


def parse_ibge_news(payload: bytes) -> list[dict]:
    """One feed-shaped item per news item; items without a link are dropped, as for feeds."""
    data = json.loads(payload)
    if not isinstance(data, dict) or not isinstance(data.get("items"), list):
        raise ValueError("IBGE news API answer has no items list")
    items = []
    for raw in data["items"]:
        link = (raw.get("link") or "").strip().replace("http://", "https://", 1)
        if not link:
            continue
        categories = [name for name in (raw.get("editorias") or "").split(";") if name]
        item = {
            "title": (raw.get("titulo") or "").strip(),
            "link": link,
            "published": _published_utc(raw.get("data_publicacao") or ""),
            "summary_html": raw.get("introducao") or "",
            "body_html": "",
            "author": "",
            "categories": categories,
        }
        items.append(item)
    return items
