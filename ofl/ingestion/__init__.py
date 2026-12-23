"""Ingestion lane (Polars). Dispatches a registered series to its handler and
lands it in the bronze Delta layer.

Adding a new source family = implement a handler ``ingest_<x>(series) -> dict``
and register it in ``_HANDLERS``. The handler sends its requests with ``ofl.platform.http``, which
counts them against the ``request_limits`` of ``sources/registry.yml``; a host that needs more than
the default gets an entry there. CONTRIBUTING.md has the steps.
"""

from __future__ import annotations

from ofl.ingestion.anbima import ingest_anbima
from ofl.ingestion.b3 import ingest_b3
from ofl.ingestion.b3_arquivos import ingest_b3_arquivos
from ofl.ingestion.b3_cotahist import ingest_b3_cotahist
from ofl.ingestion.bacen import ingest_bacen_sgs
from ofl.ingestion.bacen_demab import ingest_bacen_demab
from ofl.ingestion.bacen_focus import ingest_bacen_focus
from ofl.ingestion.ibge import ingest_ibge
from ofl.ingestion.ipea import ingest_ipea
from ofl.ingestion.tesouro import ingest_tesouro
from ofl.ingestion.tesouro_flows import ingest_tesouro_flows
from ofl.ingestion.yahoo import ingest_yahoo
from ofl.platform.http import collection_run
from ofl.platform.logging import get_logger
from ofl.platform.metrics import record_ingest_finished
from ofl.registry import Series, load_registry

log = get_logger(__name__)

_HANDLERS = {
    "bacen_sgs": ingest_bacen_sgs,
    "bacen_focus": ingest_bacen_focus,  # market-expectations survey (Olinda OData)
    "bacen_demab": ingest_bacen_demab,  # secondary-market trades of federal bonds (monthly ZIPs)
    "yahoo": ingest_yahoo,
    "tesouro_direto": ingest_tesouro,
    "tesouro_flows": ingest_tesouro_flows,  # Tesouro Direto buybacks and sales, aggregated by bond and day
    "ibge": ingest_ibge,
    "ipea": ingest_ipea,
    "b3": ingest_b3,  # B3 indices via Yahoo
    "b3_cotahist": ingest_b3_cotahist,  # official cash-market OHLCV (positional file)
    "b3_arquivos": ingest_b3_arquivos,  # public market-data portal CSVs (OI, deriv quotes, instruments)
    "anbima": ingest_anbima,  # real Feed API; series stays planned until creds are set
}


def run_ingestion(series: Series) -> dict:
    """Collect one series and report that its run ended. A run that raises is reported as a failure by its caller."""
    result = _run_handler(series)
    record_ingest_finished(series)
    return result


def _run_handler(series: Series) -> dict:
    handler = _HANDLERS.get(series.handler)
    if handler is None:
        log.warning("handler_not_implemented", series=series.key, handler=series.handler)
        return {"series": series.key, "skipped": True, "reason": "handler_not_implemented"}
    with collection_run(load_registry().request_limits):
        return handler(series)
