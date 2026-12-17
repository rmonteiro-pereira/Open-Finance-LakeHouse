"""Where each series comes from and the condition its source puts on reuse.

The snapshot publisher and the public API both read the terms from here, so they cannot disagree.
"""

from pydantic import BaseModel, ConfigDict

ODBL = "ODbL-1.0"
ODBL_URL = "https://opendatacommons.org/licenses/odbl/1-0/"
SHARE_ALIKE = "Credit the source. If you publicly use a database made from this data, offer it under the same licence (ODbL)."
UNCONFIRMED = "Credit the source. No open licence was confirmed for this series: check the source's terms before you republish it."

# The central bank's open data portal declares the licence series by series. It does not list the others we
# collect from the same service, many of which belong to other institutions, so they must not claim it.
LICENSED_CENTRAL_BANK_SERIES = frozenset(
    {
        "credito_total",
        "divida_pib",
        "dlsp_pib",
        "ibc_br",
        "inadimplencia_pf",
        "inadimplencia_pj",
        "ipca_nucleo_dp",
        "ipca_nucleo_ma",
        "ipca_nucleo_ms",
        "over",
        "poupanca",
        "reservas_internacionais",
        "resultado_primario",
        "selic",
        "selic_meta",
        "usd_brl",
        "usd_brl_compra",
    }
)


class Attribution(BaseModel):
    """Credit one source and state what its licence asks of whoever reuses the data."""

    model_config = ConfigDict(frozen=True)
    name: str
    url: str
    license: str | None = None
    license_url: str | None = None
    condition: str = UNCONFIRMED


def _open_database(name: str, url: str) -> Attribution:
    return Attribution(
        name=name, url=url, license=ODBL, license_url=ODBL_URL, condition=SHARE_ALIKE
    )


_CENTRAL_BANK = "Banco Central do Brasil"
_TESOURO_TRANSPARENTE = "Tesouro Transparente"
_TESOURO_DATASETS = "https://www.tesourotransparente.gov.br/ckan/dataset/"
_CENTRAL_BANK_PORTAL = "https://dadosabertos.bcb.gov.br/"
_SOURCES = {
    "bacen_focus": _open_database(
        _CENTRAL_BANK, _CENTRAL_BANK_PORTAL + "dataset/expectativas-mercado"
    ),
    "tesouro_direto": _open_database(
        _TESOURO_TRANSPARENTE,
        "https://www.tesourotransparente.gov.br/ckan/dataset/taxas-dos-titulos-ofertados-pelo-tesouro-direto",
    ),
    # The licence of this file is waiting for a check on the portal page, so no licence is claimed yet.
    "bacen_demab": Attribution(
        name=_CENTRAL_BANK + ", Demab",
        url=_CENTRAL_BANK_PORTAL + "dataset/negociacao-de-titulos-federais-no-mercado-secundario",
        condition="Credit the source. The licence is pending a check: do not republish until it is confirmed.",
    ),
    "ipea": Attribution(name="Ipeadata", url="https://www.ipeadata.gov.br/"),
    "ibge": Attribution(name="IBGE", url="https://www.ibge.gov.br/"),
    "b3_arquivos": Attribution(name="B3", url="https://www.b3.com.br/"),
    # The owner publishes these daily prices as non-commercial distribution (decision of 16 Dec 2026).
    "b3_cotahist": Attribution(
        name="B3, arquivos COTAHIST",
        url="https://www.b3.com.br/",
        condition="Uso não comercial. Fonte: B3, arquivos COTAHIST.",
    ),
}


# Buybacks and sales come from two Tesouro Transparente datasets that share one handler.
_TESOURO_FLOW_DATASETS = {
    "tesouro_buybacks": "f30db6e4-6123-416c-b094-be8dfc823601",
    "tesouro_sales": "f0468ecc-ae97-4287-89c2-6d8139fb4343",
}


def attribution(source: str, series_key: str) -> Attribution:
    """Give the confirmed terms of a series, and never a licence its source did not declare."""
    if source == "bacen_sgs":
        if series_key in LICENSED_CENTRAL_BANK_SERIES:
            return _open_database(_CENTRAL_BANK, _CENTRAL_BANK_PORTAL)
        return Attribution(name=_CENTRAL_BANK, url="https://www.bcb.gov.br/")
    if source == "tesouro_flows" and series_key in _TESOURO_FLOW_DATASETS:
        return _open_database(
            _TESOURO_TRANSPARENTE, _TESOURO_DATASETS + _TESOURO_FLOW_DATASETS[series_key]
        )
    return _SOURCES.get(source) or Attribution(name=source, url="")
