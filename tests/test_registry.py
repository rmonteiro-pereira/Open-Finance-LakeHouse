import pytest
from pydantic import ValidationError

from ofl.registry import RequestLimits, load_registry

DOMAINS = {
    "rates",
    "inflation",
    "fx",
    "fiscal",
    "credit",
    "market",
    "equities",
    "derivatives",
    "reference",
}


def test_registry_loads_all_series():
    reg = load_registry("sources/registry.yml")
    assert len(reg.series) == 55
    assert set(reg.domains()) == DOMAINS


def test_known_sgs_ids():
    reg = load_registry("sources/registry.yml")
    assert reg.series["selic"].sgs_id == 11
    assert reg.series["ipca"].sgs_id == 433
    assert reg.series["usd_brl"].sgs_id == 1


def test_corrected_sgs_codes():
    reg = load_registry("sources/registry.yml")
    # IGP-M / IGP-DI codes were swapped: SGS 189 = IGP-M, 190 = IGP-DI.
    assert reg.series["igp_m"].sgs_id == 189
    assert reg.series["igp_di"].sgs_id == 190
    # divida_pib is the *gross* debt (DBGG=13762); 4513 (net) moved to dlsp_pib.
    assert reg.series["divida_pib"].sgs_id == 13762
    assert reg.series["dlsp_pib"].sgs_id == 4513
    # bogus focus_pib (was CDI-252 mislabeled as a GDP series) is gone; 4389 now
    # lives as the correctly-named cdi_anual.
    assert "focus_pib" not in reg.series
    assert reg.series["cdi_anual"].sgs_id == 4389
    # tlp pointed at 26192 (a mislabeled index, values 596..10448); 27572 is the TLP rate
    assert reg.series["tlp"].sgs_id == 27572


def test_annualized_rate_bounds_allow_early_real():
    reg = load_registry("sources/registry.yml")
    # Annualized daily rates peaked ~173%/yr in the early Real (1994-97); the
    # contract bound must clear that legit history, not clip it.
    assert reg.series["cdi_anual"].max_value == 300.0
    assert reg.series["over"].max_value == 300.0


def test_credit_domain():
    reg = load_registry("sources/registry.yml")
    assert "credit" in reg.domains()
    assert reg.series["credito_total"].domain == "credit"
    assert reg.series["inadimplencia_pf"].sgs_id == 21084


def test_focus_handler_series():
    reg = load_registry("sources/registry.yml")
    s = reg.series["focus_ipca_12m"]
    assert s.handler == "bacen_focus"
    assert s.extra["resource"] == "ExpectativasMercadoInflacao12Meses"
    assert reg.series["focus_selic_fim_ano"].extra["horizon"] == "current_year"


def test_the_selic_per_meeting_is_open_and_starts_where_the_pages_need_it():
    series = load_registry("sources/registry.yml").series["focus_selic_por_reuniao"]
    assert series.fact == "copom_expectation"
    assert series.redistribution == "open"
    assert series.start_date == "2025-11-17"


def test_yahoo_global_and_anbima_ima():
    reg = load_registry("sources/registry.yml")
    # yahoo_global is an active multi-symbol benchmark source
    yg = reg.series["yahoo_global"]
    assert yg.handler == "yahoo" and yg.is_active
    assert {"^GSPC", "^TNX", "DX-Y.NYB"} <= {s["symbol"] for s in yg.symbols}
    # ANBIMA IMA indices ride the anbima handler via ima_code (active vs sandbox)
    ima = reg.series["anbima_ima_b"]
    assert ima.handler == "anbima"
    assert ima.extra["ima_code"] == "IMA-B"
    # Paused until real ANBIMA access exists: kept in the registry, not collected.
    assert ima.status == "paused"
    assert ima.extra["unavailable_reason"] == "sem acesso"
    assert not ima.is_active


def test_five_index_funds_come_from_b3_and_fixa11_alone_from_yahoo():
    reg = load_registry("sources/registry.yml")
    b3 = reg.series["b3_cotahist"].extra
    still_from_yahoo = reg.series[b3["funds"]["source_before"]]
    assert still_from_yahoo.key == "yahoo_etf"
    assert [entry["symbol"] for entry in still_from_yahoo.symbols] == ["FIXA11.SA"]
    assert b3["funds"]["symbol_by_ticker"] == {
        ticker: f"{ticker}.SA" for ticker in ("BOVA11", "IVVB11", "SMAL11", "NASD11", "SPXI11")
    }
    assert b3["funds"]["first_day"] == "2026-12-18"
    # `tickers` is what the site may show, and the funds are private.
    assert not set(b3["tickers"]) & set(b3["funds"]["symbol_by_ticker"])


def test_reserves_use_the_daily_sgs_series():
    reg = load_registry("sources/registry.yml")
    reserves = reg.series["reservas_internacionais"]
    expected_sgs_id = 13621
    assert reserves.sgs_id == expected_sgs_id
    assert reserves.frequency == "daily"


def test_plano_real_floor_resolved_onto_sgs_series():
    reg = load_registry("sources/registry.yml")
    # Handler default floor lands on every bacen_sgs series...
    assert reg.series["ipca"].start_date == "1994-07-01"
    assert reg.series["usd_brl"].start_date == "1994-07-01"
    # ...and not on series from other handlers (tesouro, focus).
    assert reg.series["tesouro_direto"].start_date is None
    assert reg.series["focus_ipca_12m"].start_date is None


def test_active_excludes_planned():
    reg = load_registry("sources/registry.yml")
    active = {s.key for s in reg.active()}
    assert "selic" in active
    # real handlers (ipea replaces old synthetic ipea_receita; b3 via Yahoo)
    assert {"tesouro_direto", "ibge", "ipea_nfsp_primario", "b3"} <= active
    # anbima TPF + IMA are paused until real ANBIMA access exists
    assert "b3_cotahist" in active
    paused_keys = {"anbima", "anbima_ima_b", "anbima_ima_b5", "anbima_irf_m"}
    assert paused_keys.isdisjoint(active)
    # B3 derivatives portal: open interest, settlement quotes, instrument dim
    assert {"b3_oi", "b3_deriv_quotes", "b3_instruments"} <= active
    assert len(active) == len(reg.series) - len(paused_keys)


def test_tlp_is_monthly_like_its_sgs_series():
    reg = load_registry("sources/registry.yml")
    tlp = reg.series["tlp"]
    assert tlp.extra.get("sgs_id", getattr(tlp, "sgs_id", None)) == 27572
    assert tlp.frequency == "monthly"


def test_tesouro_flows_are_open_and_the_bcb_trades_stay_private_until_the_licence_is_checked():
    reg = load_registry("sources/registry.yml")
    assert reg.series["tesouro_buybacks"].redistribution == "open"
    assert reg.series["tesouro_sales"].redistribution == "open"
    assert reg.series["bacen_demab_trades"].redistribution == "private"


@pytest.mark.parametrize(
    "limits",
    [
        {"defualt": 5},
        {"hosts": {"site.example": {"per_run": 5, "backfill": 50}}},
    ],
)
def test_a_misspelt_request_limit_is_refused_instead_of_ignored(limits):
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        RequestLimits.model_validate(limits)
