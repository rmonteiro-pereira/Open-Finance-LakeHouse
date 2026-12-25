import { expect, mock, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { prepareSeries } from "../domain/series";

mock.module("next/navigation", () => ({ useRouter: () => ({ push() {}, replace() {} }), usePathname: () => "/series", useSearchParams: () => new URLSearchParams() }));

const RETURN = "volta em janeiro, com 2027";
const LAST_SURVEY = "previsão para o fim de 2026, pesquisa de 09/12, a última do ano";
const SENTENCE = "Em janeiro, a previsão passa a se referir ao fim do novo ano.";
const SELIC = "Selic — expectativa para o fim do ano";

/** Two years of month starts and the newest observation, enough for every card of the pages. */
function history(value, newest) {
  const months = Array.from({ length: 24 }, (_, index) => new Date(Date.UTC(2025, index, 1)).toISOString().slice(0, 10));
  return [...months, newest].map((date, index) => ({ date, value: value + index / 100 }));
}

function entry(key, source, unit, frequency, newest, pause = {}) {
  return { key, name: key, domain: "rates", source, unit, frequency, redistribution: "open", rows: 25, first_date: "2025-01-01", last_date: newest, ...pause };
}

function release(asOf, pause) {
  const catalog = [
    entry("selic_meta", "bacen_sgs", "percent_per_year", "daily", "2026-12-23"),
    entry("focus_selic_fim_ano", "bacen_focus", "percent_per_year", "weekly", "2026-12-09", { freshness_limit_days: 10, ...pause }),
    entry("focus_cambio_fim_ano", "bacen_focus", "brl", "weekly", "2026-12-18"),
  ];
  const observations = Object.fromEntries(catalog.map((item) => [item.key, history(5, item.last_date)]));
  return prepareSeries({ manifest: { generated_at: `${asOf}T09:00:00+00:00` }, catalog, observations, tables: {} });
}

const december = release("2026-12-24", { expected_back_by: "2027-01-20" });
const lateJanuary = release("2027-01-21", { expected_back_by: "2027-01-20" });

/** The words a reader sees: tags become spaces, so sentences in separate elements never touch. */
function words(html) {
  return html.replace(/<[^>]+>/g, " ").replace(/\s+/g, " ");
}

async function seriesPage(series, key, query = {}) {
  const { SeriesView } = await import("./series-view");
  const item = series.find((candidate) => candidate.key === key);
  return words(renderToStaticMarkup(createElement(SeriesView, { item, series, period: "1A", query, generatedAt: "2026-12-24T09:00:00Z" })));
}

async function catalogDrawer(series) {
  const { CatalogDrawer } = await import("./catalog-drawer");
  const item = series.find((candidate) => candidate.key === "focus_selic_fim_ano");
  return words(renderToStaticMarkup(createElement(CatalogDrawer, { item, publication: "24/12/2026", query: {}, compact: false })));
}

async function catalogRows(component, series) {
  const table = await import("./catalog-table");
  const { catalogRow } = await import("../domain/series");
  const rows = series.filter((item) => item.key === "focus_selic_fim_ano").map(catalogRow);
  return words(renderToStaticMarkup(createElement(table[component], { rows, columns: ["value", "change", "status"], query: {}, publication: "24/12/2026" })));
}

async function panel(series) {
  const { Panel } = await import("./panel");
  return words(renderToStaticMarkup(createElement(Panel, { series, query: { set: "Juros" }, publication: "24/12/2026" })));
}

async function comparison(series, selected) {
  const { Comparison } = await import("./comparison");
  return words(renderToStaticMarkup(createElement(Comparison, { series, query: { selected, period: "1A" } })));
}

test("the series page says when the forecast returns beside its last date, under the chart and in the quality list", async () => {
  const history = await seriesPage(december, "focus_selic_fim_ano");
  expect(history).toContain(`Último valor de 09/12/2026 · ${RETURN}`);
  expect(history).toContain(`${SENTENCE} A previsão ${RETURN}.`);
  const quality = await seriesPage(december, "focus_selic_fim_ano", { tab: "qualidade-e-origem" });
  expect(quality).toContain(`Atualizada no prazo: ${RETURN}`);
  expect(quality).not.toContain("atrasada");
});

test("another series says it where the forecast is its comparison line or a related card", async () => {
  const compared = await seriesPage(december, "selic_meta", { comparison: "focus_selic_fim_ano" });
  expect(compared).toContain(`Focus para o fim do ano: ${SENTENCE} A previsão ${RETURN}.`);
  const related = await seriesPage(december, "selic_meta", { comparison: "nenhuma" });
  expect(related.split(RETURN).length - 1).toBe(1);
});

test("the catalog says it in the table, the phone cards and the drawer", async () => {
  expect(await catalogRows("CatalogTable", december)).toContain(`✓ ${RETURN}`);
  expect(await catalogRows("CatalogCards", december)).toContain(`✓ ${RETURN}`);
  const drawer = await catalogDrawer(december);
  expect(drawer).toContain(`${SENTENCE} A previsão ${RETURN}.`);
  expect(drawer).toContain(`Atualizada no prazo: ${RETURN}`);
});

test("the panel says it under the value and does not call the source late", async () => {
  const text = await panel(december);
  expect(text).toContain(`${LAST_SURVEY} · ${RETURN}`);
  expect(text).not.toContain("atrasada");
});

test("the panel dates the forecast in the range list too", async () => {
  const text = await panel(december);
  const rangeList = text.slice(text.indexOf("Perto da máxima ou da mínima"));
  expect(rangeList).toContain(`· ${LAST_SURVEY}`);
});

test("the followed series say it beside the last date", async () => {
  const { SavedSeriesList } = await import("./saved-screens");
  const { seriesCards } = await import("../domain/saved-view");
  const items = ["focus_selic_fim_ano", "focus_cambio_fim_ano"].map((series) => ({ series, followed_at: "2026-12-01T00:00:00Z" }));
  const props = { items, cards: seriesCards(december), busy: false, notice: null, onUnfollow() {} };
  const text = words(renderToStaticMarkup(createElement(SavedSeriesList, props)));
  expect(text).toContain(`09/12/2026 · ${RETURN}`);
  expect(text.split(RETURN).length - 1).toBe(1);
});

test("the comparison names the paused forecast", async () => {
  expect(await comparison(december, "focus_selic_fim_ano,focus_cambio_fim_ano")).toContain(`${SENTENCE} ${SELIC}: ${RETURN}.`);
  expect(await comparison(december, "focus_cambio_fim_ano,selic_meta")).not.toContain(RETURN);
});

test("after 20 January every place calls the forecast late and none promises January", async () => {
  const texts = [
    await seriesPage(lateJanuary, "focus_selic_fim_ano", { tab: "qualidade-e-origem" }),
    await catalogRows("CatalogTable", lateJanuary),
    await catalogRows("CatalogCards", lateJanuary),
    await catalogDrawer(lateJanuary),
  ];
  for (const text of texts) {
    expect(text).toContain("atrasada");
    expect(text).not.toContain(RETURN);
  }
  expect(await panel(lateJanuary)).not.toContain(RETURN);
  expect(await comparison(lateJanuary, "focus_selic_fim_ano,selic_meta")).not.toContain(RETURN);
});
