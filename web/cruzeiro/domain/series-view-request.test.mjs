import { expect, test } from "bun:test";
import { NO_COMPARISON } from "./query";
import { cacheableSeriesView, tabShowsComparison, tabShowsSecondLine, defaultComparison, defaultSecondLine } from "./series-view-request";

const YEAR = 2026;

test("an address with no choices and one that names the defaults share a cache key", () => {
  const plain = cacheableSeriesView("ipca", "2A", {}, YEAR);
  const explicit = cacheableSeriesView("ipca", "2A", { tab: "historico", comparison: defaultComparison("ipca"), second: defaultSecondLine("ipca") }, YEAR);
  expect(plain).toEqual({ seriesKey: "ipca", period: "2A", tab: "historico", year: YEAR });
  expect(explicit).toEqual(plain);
});

test("period, tab, series and year each give a page of their own", () => {
  const base = cacheableSeriesView("ipca", "2A", {}, YEAR);
  expect(cacheableSeriesView("ipca", "Tudo", {}, YEAR)).not.toEqual(base);
  expect(cacheableSeriesView("ipca", "2A", { tab: "mes-a-mes" }, YEAR)).not.toEqual(base);
  expect(cacheableSeriesView("usd_brl", "2A", {}, YEAR)).not.toEqual(base);
  expect(cacheableSeriesView("ipca", "2A", {}, YEAR + 1)).not.toEqual(base);
});

test("a comparison other than the default is drawn on demand where the tab shows it", () => {
  expect(cacheableSeriesView("ipca", "2A", { comparison: "usd_brl" }, YEAR)).toBeNull();
  expect(cacheableSeriesView("ipca", "2A", { tab: "indicadores", comparison: "usd_brl" }, YEAR)).not.toBeNull();
});

test("a second line other than the default is drawn on demand on the tabs that show it", () => {
  expect(cacheableSeriesView("ipca", "2A", { tab: "mes-a-mes", second: "selic_meta" }, YEAR)).toBeNull();
  expect(cacheableSeriesView("ipca", "2A", { tab: "qualidade-e-origem", second: "selic_meta" }, YEAR)).not.toBeNull();
});

test("the defaults follow the series that the page itself is", () => {
  expect(defaultComparison("ipca_12m")).toBe("selic_meta");
  expect(defaultComparison("selic_meta")).toBe("ipca_12m");
  expect(defaultComparison("selic")).toBe(NO_COMPARISON);
  expect(defaultSecondLine("juro_real")).toBe("ipca_12m");
  expect(defaultSecondLine("ipca")).toBe("juro_real");
});

test("the tabs that draw the comparison and the second line are the ones the page checks", () => {
  expect(["historico", "indicadores", "mes-a-mes", "qualidade-e-origem"].filter(tabShowsComparison)).toEqual(["historico"]);
  expect(["historico", "indicadores", "mes-a-mes", "qualidade-e-origem"].filter(tabShowsSecondLine)).toEqual(["historico", "mes-a-mes"]);
});

test("the daily Selic is drawn alone by default, and drawing another series alone is a page of its own", () => {
  const plain = cacheableSeriesView("selic", "2A", {}, YEAR);
  expect(cacheableSeriesView("selic", "2A", { comparison: NO_COMPARISON }, YEAR)).toEqual(plain);
  expect(cacheableSeriesView("ipca", "2A", { comparison: NO_COMPARISON }, YEAR)).toBeNull();
});
