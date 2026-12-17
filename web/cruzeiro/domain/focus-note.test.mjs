import { expect, test } from "bun:test";
import { YEAR_END_NOTE, comparisonForecastNote, isYearEndForecast } from "./series";

test("a year-end Focus series as the comparison line adds the approved note", () => {
  expect(comparisonForecastNote({ key: "selic_meta" }, { key: "focus_selic_fim_ano" })).toBe(`Focus para o fim do ano: ${YEAR_END_NOTE}`);
});

test("no note when the page's own series already shows the sentence, or the comparison is not a forecast", () => {
  expect(comparisonForecastNote({ key: "focus_ipca_fim_ano" }, { key: "focus_selic_fim_ano" })).toBeNull();
  expect(comparisonForecastNote({ key: "selic_meta" }, { key: "ipca_12m" })).toBeNull();
  expect(comparisonForecastNote({ key: "selic_meta" }, undefined)).toBeNull();
  expect(comparisonForecastNote({ key: "focus_selic_fim_ano" }, { key: "focus_selic_fim_ano" })).toBeNull();
});

test("only year-end forecasts are recognised", () => {
  expect(isYearEndForecast("focus_ipca_fim_ano")).toBe(true);
  expect(isYearEndForecast("focus_ipca_12m")).toBe(false);
  expect(isYearEndForecast("ipca_fim_ano")).toBe(false);
});
