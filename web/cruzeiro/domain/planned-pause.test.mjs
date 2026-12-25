import { expect, test } from "bun:test";
import { fileURLToPath } from "node:url";
import { seriesCards } from "./saved-view";
import { catalogRow, comparisonForecastNote, isOnPlannedPause, prepareSeries, yearEndNote, yearEndNoteOf, yearEndSurvey } from "./series";

function release(asOf, key, lastDate, pause) {
  const observations = [
    { date: "2026-12-04", value: 13.75 },
    { date: lastDate, value: 13.75 },
  ];
  const terms = { name: key, domain: "rates", source: "bacen_focus", unit: "percent_per_year", frequency: "weekly", freshness_limit_days: 10, redistribution: "open" };
  const item = { key, ...terms, rows: 2, first_date: "2026-12-04", last_date: lastDate, ...pause };
  return prepareSeries({ manifest: { generated_at: `${asOf}T09:00:00+00:00` }, catalog: [item], observations: { [key]: observations }, tables: {} })[0];
}

const paused = { expected_back_by: "2027-01-20" };

test.each(["2026-12-14", "2026-12-24", "2027-01-11", "2027-01-20"])("on %s the paused Selic forecast is on time and says when it returns", (asOf) => {
  const item = release(asOf, "focus_selic_fim_ano", "2026-12-09", paused);
  expect(item.onTime).toBe(true);
  expect(item.returnNote).toBe("volta em janeiro, com 2027");
  expect(catalogRow(item).returnNote).toBe("volta em janeiro, com 2027");
  expect(seriesCards([item]).focus_selic_fim_ano.returnNote).toBe("volta em janeiro, com 2027");
});

test("the survey is the last of the year only during the pause", () => {
  expect(yearEndSurvey(release("2026-12-24", "focus_selic_fim_ano", "2026-12-09", paused))).toBe("previsão para o fim de 2026, pesquisa de 09/12, a última do ano");
  expect(yearEndSurvey(release("2026-12-24", "focus_cambio_fim_ano", "2026-12-18"))).toBe("previsão para o fim de 2026, pesquisa de 18/12");
});

test("from 21 January a forecast that did not return is late and no longer promises January", () => {
  const item = release("2027-01-21", "focus_selic_fim_ano", "2026-12-09", paused);
  expect(item.onTime).toBe(false);
  expect(item.returnNote).toBeNull();
});

test("after the first survey of January the forecast is ordinary again", () => {
  expect(release("2027-01-14", "focus_selic_fim_ano", "2027-01-04", { expected_back_by: null })).toMatchObject({ onTime: true, returnNote: null });
  expect(release("2027-01-15", "focus_selic_fim_ano", "2027-01-04", { expected_back_by: null })).toMatchObject({ onTime: false, returnNote: null });
});

test.each([{}, { expected_back_by: null }])("a catalog with %p judges the forecast by its age, as before", (pause) => {
  expect(release("2026-12-19", "focus_selic_fim_ano", "2026-12-09", pause)).toMatchObject({ onTime: true, returnNote: null });
  expect(release("2026-12-20", "focus_selic_fim_ano", "2026-12-09", pause)).toMatchObject({ onTime: false, returnNote: null });
});

test("the year in the text comes from the field", () => {
  expect(release("2027-12-20", "focus_selic_fim_ano", "2027-12-08", { expected_back_by: "2028-01-20" }).returnNote).toBe("volta em janeiro, com 2028");
});

test("the last day of the pause still belongs to it", () => {
  expect(isOnPlannedPause(paused, "2027-01-20T23:59:59+00:00")).toBe(true);
  expect(isOnPlannedPause(paused, "2027-01-21T00:00:00+00:00")).toBe(false);
});

test("the year-end sentence is extended only while the forecast is paused", () => {
  const sentence = "Em janeiro, a previsão passa a se referir ao fim do novo ano.";
  const selic = { key: "focus_selic_fim_ano", label: "Selic", returnNote: "volta em janeiro, com 2027" };
  const dollar = { key: "focus_cambio_fim_ano", label: "Dólar", returnNote: null };
  expect(yearEndNote(selic)).toBe(`${sentence} A previsão volta em janeiro, com 2027.`);
  expect(yearEndNote(dollar)).toBe(sentence);
  expect(yearEndNoteOf([dollar, selic])).toBe(`${sentence} Selic: volta em janeiro, com 2027.`);
  expect(yearEndNoteOf([dollar])).toBe(sentence);
  expect(comparisonForecastNote({ key: "selic_meta" }, selic)).toBe(`Focus para o fim do ano: ${sentence} A previsão volta em janeiro, com 2027.`);
  expect(comparisonForecastNote(dollar, selic)).toBe("Selic: volta em janeiro, com 2027.");
});

test("the project page counts the paused series as fresh until the same day", () => {
  // The dashboard tests replace the shared reader module in their process, so the real one runs in its own.
  const script = fileURLToPath(new URL("../test-support/snapshot-status-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});
