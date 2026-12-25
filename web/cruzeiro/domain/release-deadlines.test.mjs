import { expect, test } from "bun:test";
import { prepareSeries } from "./series";

function isOnTime(key, lastDate, asOf) {
  const entry = { key, name: key, domain: "fiscal", source: "bacen_sgs", unit: "percent", frequency: "monthly", redistribution: "open", rows: 1, first_date: lastDate, last_date: lastDate };
  const observations = { [key]: [{ date: lastDate, value: 5 }] };
  return prepareSeries({ manifest: { generated_at: `${asOf}T03:15:00+00:00` }, catalog: [entry], observations, tables: {} })[0].onTime;
}

// Each row: the newest value, the day its successor came out or is due, and the first day a missed release must show.
test.each([
  ["ibc_br", "2025-11-01", "2026-02-19", "2026-02-25"],
  ["credito_total", "2026-04-01", "2026-07-01", "2026-07-16"],
  ["inadimplencia_pf", "2026-04-01", "2026-07-01", "2026-07-16"],
  ["inadimplencia_pj", "2026-04-01", "2026-07-01", "2026-07-16"],
  ["divida_pib", "2026-06-01", "2026-08-31", "2026-09-15"],
  ["dlsp_pib", "2026-06-01", "2026-08-31", "2026-09-15"],
  ["resultado_primario", "2026-06-01", "2026-08-31", "2026-09-15"],
  ["ibge", "2025-12-01", "2026-03-05", "2026-03-17"],
  ["ipea_nfsp_primario", "2026-10-01", "2027-01-07", "2027-01-15"],
  ["ipea_pib", "2026-10-01", "2026-12-15", "2026-12-31"],
  ["ipea_divida_liquida", "2025-01-01", "2027-04-30", "2027-05-12"],
])("%s waits for its next release and then shows a missed one", (key, lastDate, nextRelease, firstLateDay) => {
  const dayBeforeLate = new Date(Date.parse(firstLateDay) - 86_400_000).toISOString().slice(0, 10);
  expect(isOnTime(key, lastDate, nextRelease)).toBe(true);
  expect(isOnTime(key, lastDate, dayBeforeLate)).toBe(true);
  expect(isOnTime(key, lastDate, firstLateDay)).toBe(false);
});
