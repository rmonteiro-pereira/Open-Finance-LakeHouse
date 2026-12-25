import { expect, test } from "bun:test";
import { prepareSeries } from "./series";

function release(asOf, key, frequency, lastDate) {
  const entry = { key, name: key, domain: "fiscal", source: "bacen_sgs", unit: "percent", frequency, redistribution: "open", rows: 1, first_date: lastDate, last_date: lastDate };
  const observations = { [key]: [{ date: lastDate, value: 5 }] };
  return prepareSeries({ manifest: { generated_at: `${asOf}T03:15:00+00:00` }, catalog: [entry], observations, tables: {} })[0];
}

// The day before the next number comes out, the newest one that exists is still on time.
test.each([
  ["ibc_br", "monthly", "2026-09-01", "2026-12-16"],
  ["credito_total", "monthly", "2026-10-01", "2026-12-28"],
  ["inadimplencia_pf", "monthly", "2026-10-01", "2026-12-28"],
  ["inadimplencia_pj", "monthly", "2026-10-01", "2026-12-28"],
  ["divida_pib", "monthly", "2026-10-01", "2026-12-30"],
  ["dlsp_pib", "monthly", "2026-10-01", "2026-12-30"],
  ["resultado_primario", "monthly", "2026-10-01", "2026-12-30"],
  ["ibge", "monthly", "2026-10-01", "2026-12-30"],
  ["ipea_nfsp_primario", "monthly", "2026-10-01", "2027-01-07"],
  ["ipea_pib", "monthly", "2026-07-01", "2026-09-15"],
  ["ipea_divida_liquida", "annual", "2025-01-01", "2027-04-30"],
])("%s is on time while the source has nothing newer", (key, frequency, lastDate, asOf) => {
  expect(release(asOf, key, frequency, lastDate).onTime).toBe(true);
});

test.each([
  ["ibc_br", "monthly", "2026-09-01", "2026-12-26"],
  ["ibge", "monthly", "2026-09-01", "2026-12-26"],
  ["ipca", "monthly", "2026-10-01", "2026-12-16"],
  ["ipea_divida_liquida", "annual", "2024-01-01", "2026-12-25"],
])("%s is late when a release was missed", (key, frequency, lastDate, asOf) => {
  expect(release(asOf, key, frequency, lastDate).onTime).toBe(false);
});
