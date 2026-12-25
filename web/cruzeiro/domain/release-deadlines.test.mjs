import { expect, test } from "bun:test";
import { prepareSeries } from "./series";

const october = { key: "credito_total", name: "Credit", domain: "credit", source: "bacen_sgs", unit: "brl_million", frequency: "monthly", redistribution: "open", rows: 1, last_date: "2026-10-01" };

function releasedOn(day, item) {
  const observations = { [item.key]: [{ date: item.last_date, value: 5 }] };
  return prepareSeries({ manifest: { generated_at: `${day}T03:15:00+00:00` }, catalog: [item], observations, tables: {} })[0];
}

test("a series is late from the day after the limit the catalog gives", () => {
  const item = { ...october, freshness_limit_days: 105 };
  expect(releasedOn("2027-01-14", item)).toMatchObject({ age: 105, onTime: true });
  expect(releasedOn("2027-01-15", item)).toMatchObject({ age: 106, onTime: false });
});

test("a snapshot from before the limit was published calls nothing late", () => {
  expect(releasedOn("2027-12-25", october).onTime).toBe(true);
});
