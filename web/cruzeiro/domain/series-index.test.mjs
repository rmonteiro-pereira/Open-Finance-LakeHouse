import { describe, expect, test } from "bun:test";
import { catalogRow, homeFigures, indexSeries, latestSelicDate, prepareSeries } from "./series";

function series(key, source, rows, overrides = {}) {
  return { key, name: key, domain: "rates", source, unit: "percent", frequency: "monthly", redistribution: "open", rows, first_date: "2025-01-01", last_date: "2026-12-01", ...overrides };
}

function months(count) {
  return Array.from({ length: count }, (_, index) => ({ date: new Date(Date.UTC(2025, index, 1)).toISOString().slice(0, 10), value: 0.5 }));
}

const catalog = [
  series("selic_meta", "bacen_sgs", 24, { last_date: "2026-12-16" }),
  series("ipca", "bacen_sgs", 14),
  series("inpc", "bacen_sgs", 6),
  series("usd_brl", "bacen_sgs", 3),
  series("cdi", "bacen_sgs", 3),
  series("private_one", "bacen_sgs", 3, { redistribution: "private" }),
  series("empty_one", "bacen_sgs", 0),
];
const observations = { selic_meta: months(24), ipca: months(14), inpc: months(6), usd_brl: months(3), cdi: months(3), private_one: months(3) };
const snapshot = {
  manifest: { generated_at: "2026-12-16T00:00:00Z" },
  catalog,
  observations,
  tables: { mart_real_interest: [{ month: new Date("2026-11-01"), real_interest_rate: 5 }] },
};

describe("header search entries from the catalog alone", () => {
  test("list the same series, labels, codes and dates as the full preparation, in the same order", () => {
    const full = prepareSeries(snapshot).map(({ key, label, code, sourceLabel }) => ({ key, label, code, sourceLabel }));
    const light = indexSeries({ catalog, generatedAt: "2026-12-16T00:00:00Z", hasRealInterest: true });
    expect(light).toEqual(full);
    expect(light.map((entry) => entry.key)).toContain("ipca_12m");
    expect(light.map((entry) => entry.key)).toContain("juro_real");
    expect(light.map((entry) => entry.key)).not.toContain("inpc_12m");
    expect(light.map((entry) => entry.key)).not.toContain("cdi");
    expect(latestSelicDate({ catalog, generatedAt: "", hasRealInterest: true })).toBe("2026-12-16");
    expect(latestSelicDate({ catalog: [], generatedAt: "", hasRealInterest: true })).toBeNull();
  });

  test("the real-interest series is left out when the table is not published", () => {
    const light = indexSeries({ catalog, generatedAt: "2026-12-16T00:00:00Z", hasRealInterest: false });
    expect(light.map((entry) => entry.key)).not.toContain("juro_real");
  });

  test("the home figures equal the ones computed from the full preparation", () => {
    const full = prepareSeries(snapshot).filter((item) => item.layer !== "ouro");
    const expected = { series: full.length, sources: new Set(full.map((item) => item.sourceLabel)).size };
    expect(homeFigures({ catalog, generatedAt: "2026-12-16T00:00:00Z", hasRealInterest: true })).toEqual(expected);
    expect(expected.series).toBeGreaterThan(0);
  });
});

test("catalog rows retain displayed facts without full histories or unused metadata", () => {
  const item = prepareSeries(snapshot)[0];
  const row = catalogRow(item);
  expect(row.latest).toEqual(item.points.at(-1));
  expect(row.label).toBe(item.label);
  expect(row.trend.length).toBeGreaterThan(0);
  expect(row).not.toHaveProperty("points");
  expect(row).not.toHaveProperty("attributions");
  expect(row).not.toHaveProperty("rows");
});
