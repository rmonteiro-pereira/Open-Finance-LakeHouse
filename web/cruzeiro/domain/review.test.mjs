import { expect, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { createElement } from "react";
import * as query from "./query";
import { seriesMetadata } from "./metadata";
import * as comparison from "./comparison";
import { prepareSeries } from "./series";
import { yearTotal } from "./numbers";
import { AttributionTerms } from "../components/series-facts";

const terms = { name: "Fonte A", url: "https://example.org/a", license: "Licence A", license_url: "https://example.org/licence-a", condition: "Condição A" };
function snapshot(attribution = terms) {
  return {
    manifest: { generated_at: "2026-12-14T00:00:00Z" },
    catalog: [{ key: "ipca", name: "IPCA", domain: "inflation", source: "bacen_sgs", unit: "percent", frequency: "monthly", redistribution: "open", attribution }],
    observations: { ipca: [{ date: "2026-01-01", value: 1 }] },
    tables: {},
  };
}
function series(key, points) {
  return { key, label: key, code: key, points };
}
test("missing mart and short inflation never publish empty calculated series", () => {
  expect(prepareSeries(snapshot()).map((item) => item.key)).toEqual(["ipca"]);
});
test("older catalogs without attribution keep working and show unavailable terms", () => {
  const input = snapshot();
  delete input.catalog[0].attribution;
  expect(() => prepareSeries(input)).not.toThrow();
  expect(renderToStaticMarkup(createElement(AttributionTerms, { item: {} }))).toContain("Atribuição não disponível");
});
test("calculated series retain separate source links and licences", () => {
  const input = snapshot();
  input.catalog.push({ ...input.catalog[0], key: "selic_meta", attribution: { ...terms, name: "Fonte B", url: "https://example.org/b", license: "Licence B" } });
  input.observations.selic_meta = input.observations.ipca;
  input.tables.mart_real_interest = [{ month: new Date("2026-01-01"), real_interest_rate: 2 }];
  const item = prepareSeries(input).find((entry) => entry.key === "juro_real");
  const html = renderToStaticMarkup(createElement(AttributionTerms, { item }));
  for (const text of ["https://example.org/a", "https://example.org/b", "Licence A", "Licence B"]) expect(html).toContain(text);
});
test("marked selections are canonical before a row action rebuilds the URL", () => {
  const parsed = query.parseQuery({ marked: "cdi,ipca", selected: "cdi" }, ["ipca", "selic_meta"], "catalog");
  const href = query.queryHref("/series", parsed, { marked: `${parsed.marked},selic_meta` });
  expect(href).not.toContain("cdi");
  expect(href).toContain("ipca%2Cselic_meta");
});
test("inherited enum names and duplicate columns cannot reach rendering", () => {
  const parsed = query.parseQuery({ frequency: "constructor", family: "toString", columns: ["value", "value", "source"] }, ["ipca"], "catalog");
  expect(parsed.frequency).toBeUndefined();
  expect(parsed.family).toBeUndefined();
  expect(parsed.columns).toEqual(["source", "value"]);
});
test("repeated columns survive selecting another catalog row", () => {
  const href = query.queryHref("/series", { columns: ["source", "value"] }, { selected: "ipca" });
  expect(new URL(href, "http://localhost").searchParams.getAll("columns")).toEqual(["source", "value"]);
});
test("pages reject fractions and clamp to catalog boundaries", () => {
  expect(query.catalogPage("1.5", 30, 5)).toBe(0);
  expect(query.catalogPage("Infinity", 30, 5)).toBe(0);
  expect(query.catalogPage("99", 30, 5)).toBe(5);
});
test("different unit overlays share the first visible common month", () => {
  const primary = series("usd_brl", [
    ["2026-01-01", 2],
    ["2026-07-01", 4],
    ["2026-08-01", 6],
  ]);
  const overlay = series("ipca", [
    ["2020-01-01", 1],
    ["2026-07-01", 3],
    ["2026-08-01", 6],
  ]);
  const histories = comparison.alignHistory([primary, overlay], "6M");
  expect(histories).toEqual([
    [
      ["2026-07-01", 100],
      ["2026-08-01", 150],
    ],
    [
      ["2026-07-01", 100],
      ["2026-08-01", 200],
    ],
  ]);
});
test("gaps never become monthly returns and one return is insufficient", () => {
  const item = comparison.compareSeries(
    [
      series("a", [
        ["2026-01-01", 2],
        ["2026-03-01", 3],
        ["2026-04-01", 4],
      ]),
    ],
    "Tudo",
  )[0];
  expect(item.returns).toEqual([null, (4 / 3 - 1) * 100]);
  expect(item.volatility).toBeNull();
  expect(comparison.correlation(item.returns, item.returns)).toBeNull();
});
test("ratios require positive bases and zero intermediate denominators stay unavailable", () => {
  expect(
    comparison.compareSeries(
      [
        series("a", [
          ["2026-01-01", -2],
          ["2026-02-01", -1],
        ]),
      ],
      "Tudo",
    ),
  ).toEqual([]);
  const item = comparison.compareSeries(
    [
      series("a", [
        ["2026-01-01", 2],
        ["2026-02-01", 0],
        ["2026-03-01", 1],
      ]),
    ],
    "Tudo",
  )[0];
  expect(item.returns).toEqual([-100, null]);
  expect(item.volatility).toBeNull();
  const single = comparison.compareSeries([series("a", [["2026-01-01", 2]])], "Tudo")[0];
  expect(single.total).toBeNull();
  expect(single.volatility).toBeNull();
});
test("annual inflation needs every calendar month including interior months", () => {
  const full = Array.from({ length: 12 }, (_, index) => [`2025-${String(index + 1).padStart(2, "0")}-01`, 1]);
  expect(
    yearTotal(
      full.filter((_, index) => index !== 5),
      2025,
      "inflation",
    ),
  ).toBeNull();
  expect(yearTotal(full, 2025, "inflation")).toBeCloseTo((1.01 ** 12 - 1) * 100);
  expect(
    yearTotal(
      [
        ["2026-01-01", 1],
        ["2026-03-01", 1],
      ],
      2026,
      "inflation",
    ),
  ).toBeNull();
});

test("an unusable base and no shared calendar month have different Portuguese explanations", () => {
  expect(comparison.comparisonUnavailable([series("a", [["2026-01-01", 0]])])).toBe("A base da comparação precisa ser maior que zero.");
  expect(comparison.comparisonUnavailable([series("a", [["2026-01-01", 1]]), series("b", [["2026-02-01", 1]])])).toBe("As séries não têm um mês em comum para comparar.");
});
test("a current-year annual total covers January through the latest published month", () => {
  const year = new Date().getUTCFullYear();
  expect(
    yearTotal(
      [
        [`${year}-01-01`, 1],
        [`${year}-02-01`, 1],
      ],
      year,
      "inflation",
    ),
  ).toBeCloseTo(2.01);
  expect(yearTotal([[`${year}-02-01`, 1]], year, "inflation")).toBeNull();
});

test("a default catalog selection stays implicit when the phone page size is added", () => {
  const parsed = query.parseQuery({}, ["selic_meta", "ipca"], "catalog");
  expect(parsed.selected).toBeUndefined();
  expect(query.queryHref("/series", parsed, { size: "5" })).not.toContain("selected=");
});
test("the all-rows page size follows the count and older shared sizes still work", () => {
  const keys = ["ipca", "selic_meta"];
  expect(query.catalogSize(query.parseQuery({ size: "todas" }, keys, "catalog"), 34)).toBe(34);
  expect(query.catalogSize(query.parseQuery({ size: "41" }, keys, "catalog"), 34)).toBe(41);
  expect(query.catalogSize(query.parseQuery({}, keys, "catalog"), 34)).toBe(25);
});
test("drawing a series alone survives parsing, and an unknown comparison does not", () => {
  expect(query.parseQuery({ comparison: query.NO_COMPARISON }, ["selic", "ipca_12m"], "series").comparison).toBe(query.NO_COMPARISON);
  expect(query.parseQuery({ comparison: "no_such_series" }, ["selic", "ipca_12m"], "series").comparison).toBeUndefined();
  expect(Object.keys(seriesMetadata)).not.toContain(query.NO_COMPARISON);
});
