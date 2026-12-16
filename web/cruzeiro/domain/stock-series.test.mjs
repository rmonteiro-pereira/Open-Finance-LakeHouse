import { describe, expect, test } from "bun:test";
import { parseQuery } from "./query";
import { monthEndCloses, monthEndClosesFromColumns, stockAsSeries, stockCodeFromKey, stockKey } from "./stock-series";

function day(date, close) {
  return { date, open: close, high: close, low: close, close, volume: 1, previous: close };
}

describe("stock month-end closes", () => {
  test("the close on the last trading day of each month, even when it is not the 31st", () => {
    const rows = [day("2026-01-02", 10), day("2026-01-29", 11), day("2026-01-30", 12), day("2026-02-02", 13), day("2026-02-27", 14)];
    expect(monthEndCloses(rows)).toEqual([
      ["2026-01-30", 12],
      ["2026-02-27", 14],
    ]);
  });

  test("a month with a single day gives that day, and missing months are not filled", () => {
    const rows = [day("2026-01-15", 10), day("2026-04-09", 20)];
    expect(monthEndCloses(rows)).toEqual([
      ["2026-01-15", 10],
      ["2026-04-09", 20],
    ]);
  });

  test("month-end closes from columns match the ones from rows", () => {
    const rows = [day("2026-01-29", 11), day("2026-01-30", 12), day("2026-02-27", 14)];
    const columns = { date: rows.map((row) => row.date), open: [], high: [], low: [], close: rows.map((row) => row.close), volume: [] };
    expect(monthEndClosesFromColumns(columns)).toEqual(monthEndCloses(rows));
  });

  test("a stock becomes a comparable series named after the company", () => {
    const series = stockAsSeries({ code: "PETR4", name: "Petrobras PN", sector: "Petróleo e gás" }, monthEndCloses([day("2026-01-30", 12)]));
    expect(series.key).toBe("acao_PETR4");
    expect(series.label).toBe("Petrobras PN");
    expect(series.points).toEqual([["2026-01-30", 12]]);
    expect(series.sourceLabel).toContain("COTAHIST");
  });
});

describe("stock keys in the address", () => {
  const keys = ["selic_meta", "usd_brl", "ipca", "acao_PETR4", "acao_^BVSP"];

  test("a stock key round-trips through the comparison query", () => {
    expect(stockCodeFromKey(stockKey("PETR4"))).toBe("PETR4");
    const parsed = parseQuery({ selected: "acao_PETR4,usd_brl,ipca" }, keys, "comparison");
    expect(parsed.selected).toBe("acao_PETR4,usd_brl,ipca");
  });

  test("a stock outside the watchlist or not in the release is refused", () => {
    expect(parseQuery({ selected: "acao_^BVSP,usd_brl" }, keys, "comparison").selected).toBe("usd_brl");
    expect(parseQuery({ selected: "acao_VALE3,usd_brl" }, keys, "comparison").selected).toBe("usd_brl");
    expect(parseQuery({ selected: "acao_PETR4" }, ["usd_brl"], "comparison").selected).toBe("none");
  });
});
