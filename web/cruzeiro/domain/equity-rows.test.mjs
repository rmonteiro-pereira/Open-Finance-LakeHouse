import { describe, expect, test } from "bun:test";
import fixture from "./equity-daily-fixture.json";
import { groupEquityColumns, stockRows } from "./equity-rows";
import { companyForCode, DEFAULT_STOCK_CODE, isWatchlistCode, watchlistCompanies } from "./stock-companies";

function toColumns(rows) {
  const names = ["symbol", "date", "open", "high", "low", "close", "volume"];
  return Object.fromEntries(names.map((name) => [name, rows.map((row) => row[name])]));
}

// The fixture only has the shape of the published table; its numbers are made up for tests.
describe("published daily prices", () => {
  test("columns are grouped per code in date order, whatever order they arrive in", async () => {
    const byCode = await groupEquityColumns(toColumns([...fixture].reverse()));
    // The fixture also carries an index row, which is not on the watchlist.
    expect(Object.keys(byCode).sort()).toEqual(["PETR4", "VALE3"]);
    const petrobras = byCode.PETR4;
    expect(petrobras.date).toHaveLength(30);
    expect(petrobras.date).toEqual([...petrobras.date].sort());
    expect(petrobras.close).toHaveLength(30);
  });

  test("each day points at the close before it, and the first day uses its own open", async () => {
    const days = stockRows((await groupEquityColumns(toColumns(fixture))).VALE3);
    expect(days[0].previous).toBe(days[0].open);
    expect(days[5].previous).toBe(days[4].close);
  });

  test("rows can start from a later index and still point at the close before", async () => {
    const columns = (await groupEquityColumns(toColumns(fixture))).VALE3;
    const tail = stockRows(columns, 10);
    expect(tail).toHaveLength(20);
    expect(tail[0].previous).toBe(columns.close[9]);
  });

  test("a repeated day keeps the last row", async () => {
    const first = fixture[0];
    const byCode = await groupEquityColumns(toColumns([first, { ...first, close: 99 }]));
    expect(byCode[first.symbol].close).toEqual([99]);
  });

  test("only watchlist codes have a company; others are refused", () => {
    expect(companyForCode("VALE3")).toEqual({ code: "VALE3", name: "Vale ON", sector: "Mineração" });
    expect(isWatchlistCode("^BVSP")).toBe(false);
    expect(isWatchlistCode("toString")).toBe(false);
    expect(() => companyForCode("ZZZZ9")).toThrow();
    expect(DEFAULT_STOCK_CODE).toBe("PETR4");
  });

  test("the watchlist has fifteen companies in code order", () => {
    const codes = watchlistCompanies().map((company) => company.code);
    expect(codes).toHaveLength(15);
    expect(codes).toEqual([...codes].sort());
  });
});
