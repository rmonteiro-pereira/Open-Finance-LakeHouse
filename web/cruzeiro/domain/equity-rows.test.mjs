import { describe, expect, test } from "bun:test";
import fixture from "./equity-daily-fixture.json";
import { groupEquityRows } from "./equity-rows";
import { companyForCode, DEFAULT_STOCK_CODE } from "./stock-companies";

// The fixture only has the shape of the published table; its numbers are made up for tests.
describe("published daily prices", () => {
  test("rows are grouped per code in date order, whatever order they arrive in", () => {
    const histories = groupEquityRows([...fixture].reverse());
    expect([...histories.keys()].sort()).toEqual(["PETR4", "VALE3"]);
    const petrobras = histories.get("PETR4");
    expect(petrobras).toHaveLength(30);
    expect(petrobras.map((day) => day.date)).toEqual([...petrobras.map((day) => day.date)].sort());
  });

  test("each day points at the close before it, and the first day uses its own open", () => {
    const days = groupEquityRows(fixture).get("VALE3");
    expect(days[0].previous).toBe(days[0].open);
    expect(days[5].previous).toBe(days[4].close);
  });

  test("a repeated day keeps the last row", () => {
    const first = fixture[0];
    const histories = groupEquityRows([first, { ...first, close: 99 }]);
    expect(histories.get(first.symbol)).toHaveLength(1);
    expect(histories.get(first.symbol)[0].close).toBe(99);
  });

  test("known codes get a plain name and unknown codes show the code alone", () => {
    expect(companyForCode("VALE3").name).toBe("Vale ON");
    expect(companyForCode("ZZZZ9")).toEqual({ code: "ZZZZ9", name: "ZZZZ9", sector: "Outros" });
    expect(DEFAULT_STOCK_CODE).toBe("PETR4");
  });
});
