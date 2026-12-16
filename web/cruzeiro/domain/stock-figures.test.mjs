import { describe, expect, test } from "bun:test";
import { dayChange, filterStocks, formatShareVolume, stockSectors, summarizeStock, summarizeStockColumns, yearExtremes } from "./stock-figures";

function day(date, close, previous, high = close, low = close, volume = 100) {
  return { date, open: close, high, low, close, volume, previous };
}

describe("stock figures", () => {
  test("the day change is the close against the previous close", () => {
    expect(dayChange(day("2026-12-11", 110, 100))).toBeCloseTo(10, 10);
    expect(dayChange(day("2026-12-11", 90, 100))).toBeCloseTo(-10, 10);
  });

  test("twelve month extremes use every high and low, not the closes", () => {
    const rows = [day("2025-12-10", 50, 50, 500, 1), day("2025-12-12", 10, 10, 12, 8), day("2026-03-01", 20, 10, 40, 9), day("2026-12-12", 15, 20, 16, 14)];
    expect(yearExtremes(rows)).toEqual({ high: { value: 40, date: "2026-03-01" }, low: { value: 8, date: "2025-12-12" } });
  });

  const companies = [
    { code: "AAA3", name: "Álamo", sector: "Energia" },
    { code: "BBB3", name: "Bravo", sector: "Saúde" },
    { code: "CCC3", name: "Cedro", sector: "Energia" },
  ];
  const summaries = [
    summarizeStock(companies[0], [day("2026-12-12", 30, 20, 31, 19)]),
    summarizeStock(companies[1], [day("2026-12-12", 10, 20, 12, 9)]),
    summarizeStock(companies[2], [day("2026-12-12", 20, 20, 60, 5)]),
  ];

  test("filters by text without regard to case, accents kept, and by sector", () => {
    expect(filterStocks(summaries, "bbb", "Todos", "name", false).map((item) => item.company.code)).toEqual(["BBB3"]);
    expect(filterStocks(summaries, "", "Energia", "name", false).map((item) => item.company.code)).toEqual(["AAA3", "CCC3"]);
    expect(filterStocks(summaries, "álamo", "Todos", "name", false)).toHaveLength(1);
  });

  test("sorts by each field in both directions", () => {
    const codes = (field, descending) => filterStocks(summaries, "", "Todos", field, descending).map((item) => item.company.code);
    expect(codes("price", false)).toEqual(["BBB3", "CCC3", "AAA3"]);
    expect(codes("change", true)).toEqual(["AAA3", "CCC3", "BBB3"]);
    expect(codes("volume", false)).toHaveLength(3);
    expect(codes("range", true)).toEqual(["CCC3", "AAA3", "BBB3"]);
    expect(codes("name", true)).toEqual(["CCC3", "BBB3", "AAA3"]);
  });

  test("sectors keep first-seen order after Todos", () => {
    expect(stockSectors(companies)).toEqual(["Todos", "Energia", "Saúde"]);
  });
});

describe("summary from columns", () => {
  test("matches the summary built from every row", () => {
    const dates = ["2025-01-02", "2025-12-15", "2026-06-01", "2026-12-11"];
    const columns = { date: dates, open: [9, 10, 20, 30], high: [50, 11, 25, 31], low: [1, 9, 18, 29], close: [10, 10.5, 22, 30.5], volume: [1, 2, 3, 4] };
    const company = { code: "PETR4", name: "Petrobras PN", sector: "Petróleo e gás" };
    const rows = dates.map((date, index) => ({
      date,
      open: columns.open[index],
      high: columns.high[index],
      low: columns.low[index],
      close: columns.close[index],
      volume: columns.volume[index],
      previous: index ? columns.close[index - 1] : columns.open[0],
    }));
    const fromRows = summarizeStock(company, rows);
    const fromColumns = summarizeStockColumns(company, columns);
    expect(fromColumns.last).toEqual(fromRows.last);
    expect(fromColumns.yearHigh).toBe(31);
    expect(fromColumns.yearLow).toBe(9);
  });
});

describe("share volume", () => {
  test("uses a short scale with pt-BR numbers and the unit", () => {
    expect(formatShareVolume(63_693_800)).toBe("63,7 mi ações");
    expect(formatShareVolume(1_240_000_000)).toBe("1,2 bi ações");
    expect(formatShareVolume(1_000_000)).toBe("1,0 mi ações");
    expect(formatShareVolume(999_900)).toBe("999.900 ações");
    expect(formatShareVolume(2_500)).toBe("2.500 ações");
  });
});
