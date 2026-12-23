import { describe, expect, test } from "bun:test";
import {
  number,
  formatValue,
  formatChange,
  dateLabel,
  change12,
  extremes,
  monthlyChanges,
  monthlyBarChanges,
  monthlyRows,
  periodPoints,
  periodStart,
  roundAxis,
  shiftDays,
  shiftMonths,
  shortDateLabel,
  signedPoints as pointsWithSign,
  yearTotal,
  basisPointChange,
  basisPointDifference,
  basisPointText,
  basisPointUnit,
  priceText,
  rateText,
} from "./numbers";

const irregular = [
  ["2023-12-29", 10],
  ["2024-01-15", 12],
  ["2024-01-30", 11],
  ["2024-02-15", 30],
  ["2024-02-29", 14],
  ["2024-08-31", 20],
  ["2025-02-28", 18],
];

describe("calendar periods", () => {
  test("clamps leap days and long months", () => {
    expect(shiftMonths("2024-02-29", -12)).toBe("2023-02-28");
    expect(shiftMonths("2024-08-31", -6)).toBe("2024-02-29");
    expect(shiftMonths("2025-03-31", -1)).toBe("2025-02-28");
  });
  test("excludes the cutoff and does not insert a baseline", () => {
    expect(periodStart(irregular, "6M")).toBe("2024-08-28");
    expect(periodPoints(irregular, "6M")).toEqual([
      ["2024-08-31", 20],
      ["2025-02-28", 18],
    ]);
    expect(periodPoints(irregular, "Tudo")).toEqual(irregular);
    expect(periodPoints([], "2A")).toEqual([]);
  });
  test("excludes exact-start values and does not invent a baseline", () => {
    expect(
      periodPoints(
        [
          ["2024-08-28", 7],
          ["2025-02-28", 9],
        ],
        "6M",
      ),
    ).toEqual([["2025-02-28", 9]]);
    expect(periodPoints([["2025-02-28", 9]], "1A")).toEqual([["2025-02-28", 9]]);
  });
});

describe("published values", () => {
  test("extrema include an intramonth peak absent from the closing table", () => {
    expect(extremes(irregular)).toEqual({ minimum: ["2023-12-29", 10], maximum: ["2024-02-15", 30] });
    expect(extremes([])).toBeNull();
  });
  test("a twelve-month change uses the calendar rather than twelve rows", () => {
    // February 28's last known value a year earlier is 30, before February 29's close.
    expect(change12(irregular, true)).toBe(-12);
    expect(change12(irregular, false)).toBeCloseTo(-40, 10);
    expect(change12([["2025-01-01", 2]], false)).toBeNull();
    expect(
      change12(
        [
          ["2024-01-01", 0],
          ["2025-01-01", 2],
        ],
        true,
      ),
    ).toBe(2);
    expect(
      change12(
        [
          ["2024-01-01", 0],
          ["2025-01-01", 2],
        ],
        false,
      ),
    ).toBeNull();
  });
  test("monthly table keeps the final observation and leaves absent months absent", () => {
    expect(monthlyRows(irregular)).toEqual([
      ["2023-12-29", 10],
      ["2024-01-30", 11],
      ["2024-02-29", 14],
      ["2024-08-31", 20],
      ["2025-02-28", 18],
    ]);
    expect(monthlyChanges(irregular, "6M")).toEqual([["2025-02-28", -2]]);
  });
  test("bars retain the first monthly movement while summaries start inside the window", () => {
    expect(monthlyBarChanges(irregular, "6M")).toEqual([
      ["2024-08-31", 6],
      ["2025-02-28", -2],
    ]);
    expect(monthlyChanges(irregular, "6M")).toEqual([["2025-02-28", -2]]);
    expect(monthlyBarChanges([["2025-02-28", 9]], "Tudo")).toEqual([["2025-02-28", 0]]);
    expect(monthlyBarChanges([], "Tudo")).toEqual([]);
  });
  test("annual totals distinguish points, relative change and compounded inflation", () => {
    const complete = [["2023-12-01", 10], ...Array.from({ length: 12 }, (_, index) => [`2024-${String(index + 1).padStart(2, "0")}-01`, index === 11 ? 20 : 10])];
    expect(yearTotal(complete, 2024, "points")).toBe(10);
    expect(yearTotal(complete, 2024, "relative")).toBe(100);
    expect(yearTotal([["2024-01-01", 10], ["2024-02-01", 20], ...Array.from({ length: 10 }, (_, index) => [`2024-${String(index + 3).padStart(2, "0")}-01`, 0])], 2024, "inflation")).toBeCloseTo(
      32,
      10,
    );
    expect(yearTotal(irregular, 2022, "inflation")).toBeNull();
    expect(yearTotal([["2024-01-01", 2]], 2024, "points")).toBeNull();
  });
  test("axes use equal round steps and retain fractional tick precision", () => {
    const axis = roundAxis([24, 34]);
    expect(axis.step).toBe(2.5);
    expect(axis.digits).toBe(1);
    expect(axis.ticks).toEqual([22.5, 25, 27.5, 30, 32.5, 35]);
    const small = roundAxis([0.01, 0.02]);
    expect(small.digits).toBe(4);
    expect(small.step).toBe(0.0025);
  });
});

describe("boundary values and Portuguese presentation", () => {
  test("minimum can occur after the first observation and ties keep the first date", () => {
    expect(
      extremes([
        ["2024-01-01", 8],
        ["2024-02-01", 2],
        ["2024-03-01", 2],
        ["2024-04-01", 8],
      ]),
    ).toEqual({ minimum: ["2024-02-01", 2], maximum: ["2024-01-01", 8] });
    expect(change12([], true)).toBeNull();
  });
  test("monthly differences exclude an exact-start close", () => {
    expect(
      monthlyChanges(
        [
          ["2024-07-01", 1],
          ["2024-08-01", 3],
          ["2025-02-01", 7],
        ],
        "6M",
      ),
    ).toEqual([]);
  });
  test("zero baselines are valid for points and unavailable for relative totals", () => {
    const points = [["2023-12-01", 0], ...Array.from({ length: 12 }, (_, index) => [`2024-${String(index + 1).padStart(2, "0")}-01`, 2])];
    expect(yearTotal(points, 2024, "points")).toBe(2);
    expect(yearTotal(points, 2024, "relative")).toBeNull();
  });
  test("axis padding and nearest round step preserve the full data range", () => {
    expect(roundAxis([0, 6])).toEqual({ minimum: 0, maximum: 8, step: 2, ticks: [0, 2, 4, 6, 8], digits: 0 });
    expect(roundAxis([0, 10])).toEqual({ minimum: 0, maximum: 12.5, step: 2.5, ticks: [0, 2.5, 5, 7.5, 10, 12.5], digits: 1 });
    expect(roundAxis([0, 0]).ticks).toEqual([0, 0.25]);
    expect(roundAxis([5, 5]).minimum).toBe(5);
  });
  test("numeric labels keep explicit precision and reject missing or nonfinite values", () => {
    expect(number(1234.5)).toBe("1.234,50");
    expect(number(1.2, 4)).toBe("1,2000");
    expect(number(0)).toBe("0,00");
    for (const value of [null, undefined, NaN, Infinity, -Infinity]) expect(number(value)).toBe("sem dado");
  });
  test("each public unit has one consistent formatter", () => {
    expect(formatValue("brl", 5.12345)).toBe("R$ 5,12");
    expect(formatValue("brl", 5.12345, 4)).toBe("R$ 5,1235");
    expect(formatValue("usd_million", 356800)).toBe("US$ 356,8 bi");
    expect(formatValue("brl_million", 7470000)).toBe("R$ 7,47 tri");
    expect(formatValue("percent", 1.25)).toBe("1,25%");
    expect(formatValue("percent_per_year", 13.75)).toBe("13,75%");
    expect(formatValue("index", 109.95)).toBe("109,95 índice");
    for (const value of [null, undefined, NaN, Infinity]) expect(formatValue("brl", value)).toBe("sem dado");
  });
  test("changes preserve small nonzero values and carry symbols and units", () => {
    expect(formatChange(null)).toBe("Sem base em 12 meses");
    expect(formatChange(0)).toBe("sem mudança");
    expect(formatChange(0.02)).toBe("▲ 0,02 p.p.");
    expect(formatChange(1.25)).toBe("▲ 1,25 p.p.");
    expect(formatChange(-1.25, false)).toBe("▼ 1,25%");
    expect(formatChange(0.00001)).toBe("▲ 0,000010 p.p.");
    expect(formatChange(0.000000001)).toBe("▲ 0,00000000 p.p.");
    expect(formatChange(100)).toBe("▲ 100,00 p.p.");
  });
  test("dates stay in their published calendar day", () => {
    expect(dateLabel("2026-12-14")).toBe("14/12/2026");
    expect(dateLabel("2026-12-14T23:00:00Z")).toBe("14/12/2026");
    expect(dateLabel(null)).toBe("sem data");
    expect(dateLabel(undefined)).toBe("sem data");
  });
});

describe("formatters built once give the same text as before", () => {
  test("numbers use the Brazilian separators and the digits asked for", async () => {
    const { number } = await import("./numbers");
    expect(number(1234.5)).toBe("1.234,50");
    expect(number(1234567.891, 3)).toBe("1.234.567,891");
    expect(number(0.05, 1)).toBe("0,1");
    expect(number(null)).toBe("sem dado");
    expect(number(Number.NaN)).toBe("sem dado");
  });

  test("the same digits can be formatted repeatedly and different digits do not mix", async () => {
    const { number } = await import("./numbers");
    expect([number(1, 0), number(1, 2), number(1, 0), number(2.5, 2)]).toEqual(["1", "1,00", "1", "2,50"]);
  });

  test("the publication moment is shown in São Paulo time", async () => {
    const { publicationLabel } = await import("./numbers");
    expect(publicationLabel("2026-12-17T18:38:59+00:00")).toBe("17/12/2026, 15:38");
    expect(publicationLabel("2026-01-02T02:30:00+00:00")).toBe("01/01/2026, 23:30");
  });

  test("a month is shown as a short name and two-digit year", async () => {
    const { shortMonthLabel } = await import("./numbers");
    expect(shortMonthLabel("2026-12-01")).toBe("dez/26");
    expect(shortMonthLabel("2025-05-01")).toBe("mai/25");
    expect(shortMonthLabel("2026-03-01")).toBe("mar/26");
  });
});

test("scaled flow ticks keep the currency unit and only the decimals needed by their step", async () => {
  const { axisTickDigits, formatValue } = await import("./numbers");
  expect(`${formatValue("brl", 30, axisTickDigits(30_000_000 / 1_000_000))} mi`).toBe("R$ 30 mi");
  expect(`${formatValue("brl", 0.5, axisTickDigits(500_000 / 1_000_000))} mi`).toBe("R$ 0,5 mi");
  expect(`${formatValue("brl", 2.5, axisTickDigits(2_500_000 / 1_000_000))} mi`).toBe("R$ 2,5 mi");
  const digits = Math.min(axisTickDigits(2.5), axisTickDigits(5));
  expect(`${formatValue("brl", 5, digits)} mi`).toBe("R$ 5 mi");
  expect(formatValue("brl", 30, axisTickDigits(30))).toBe("R$ 30");
});

test("changes in basis points are whole, with a sign that is not a hyphen", async () => {
  const { formatValue, signedPoints, withMinusSign } = await import("./numbers");
  expect([25, -25, 0, -0.4, 0.4, -41.6, 1250].map(signedPoints)).toEqual(["+25", "−25", "0", "0", "0", "−42", "+1.250"]);
  expect(formatValue("basis_points", 12)).toBe("+12 pontos-base");
  expect(formatValue("basis_points", -12.2, 1)).toBe("−12 pontos-base");
  expect(formatValue("basis_points", 0)).toBe("0 pontos-base");
  expect(formatValue("basis_points", NaN)).toBe("sem dado");
  expect(["-1,50%", "1,50%", "R$ -5,00", "+12 pontos-base", "−42 pontos-base"].map(withMinusSign)).toEqual(["−1,50%", "1,50%", "R$ −5,00", "+12 pontos-base", "−42 pontos-base"]);
});

test("a change in basis points is rounded from the published decimals, with halves away from zero", () => {
  expect(basisPointChange(13.6, 14.96)).toBe(-136);
  expect(basisPointChange(1.005, 1)).toBe(1);
  expect(basisPointChange(1, 1.005)).toBe(-1);
  expect(basisPointChange(1.0049, 1)).toBe(0);
  expect(basisPointChange(0.05, -0.05)).toBe(10);
  expect(Object.is(basisPointChange(1, 1.0049), 0)).toBe(true);
  expect(basisPointChange(null, 1)).toBeNull();
  expect(basisPointChange(1, undefined)).toBeNull();
});

test("a difference keeps its decimals without binary noise, and its halves round away from zero", () => {
  expect(basisPointDifference(12.345, 12.22)).toBe(12.5);
  expect(basisPointDifference(12.22, 12.345)).toBe(-12.5);
  expect([12.5, -12.5, 0.5, -0.5, -0.49].map(pointsWithSign)).toEqual(["+13", "−13", "+1", "−1", "0"]);
  expect(basisPointText(-0.5)).toBe("−1 ponto-base");
  expect(basisPointDifference(null, 1)).toBeNull();
  expect(basisPointDifference(1, undefined)).toBeNull();
});

test("calendar days cross months and leap years", () => {
  expect(shiftDays("2028-03-01", -1)).toBe("2028-02-29");
  expect(shiftDays("2026-12-18", -365)).toBe("2025-12-18");
  expect(shiftDays("2026-12-31", 1)).toBe("2027-01-01");
});

test("the short date keeps the day, the month and two digits of the year", () => {
  expect(shortDateLabel("2026-12-18")).toBe("18/12/26");
});

test("a rate that is not a number gives no change", () => {
  for (const missing of [NaN, Infinity, -Infinity]) {
    expect(basisPointChange(missing, 1)).toBeNull();
    expect(basisPointChange(1, missing)).toBeNull();
  }
});

test("rates written with an exponent are compared by their value", () => {
  expect(String(1e-7)).toContain("e");
  expect(basisPointChange(1e-7, 0)).toBe(0);
  expect(basisPointChange(0.01, 1e-7)).toBe(1);
  expect(basisPointChange(-1e-7, 0.005)).toBe(-1);
  expect(basisPointChange(1.5e21, 1.5e21)).toBe(0);
  expect(basisPointChange(2e21, 1e21)).toBe(1e23);
});

test("only one basis point is singular", () => {
  expect([1, -1, 0, 2].map(basisPointUnit)).toEqual(["ponto-base", "ponto-base", "pontos-base", "pontos-base"]);
});

test("rates, prices and changes are written the same way on every rate page", () => {
  expect([13.6, -0.02, null].map(rateText)).toEqual(["13,60%", "−0,02%", "sem dado"]);
  expect([1043.98, -12.3, undefined].map(priceText)).toEqual(["R$\u00a01.043,98", "R$\u00a0−12,30", "sem dado"]);
  expect([25, -1, 0, null, NaN].map(basisPointText)).toEqual(["+25 pontos-base", "−1 ponto-base", "0 pontos-base", "sem dado", "sem dado"]);
  expect(formatValue("basis_points", 1)).toBe("+1 ponto-base");
});
