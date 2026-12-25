import { expect, test } from "bun:test";
import { curveFigures } from "./curve-figures";
import { curveSummary, maturityHistory, slopeHistory } from "./curve-history";
import { calculationNotes } from "./curve-notes";
import { chosenPoint, curveAddress, curvePageQuery, pointsOfEveryDay, readCurveChoices } from "./curve-query";
import { curveOpeningSentence } from "./curve-reading";
import { earlierForwardSteps, forwardSteps, stepPoints } from "./forward-steps";
import { contractColumns, contractsNote } from "./futures-contracts";
import { selectDay } from "./rate-page-query";

const LONG_TERM = "2028-12-19";
function curveDay(day, { rates = {}, twoYears = 13.25, fiveYears = 13.125, real = 7.5, implied = 5.25, forwards = {} } = {}) {
  const term = (years, nominal) => ({ years, date: LONG_TERM, nominal, real, implied });
  const instruments = Object.entries(rates).map(([key, rate]) => ({
    key,
    maturity: key.slice(-10),
    rate,
    drawnOn: "nominal",
    impliedInflation: null,
    forwardRate: forwards[key] ?? null,
    hasCoupons: key.startsWith("NTN-F"),
    contracts: null,
  }));
  return { day, instruments, terms: [term(2, twoYears), term(5, fiveYears)] };
}
const shown = curveDay("2026-12-18", { rates: { "LTN:2028-01-01": 13.6, "LTN:2030-01-01": 13.5, "LTN:2032-01-01": 13.4 } });

test("the figures say the rate, its changes in one day and one month, and what each one means", () => {
  const dayBefore = curveDay("2026-12-17", { twoYears: 13.26, fiveYears: 13.12 });
  const monthBefore = curveDay("2026-11-18", { twoYears: 13.75, fiveYears: 14, real: null, implied: null });
  const [twoYears, fiveYears, real, implied, slope] = curveFigures({ shown, dayBefore, monthBefore }, null);
  expect(twoYears).toEqual({
    name: "Juro de 2 anos",
    value: "13,25%",
    changes: "1 dia −1 · 1 mês −50",
    notes: ["Taxa fixa por ano para emprestar de 18/12/26 até dez/28."],
  });
  expect(fiveYears.changes).toBe("1 dia +1 · 1 mês −88");
  expect(real).toMatchObject({ value: "7,50%", changes: "1 dia 0 · 1 mês sem dado" });
  expect(implied.value).toBe("5,25%");
  // The slope is -12.5 now, -14 a day before and 25 a month before.
  expect(slope).toEqual({
    name: "Inclinação: 5 menos 2 anos",
    value: "−13",
    unit: "pontos-base",
    changes: "1 dia +2 · 1 mês −38",
    notes: ["Curva invertida: o prazo de 5 anos paga menos que o de 2."],
  });
});

test("a figure without a value gives the reason that fits it", () => {
  const short = curveDay("2026-12-18", { fiveYears: null, real: null, implied: null });
  const [twoYears, fiveYears, real, , slope] = curveFigures({ shown: short }, "Sem contratos de juro real.");
  expect(twoYears.changes).toBe("1 dia sem dado · 1 mês sem dado");
  expect(fiveYears).toEqual({ name: "Juro de 5 anos", value: "sem dado", notes: ["Sem títulos que delimitem este prazo."] });
  expect(real.notes).toEqual(["Sem contratos de juro real."]);
  expect(slope).toEqual({ name: "Inclinação: 5 menos 2 anos", value: "sem dado", notes: ["Sem títulos que delimitem este prazo."] });
  for (const figure of curveFigures({}, null)) expect(figure.notes).toEqual(["Dia anterior ao início desta fonte."]);
});

test("the slope figure tells an even curve from one that rises", () => {
  const slopeNote = (fiveYears) => curveFigures({ shown: curveDay("2026-12-18", { fiveYears }) }, null)[4];
  expect(slopeNote(13.254).notes).toEqual(["Os prazos de 5 e 2 anos têm a mesma taxa em pontos-base."]);
  expect(slopeNote(13.26)).toMatchObject({ value: "+1", unit: "ponto-base", notes: ["Quanto o prazo de 5 anos paga a mais que o de 2."] });
});

test("the opening sentence counts falls and rises and names the largest move", () => {
  const earlier = curveDay("2026-11-18", { rates: { "LTN:2028-01-01": 13.5, "LTN:2030-01-01": 13.9, "LTN:2032-01-01": 13.4, "LTN:2027-01-01": 20 } });
  expect(curveOpeningSentence(shown, earlier, "30")).toBe(
    "Em 1 mês, o juro prefixado caiu em 1, subiu em 1 e ficou igual em 1 dos 3 vencimentos comparados. O maior movimento foi em jan/30: de 13,90% para 13,50%, queda de 40 pontos-base. O prazo de 5 anos está abaixo do de 2 anos em 13 pontos-base.",
  );
  const lower = curveDay("2026-12-17", { rates: { "LTN:2028-01-01": 13.59, "LTN:2030-01-01": 13.49, "LTN:2032-01-01": 13.39 } });
  expect(curveOpeningSentence(shown, lower, "1")).toStartWith(
    "Em 1 dia, o juro prefixado subiu em todos os vencimentos. O maior movimento foi em jan/28: de 13,59% para 13,60%, alta de 1 ponto-base.",
  );
  expect(curveOpeningSentence(shown, shown, "7")).toContain("ficou estável em todos os vencimentos. O maior movimento foi em jan/28: de 13,60% para 13,60%, sem variação em pontos-base.");
  expect(curveOpeningSentence(shown, undefined, "365")).toBe("Sem dado para comparar os vencimentos prefixados neste intervalo.");
});

test("the opening sentence says when the shape of the curve is not known or even", () => {
  const rates = { "LTN:2028-01-01": 13.6 };
  expect(curveOpeningSentence(curveDay("2026-12-18", { rates, fiveYears: null }), shown, "30")).toEndWith("Sem dado para comparar os prazos de 5 e 2 anos.");
  expect(curveOpeningSentence(curveDay("2026-12-18", { rates, fiveYears: 13.25 }), shown, "30")).toEndWith("Os prazos de 5 e 2 anos têm a mesma taxa em pontos-base.");
  expect(curveOpeningSentence(curveDay("2026-12-18", { rates, fiveYears: 13.26 }), shown, "30")).toEndWith("O prazo de 5 anos está acima do de 2 anos em 1 ponto-base.");
});

const days = ["2026-11-17", "2026-11-18", "2026-12-16", "2026-12-17", "2026-12-18"];

test("the history has every published day of the period, with a gap where the bond has no quote", () => {
  const quotes = [
    ["2026-11-17", 15, 6, null],
    ["2026-11-18", 14.5, null, null],
    ["2026-12-16", 13.7, 5.5, null],
    ["2026-12-18", 13.6, 5.4, null],
  ];
  expect(maturityHistory(quotes, "nominal", days, "2026-12-18", "1M")).toEqual({ days: days.slice(1), values: [14.5, 13.7, null, 13.6] });
  expect(maturityHistory(quotes, "implied", days, "2026-12-17", "1A")).toEqual({ days: days.slice(0, 4), values: [6, null, 5.5, null] });
});

test("the history of a contract has its count on each day, and the implied inflation has none", () => {
  const quotes = [
    ["2026-12-16", 11.7, 4.5, 30],
    ["2026-12-18", 11.6, 4.4, 12000],
  ];
  expect(maturityHistory(quotes, "real", days, "2026-12-18", "1M").contracts).toEqual([null, 30, null, 12000]);
  expect(maturityHistory(quotes, "implied", days, "2026-12-18", "1M").contracts).toBeUndefined();
  expect(contractsNote("nominal", 12000)).toBe(" · 12.000 contratos");
  expect(contractsNote("nominal", 0)).toBe(" · 0 contratos");
  expect(contractsNote("implied", 12000)).toBe("");
  expect(contractsNote("real", null)).toBe("");
});

test("the slope history ends on the chosen day and starts at most five years before", () => {
  expect(slopeHistory(["2020-01-02", ...days], [9, 1, 2, 3, null, 5], "2026-12-17")).toEqual({ days: days.slice(0, 4), values: [1, 2, 3, null] });
});

test("the summary reads the last day with a value and the change since the first one", () => {
  const history = { days: days.slice(1), values: [14.5, 13.7, 13.65, null] };
  expect(curveSummary(history, "rate")).toEqual([
    { label: "Última", value: "13,65%", date: "17/12/2026" },
    { label: "Menor", value: "13,65%" },
    { label: "Maior", value: "14,50%" },
    { label: "Variação", value: "−85 pontos-base" },
  ]);
  const slopes = curveSummary({ days: days.slice(0, 2), values: [-12.5, 10] }, "slope");
  expect(slopes.map(({ value }) => value)).toEqual(["+10 pontos-base", "−13 pontos-base", "+10 pontos-base", "+23 pontos-base"]);
  expect(curveSummary({ days: ["2026-12-18"], values: [null] }, "rate")).toEqual([]);
});

const forwards = { "LTN:2028-01-01": 13.6, "LTN:2030-01-01": 13.45, "LTN:2032-01-01": 13.2 };
const chosen = { ...curveDay("2026-12-18", { rates: { "LTN:2032-01-01": 13.4, "LTN:2028-01-01": 13.6, "LTN:2030-01-01": 13.5, "NTN-F:2037-01-01": 13.9 }, forwards }) };

test("each forward step starts where the previous one ends, and the first on the trade date", () => {
  expect(forwardSteps(chosen).map(({ start, end, rate }) => [start, end, rate])).toEqual([
    ["2026-12-18", "2028-01-01", 13.6],
    ["2028-01-01", "2030-01-01", 13.45],
    ["2030-01-01", "2032-01-01", 13.2],
  ]);
  expect(stepPoints(forwardSteps(chosen))).toEqual([
    ["2026-12-18", 13.6],
    ["2028-01-01", 13.45],
    ["2030-01-01", 13.2],
    ["2032-01-01", 13.2],
  ]);
});

test("the earlier steps keep the bonds of the chosen day, start on it, and leave a gap where one is missing", () => {
  const rates = { "LTN:2027-01-01": 14, "LTN:2028-01-01": 14.1, "LTN:2029-01-01": 14.2, "LTN:2030-01-01": 14.3 };
  const earlier = curveDay("2026-11-18", { rates, forwards: rates });
  expect(earlierForwardSteps(chosen, earlier).map(({ start, end }) => [start, end])).toEqual([
    ["2027-01-01", "2028-01-01"],
    ["2029-01-01", "2030-01-01"],
  ]);
  const points = stepPoints(earlierForwardSteps(chosen, earlier));
  expect(points.map(([date]) => date)).toEqual(["2027-01-01", "2028-01-01", "2028-01-01", "2029-01-01", "2030-01-01"]);
  expect(points[2][1]).toBeNaN();
  const withoutOldest = curveDay("2026-11-18", { rates: { "LTN:2028-01-01": 14.1 }, forwards: { "LTN:2028-01-01": 14.1 } });
  expect(earlierForwardSteps(chosen, withoutOldest)[0].start).toBe("2026-12-18");
  expect(earlierForwardSteps(chosen, undefined)).toEqual([]);
  expect(stepPoints([])).toEqual([]);
});

test("unknown choices in the address fall back to the opening view", () => {
  const opening = { source: "tesouro", view: "three", distances: ["30", "365"], period: "1A", slope: "2-5", curve: "nominal", requestedKey: "" };
  expect(readCurveChoices({}, "tesouro")).toEqual(opening);
  expect(readCurveChoices({ source: "anbima", view: "x", compare: "2", period: "9A", slope: "3-4", curve: "x" }, "tesouro")).toEqual(opening);
  const asked = { view: "many", compare: "none", period: "5A", slope: "1-2", curve: "real,NTN-B Principal:2029-05-15" };
  expect(readCurveChoices(asked, "tesouro")).toMatchObject({ view: "many", distances: [], period: "5A", slope: "1-2", curve: "real", requestedKey: "NTN-B Principal:2029-05-15" });
});

test("the page opens on the first source of the release, and B3's futures have no period over a year", () => {
  expect(readCurveChoices({}, "di")).toMatchObject({ source: "di", period: "1A" });
  expect(readCurveChoices({ source: "tesouro", period: "5A" }, "di")).toMatchObject({ source: "tesouro", period: "5A" });
  expect(readCurveChoices({ source: "di", period: "5A" }, "di").period).toBe("1A");
  expect(readCurveChoices({ source: "di", period: "3M" }, "di").period).toBe("3M");
});

test("the history of the futures opens on the contract of January 2029 while the curve has it", () => {
  const contracts = [
    { key: "DI1F28", maturity: "2028-01-03", contracts: 1 },
    { key: "DI1F29", maturity: "2029-01-02", contracts: 1 },
    { key: "DI1F33", maturity: "2033-01-03", contracts: 1 },
  ];
  expect(chosenPoint(contracts, "").key).toBe("DI1F29");
  expect(chosenPoint([contracts[0], contracts[2]], "").key).toBe("DI1F33");
  expect(chosenPoint(contracts, "DI1F28").key).toBe("DI1F28");
});

test("every DI contract is listed by maturity in three columns, with its change in a day", () => {
  const contract = (key, maturity, rate) => ({ key, maturity, rate, contracts: 7 });
  const listed = {
    day: "2026-05-04",
    instruments: [
      contract("DI1F30", "2030-01-02", 11),
      contract("DAPK29", "2029-05-15", 6),
      contract("DI1F28", "2028-01-03", 11.5),
      contract("DI1F29", "2029-01-02", 11.2),
      contract("DI1F31", "2031-01-02", 11.1),
    ],
  };
  const columns = contractColumns(listed, { instruments: [contract("DI1F28", "2028-01-03", 11.625), contract("DI1F29", "2029-01-02", 11.2)] });
  expect(columns.map((column) => column.map(({ symbol, change }) => [symbol, change]))).toEqual([
    [
      ["DI1F28", -13],
      ["DI1F29", 0],
    ],
    [
      ["DI1F30", null],
      ["DI1F31", null],
    ],
    [],
  ]);
  expect(columns[0][0]).toEqual({ symbol: "DI1F28", maturity: "2028-01-03", rate: 11.5, change: -13, contracts: 7 });
});

test("the notes count the days of the release, and leave out a source that it does not carry", () => {
  const futures = { days: ["2025-12-19", "2026-01-02", "2026-05-04"], daysWithoutReal: 2 };
  const notes = calculationNotes(futures, ["2026-12-17", "2026-12-18"]);
  expect(notes).toHaveLength(6);
  expect(notes[4]).toBe(
    "Há 3 dias de B3 entre 19/12/2025 e 04/05/2026; não há arquivo em 24 e 31/12/2025. Em dois dias, o arquivo veio sem DAP: juro real e inflação implícita ficam sem dado, inclusive nas comparações.",
  );
  expect(notes[5]).toStartWith("Tesouro Direto: cotações de venda dos últimos cinco anos, até 18/12/2026.");
  const complete = calculationNotes({ days: ["2026-02-02", "2026-02-03"], daysWithoutReal: 0 }, []);
  expect(complete.at(-1)).toBe("Há 2 dias de B3 entre 02/02/2026 e 03/02/2026.");
  expect(calculationNotes({ days: ["2025-12-19", "2025-12-24", "2026-01-02"], daysWithoutReal: 1 }, [])[4]).toContain("entre 19/12/2025 e 02/01/2026. Em um dia,");
  expect(calculationNotes({ days: [], daysWithoutReal: 0 }, ["2026-12-18"]).join(" ")).not.toContain("B3");
});

test("the history opens on the longest point without coupons and keeps the one asked for while the curve has it", () => {
  const points = [
    { key: "LTN:2028-01-01", contracts: null },
    { key: "LTN:2029-01-01", maturity: "2029-01-01", contracts: null },
    { key: "LTN:2032-01-01", contracts: null },
    { key: "NTN-F:2037-01-01", hasCoupons: true, contracts: null },
  ];
  expect(chosenPoint(points, "").key).toBe("LTN:2032-01-01");
  expect(chosenPoint(points, "NTN-F:2037-01-01").key).toBe("NTN-F:2037-01-01");
  expect(chosenPoint(points, "LTN:2031-01-01").key).toBe("LTN:2032-01-01");
  expect(chosenPoint([], "LTN:2028-01-01")).toBeUndefined();
});

test("the canonical address holds every choice, the pinned days and a day that is not the last", () => {
  const selection = selectDay({ day: "2026-12-16" }, days);
  const choices = readCurveChoices({ compare: "none" }, "tesouro");
  expect(curvePageQuery(selection, ["2026-11-17"], choices, "LTN:2032-01-01")).toEqual({
    source: "tesouro",
    view: "three",
    compare: "none",
    period: "1A",
    slope: "2-5",
    curve: "nominal,LTN:2032-01-01",
    day: "2026-12-16",
    pinned: "2026-11-17",
  });
  expect(curveAddress("real", "")).toBe("real");
});

test("a bond or contract of any day drawn can be chosen, with the numbers of the first day that has it", () => {
  const point = (key, maturity, rate) => ({ key, maturity, hasCoupons: false, contracts: 2000, rate });
  const chosenDay = [point("DAPK30", "2030-05-15", 7)];
  const otherDay = [point("DAPK29", "2029-05-15", 8), point("DAPK30", "2030-05-15", 9)];
  expect(pointsOfEveryDay([chosenDay, otherDay]).map(({ key, rate }) => [key, rate])).toEqual([
    ["DAPK29", 8],
    ["DAPK30", 7],
  ]);
  expect(chosenPoint(pointsOfEveryDay([[], otherDay]), "DAPK29").key).toBe("DAPK29");
  expect(pointsOfEveryDay([[], []])).toEqual([]);
});

test("a source without published days has an address with its choices and no day", () => {
  const choices = readCurveChoices({ source: "di", day: "2026-12-18" }, "tesouro");
  expect(curvePageQuery(null, [], choices, "")).toMatchObject({ source: "di", view: "three", curve: "nominal" });
  expect(curvePageQuery(null, [], choices, "")).not.toHaveProperty("day");
});

test("curve transport rounds only computed histories and compacts decimal columns", async () => {
  const { encodeCurveHistory, decodeCurveHistory } = await import("./curve-history");
  const history = { days: ["2030-01-01", "2030-01-02", "2030-01-03"], values: [12.34499949999, 12.345678901234567, null] };
  expect(decodeCurveHistory(encodeCurveHistory(history))).toEqual(history);
  const encoded = encodeCurveHistory(history, { roundsComputedValues: true });
  expect(typeof encoded.values).toBe("string");
  expect(decodeCurveHistory(encoded).values).toEqual([12.3449995, 12.3456789, null]);
});

test("curve point columns preserve quotes, missing volume and coupon flags exactly", async () => {
  const { encodeCurvePoints, decodeCurvePoints } = await import("./rate-curve");
  const points = [
    { key: "LTN:2030-01-01", maturity: "2030-01-01", rate: 12.34499949999, hasCoupons: false, contracts: null },
    { key: "DI1F31", maturity: "2031-01-02", rate: 12.345678901234567, hasCoupons: true, contracts: 1234 },
  ];
  expect(decodeCurvePoints(encodeCurvePoints(points))).toEqual(points);
  expect(decodeCurvePoints(encodeCurvePoints([]))).toEqual([]);
});

test("computed negative zero remains compact and tiny falls keep their text", async () => {
  const { encodeCurveHistory, decodeCurveHistory, curveSummary } = await import("./curve-history");
  const history = { days: Array.from({ length: 30 }, (_, index) => `2026-12-${String(index + 1).padStart(2, "0")}`), values: Array(30).fill(8.12345678) };
  history.values[0] = -1e-12;
  const encoded = encodeCurveHistory(history, { roundsComputedValues: true });
  expect(typeof encoded.values).toBe("string");
  const fall = { days: ["2026-12-01", "2026-12-02"], values: [8.1, 8.1 - 1e-12] };
  expect(curveSummary(decodeCurveHistory(encodeCurveHistory(fall, { roundsComputedValues: true })), "rate")).toEqual(curveSummary(fall, "rate"));
});
