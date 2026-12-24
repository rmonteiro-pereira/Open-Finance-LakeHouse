import { expect, test } from "bun:test";
import { HISTORY_POINT_CAP } from "./chart-line";
import { selectDay } from "./rate-page-query";
import { bondType } from "./treasury-bonds";
import { bondsPageQuery, chosenBond, comparedBonds, readBondsChoices, requestedBonds, unreadChosenBond } from "./treasury-bonds-query";
import { BOND_PERIODS, comparedBondSummary, historyStartNote, historySummary, historyWindow, periodFirstDay, priceNote, quotesBetween } from "./treasury-bond-history";
import { bondChanges, missingValueReasons, openingSentence } from "./treasury-changes";
import { bondColumns, defaultBond, treasuryDay, unknownProducts, unquotedBond } from "./treasury-day";
import { bondFigures } from "./treasury-sheet";
import { isTreasuryBondDayMart, isTreasuryDaySlice, isTreasuryQuoteSlice, treasuryQuoteDays } from "./treasury-rows";

function quote(family, maturity, changes = {}) {
  const products = { LTN: "Tesouro Prefixado", "NTN-F": "Tesouro Prefixado com Juros Semestrais", "NTN-B Principal": "Tesouro IPCA+", LFT: "Tesouro Selic" };
  return { bond: products[family], bond_key: `${family}:${maturity}`, maturity, years_to_maturity: 3, yield: 13.5, buy_rate: 13.4, sell_price: 800, ...changes };
}
const bondDay = (key, businessDays, firstDay = "2025-01-02") => ({ trade_date: "2026-12-18", bond_key: key, business_days: businessDays, first_quote_date: firstDay });

const quotes = [quote("LTN", "2032-01-01"), quote("LTN", "2028-01-01"), quote("NTN-F", "2032-01-01"), quote("LFT", "2031-03-01")];
const bondDays = [bondDay("LTN:2032-01-01", 1261), bondDay("LTN:2028-01-01", 260), bondDay("NTN-F:2032-01-01", 1260), bondDay("LFT:2031-03-01", 1050)];
const day = treasuryDay(quotes, bondDays);
const fixedRate = day.filter((bond) => bond.type === "prefixado");
const release = [
  { key: "LTN:2032-01-01", name: "Tesouro Prefixado", quoteDate: "2026-12-18" },
  { key: "LTN:2028-01-01", name: "Tesouro Prefixado", quoteDate: "2026-12-18" },
  { key: "NTN-F:2032-01-01", name: "Tesouro Prefixado com Juros Semestrais", quoteDate: "2026-12-18" },
  { key: "LTN:2027-01-01", name: "Tesouro Prefixado", quoteDate: "2026-12-10" },
  { key: "LTN:2029-01-01", name: "Tesouro Prefixado", quoteDate: "2026-12-18" },
  { key: "LFT:2031-03-01", name: "Tesouro Selic", quoteDate: "2026-12-18" },
  { key: "LTN:2040-01-01", name: "Tesouro Prefixado", quoteDate: null },
];
const reserve = { key: "Tesouro Reserva:2036-01-01", name: "Tesouro Reserva", quoteDate: null };

test("a release without the bond mart still shows its quotes, and says what it does not know", () => {
  const [bond] = treasuryDay([quote("LTN", "2032-01-01")], []);
  expect(bond).toMatchObject({ rate: 13.5, businessDays: null, years: 3, firstQuoteDate: null });
  expect(bondFigures(bond)[3].notes).toEqual(["Dias úteis até esta data: sem dado."]);
  expect(defaultBond([bond])).toBe(bond);
  expect(missingValueReasons(bondChanges([bond], []))).toBe("Prefixado 2032: sem dado na comparação.");
  expect(historyStartNote(bond, "2026-01-01", "2021-09-13")).toBe("Taxas de venda dos títulos escolhidos, no mesmo período.");
});

test("the page opens with the bond nearest to five years, without coupons when there is one", () => {
  expect(defaultBond(fixedRate).key).toBe("LTN:2032-01-01");
  expect(defaultBond(fixedRate.filter((bond) => bond.hasCoupon)).key).toBe("NTN-F:2032-01-01");
  expect(defaultBond([unquotedBond(reserve)])).toBeNull();
});

test("two bonds that mature on the same day are never compared with each other", () => {
  const earlier = treasuryDay([quote("NTN-F", "2032-01-01", { yield: 12 })], []);
  const changes = bondChanges(fixedRate, earlier).map(({ key, change }) => [key, change]);
  expect(changes).toContainEqual(["NTN-F:2032-01-01", 150]);
  expect(changes).toContainEqual(["LTN:2032-01-01", null]);
});

test("the opening sentence says one basis point in the singular and admits when nothing can be compared", () => {
  const earlier = fixedRate.map((bond) => ({ ...bond, rate: bond.key === "LTN:2028-01-01" ? 13.49 : 13.5 }));
  expect(openingSentence("prefixado", bondChanges(fixedRate, earlier), "1")).toBe(
    "Em 1 dia, a taxa subiu em 1 dos 3 títulos prefixados. A maior alta foi no Prefixado 2028: de 13,49% para 13,50%, 1 ponto-base.",
  );
  expect(openingSentence("ipca", [], "30")).toBe("Sem dado para comparar os títulos IPCA+ neste intervalo.");
});

test("a missing buy rate is told in the table and in the figures", () => {
  const [bond] = treasuryDay([quote("LTN", "2032-01-01", { buy_rate: null })], bondDays);
  expect(missingValueReasons(bondChanges([bond], [bond]))).toBe("Taxa de compra sem dado: o arquivo do Tesouro veio sem ela.");
  const [buyRate, sellRate] = bondFigures(bond);
  expect(buyRate).toEqual({ name: "Taxa de compra", value: "sem dado", notes: ["O arquivo do Tesouro veio sem ela."] });
  expect(sellRate.notes).toEqual(["Diferença sem dado: falta a taxa de compra."]);
});

test("a bond without a quote keeps its full name and has a single figure", () => {
  const bond = unquotedBond(reserve);
  expect(bond).toMatchObject({ name: "Tesouro Reserva 2036", type: "selic", code: "", isQuoted: false });
  expect(bondFigures(bond).map(({ value }) => value)).toEqual(["sem cotação"]);
});

test("every bond of the day is listed once, by type, in two columns", () => {
  const columns = bondColumns([...day, unquotedBond(reserve)]);
  expect(columns.map((groups) => groups.map(({ name, bonds }) => [name, bonds.length]))).toEqual([[["Prefixado", 3]], [["Selic", 2]]]);
  expect(Object.keys(columns[0][0].bonds[0])).not.toContain("businessDays");
});

test("a product that no type covers is reported and not shown under another name", () => {
  const unknown = quote("LTN", "2032-01-01", { bond: "Tesouro Verde" });
  expect(bondType("Tesouro Verde")).toBeNull();
  expect(unknownProducts([...quotes, unknown])).toEqual(["Tesouro Verde"]);
  expect(treasuryDay([unknown], [])).toEqual([]);
});

test("unknown choices in the address fall back to the opening view", () => {
  expect(readBondsChoices({})).toEqual({ type: "prefixado", distance: "30", period: "1A" });
  expect(readBondsChoices({ type: "cdb", distance: "2", period: "9A" })).toEqual({ type: "prefixado", distance: "30", period: "1A" });
  expect(readBondsChoices({ type: "igpm", distance: "365", period: "5A" })).toEqual({ type: "igpm", distance: "365", period: "5A" });
});

test("a bond of another type in the address gives way to the default one", () => {
  expect(chosenBond({ bond: "NTN-F:2032-01-01" }, fixedRate).key).toBe("NTN-F:2032-01-01");
  expect(chosenBond({ bond: "LFT:2031-03-01" }, fixedRate).key).toBe("LTN:2032-01-01");
  expect(chosenBond({}, [])).toBeNull();
});

test("compared bonds are of the same type, quoted, different from the chosen one and at most three", () => {
  const chosen = fixedRate.find(({ key }) => key === "LTN:2032-01-01");
  const keys = (others) => comparedBonds({ others }, chosen, release).map(({ key }) => key);
  expect(keys("LTN:2032-01-01,LFT:2031-03-01,LTN:2040-01-01,LTN:1999-01-01,LTN:2028-01-01")).toEqual(["LTN:2028-01-01"]);
  expect(keys("LTN:2028-01-01,LTN:2027-01-01,LTN:2029-01-01,NTN-F:2032-01-01")).toEqual(["LTN:2028-01-01", "LTN:2027-01-01", "LTN:2029-01-01"]);
  expect(comparedBonds({ others: "LFT:2031-03-01" }, unquotedBond(reserve), release)).toEqual([]);
});

test("the bonds of the address stay for the next day when they are in the release and of the chosen type", () => {
  const keysOf = (query) => {
    const { chosen, others } = requestedBonds(query, "prefixado", release);
    return [chosen?.key, others.map(({ key }) => key)];
  };
  expect(keysOf({ bond: "NTN-F:2032-01-01", others: "NTN-F:2032-01-01,LTN:2028-01-01,LTN:1999-01-01" })).toEqual(["NTN-F:2032-01-01", ["LTN:2028-01-01"]]);
  expect(keysOf({ bond: "LFT:2031-03-01", others: "LTN:2028-01-01" })).toEqual([undefined, ["LTN:2028-01-01"]]);
  // A bond without quotes is not compared with others.
  expect(keysOf({ bond: "LTN:2040-01-01", others: "LTN:2028-01-01" })).toEqual(["LTN:2040-01-01", []]);
  expect(keysOf({})).toEqual([undefined, []]);
});

test("a chosen bond without quotes that could not be read stays until it matures, and no quoted bond is taken for one", () => {
  const dated = release.map((bond) => ({ ...bond, maturity: bond.key.slice(-10) }));
  const nameOn = (day, bond) => unreadChosenBond({ bond }, "prefixado", dated, day)?.name;
  expect(nameOn("2039-12-31", "LTN:2040-01-01")).toBe("Tesouro Prefixado 2040");
  expect(nameOn("2040-01-01", "LTN:2040-01-01")).toBeUndefined();
  expect(nameOn("2026-12-18", "LTN:2028-01-01")).toBeUndefined();
  expect(nameOn("2026-12-18", "")).toBeUndefined();
});

test("the canonical address holds every choice, and no bond before the first day", () => {
  const choices = readBondsChoices({});
  const chosen = fixedRate[0];
  const last = selectDay({}, ["2026-12-17", "2026-12-18"]);
  expect(bondsPageQuery(last, choices, chosen, [])).toEqual({ type: "prefixado", distance: "30", period: "1A", bond: chosen.key });
  expect(bondsPageQuery(last, choices, chosen, release.slice(1, 3)).others).toBe("LTN:2028-01-01,NTN-F:2032-01-01");
  const early = selectDay({ day: "2020-01-01" }, ["2026-12-17", "2026-12-18"]);
  expect(bondsPageQuery(early, choices, null, [])).toEqual({ type: "prefixado", distance: "30", period: "1A", day: "2020-01-01" });
});

const history = [
  { date: "2026-12-15", yield: 13.7, sell_price: 500 },
  { date: "2026-12-17", yield: null, sell_price: 510 },
  { date: "2026-12-18", yield: 13.5, sell_price: 520 },
];

test("a day without a quote is null on the chart, and no value is carried into it", () => {
  const days = ["2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18"];
  expect(historyWindow([history, []], days, "2026-12-15", "2026-12-18")).toEqual({
    days: days.slice(1),
    rates: [
      [13.7, null, null, 13.5],
      [null, null, null, null],
    ],
    prices: [500, null, 510, 520],
  });
});

test("the summary of a young bond says since when it moved, and an empty one has nothing", () => {
  expect(historySummary(history, "rate", "2026-12-01").at(-1)).toEqual({ label: "Variação desde 15/12/2026", value: "−20 pontos-base" });
  expect(historySummary(history, "price", "2026-12-15").at(-1)).toEqual({ label: "Variação", value: "R$\u00a020,00" });
  expect(historySummary(history.slice(1), "rate", "2026-12-17").at(-1).label).toBe("Variação desde 18/12/2026");
  expect(historySummary(history.slice(1), "price", "2026-12-17").at(-1).label).toBe("Variação");
  expect(historySummary([], "rate", "2026-12-01")).toEqual([]);
  expect(comparedBondSummary(history)).toEqual({ rate: "13,50%", note: "−20 pontos-base desde 15/12/2026" });
  expect(comparedBondSummary(history.slice(1)).note).toBe("0 pontos-base desde 18/12/2026");
  expect(comparedBondSummary([])).toEqual({ rate: "sem dado", note: "sem cotação no período" });
});

test("the start of the data is the first quote in the whole source", () => {
  const [bond] = treasuryDay([quote("LTN", "2032-01-01")], [bondDay("LTN:2032-01-01", 1261, "2026-02-03")]);
  expect(historyStartNote(bond, "2025-12-18", "2021-09-13")).toBe("Este título tem dados desde 03/02/2026; a linha começa nesse dia.");
  expect(historyStartNote(bond, "2026-02-03", "2021-09-13")).toBe("Taxas de venda dos títulos escolhidos, no mesmo período.");
});

test("a period that starts before the page counts only the days drawn, and says where they start", () => {
  const quotes = [
    { date: "2021-06-01", yield: 8, sell_price: 990 },
    { date: "2021-09-13", yield: 11, sell_price: 700 },
    { date: "2022-06-01", yield: 12.5, sell_price: 650 },
  ];
  const firstDay = periodFirstDay("2022-06-01", "1A");
  expect(firstDay).toBe("2021-06-01");
  const { days, rates } = historyWindow([quotes], ["2021-09-13", "2022-06-01"], firstDay, "2022-06-01");
  expect(rates).toEqual([[11, 12.5]]);
  const drawn = quotesBetween(quotes, days[0], "2022-06-01");
  expect(historySummary(drawn, "rate", firstDay)).toEqual([
    { label: "Última", value: "12,50%" },
    { label: "Menor", value: "11,00%" },
    { label: "Maior", value: "12,50%" },
    { label: "Variação desde 13/09/2021", value: "+150 pontos-base" },
  ]);
  expect(comparedBondSummary(drawn).note).toBe("+150 pontos-base desde 13/09/2021");
  const old = { firstQuoteDate: "2015-01-02" };
  expect(historyStartNote(old, firstDay, days[0])).toBe("Os dados desta página começam em 13/09/2021; a linha começa nesse dia.");
  expect(historyStartNote({ firstQuoteDate: "2022-02-01" }, firstDay, days[0])).toBe("Este título tem dados desde 01/02/2022; a linha começa nesse dia.");
});

test("a period that starts on a weekend is not missing data, and one with more than seven days without data is", () => {
  const samePeriod = "Taxas de venda dos títulos escolhidos, no mesmo período.";
  const pageStart = "Os dados desta página começam em 20/12/2021; a linha começa nesse dia.";
  const sunday = periodFirstDay("2026-12-18", "5A");
  expect(sunday).toBe("2021-12-19");
  for (const firstQuoteDate of ["2015-01-02", "2021-12-20", null]) {
    expect(historyStartNote({ firstQuoteDate }, sunday, "2021-12-20")).toBe(samePeriod);
    expect(historyStartNote({ firstQuoteDate }, "2021-12-13", "2021-12-20")).toBe(samePeriod);
    expect(historyStartNote({ firstQuoteDate }, "2021-12-12", "2021-12-20")).toBe(pageStart);
  }
});

test("the price note follows the type and the coupons", () => {
  const [bond] = fixedRate;
  expect(priceNote({ ...bond, hasCoupon: false })).toBe("Quando a taxa sobe, o preço cai. O gráfico acompanha apenas o preço cotado.");
  expect(priceNote({ ...bond, hasCoupon: true })).toContain("O preço cai no dia em que os juros são pagos");
  expect(priceNote({ ...bond, type: "selic", hasCoupon: false })).toContain("O preço sobe a cada dia útil");
});

test("the longest period fits in the point cap of a history chart, so no quote is left out", () => {
  const weekdays = (BOND_PERIODS["5A"] / 7) * 5 + 5;
  expect(weekdays).toBeLessThan(HISTORY_POINT_CAP);
  expect(periodFirstDay("2026-12-18", "1A")).toBe("2025-12-18");
  expect(periodFirstDay("2026-12-18", "2A")).toBe("2024-12-18");
  expect(periodFirstDay("2026-12-18", "5A")).toBe("2021-12-19");
});

test("the published days are those with a Tesouro quote, once each and in order", () => {
  const columns = {
    date: [new Date("2026-12-18"), new Date("2026-12-17"), new Date("2026-12-18"), new Date("2026-12-16")],
    source: ["tesouro_direto", "tesouro_direto", "tesouro_direto", "excluded_source"],
  };
  expect(treasuryQuoteDays(columns)).toEqual(["2026-12-17", "2026-12-18"]);
  expect(treasuryQuoteDays(columns, "2026-12-18")).toEqual(["2026-12-18"]);
});

test("the bond mart is read only as the open table of Tesouro Direto", () => {
  const mart = { name: "mart_treasury_bond_daily", redistribution: "open", download: true, inputs: ["tesouro_direto"] };
  expect(isTreasuryBondDayMart(mart)).toBe(true);
  expect(isTreasuryBondDayMart({ ...mart, inputs: ["tesouro_direto", "anbima"] })).toBe(false);
  expect(isTreasuryBondDayMart({ ...mart, redistribution: "private" })).toBe(false);
});

test("the quotes by day and by bond are two files that are never taken for each other", () => {
  const slice = { redistribution: "derived", download: false, inputs: ["tesouro_direto"] };
  const byBond = { ...slice, name: "mart_yield_curve" };
  const byDay = { ...slice, name: "mart_yield_curve_by_day" };
  expect([isTreasuryQuoteSlice(byBond), isTreasuryQuoteSlice(byDay)]).toEqual([true, false]);
  expect([isTreasuryDaySlice(byBond), isTreasuryDaySlice(byDay)]).toEqual([false, true]);
  expect(isTreasuryDaySlice({ ...byDay, inputs: ["anbima"] })).toBe(false);
});
