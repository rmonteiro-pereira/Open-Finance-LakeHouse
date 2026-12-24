import { expect, mock } from "bun:test";
import { readFileSync } from "node:fs";
import { createElement } from "react";
import { withoutDigits } from "../components/rate-text";
import { expectLoadingHeights } from "./loading-heights.mjs";
import { htmlWithWholeTexts } from "./whole-texts.mjs";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/navigation", () => ({ usePathname: () => "/renda-fixa/titulos", useRouter: () => ({ push() {} }) }));
const charts = [];
mock.module("../components/chart", () => ({
  Chart(props) {
    charts.push(props);
    // The names under the plot and the marks of the Copom stay free while a value is read.
    expect(props.measures.tooltipAtTop).toBe(true);
    // The curves and the dots lie over the line under the pointer.
    expect(props.measures.pointerLineUnder).toBe(true);
    // A plot whose width is not a whole number of pixels does not shrink the drawing.
    expect(props.measures.keepsScale).toBe(true);
    return createElement("div", { className: "plot" });
  },
  DecisionKey: () => createElement("p", { className: "decision-key" }),
}));
const { treasuryDay, unquotedBond } = await import("../domain/treasury-day");

const DAYS = ["2026-11-18", "2026-12-17", "2026-12-18"];
const products = { LTN: "Tesouro Prefixado", LFT: "Tesouro Selic", "NTN-C": "Tesouro IGPM+ com Juros Semestrais" };
const keys = ["LTN:2028-01-01", "LTN:2029-01-01", "LTN:2031-01-01", "LTN:2032-01-01", "LTN:2033-01-01", "LFT:2031-03-01", "NTN-C:2031-01-01"];
const nameOf = (key) => products[key.split(":")[0]];
const bonds = keys.map((key) => ({ key, name: nameOf(key), maturity: key.slice(-10), quoteDate: "2026-12-18" }));
const reserve = { key: "Tesouro Reserva:2036-01-01", name: "Tesouro Reserva", maturity: "2036-01-01", quoteDate: null };
let hasNewMarts = true;

/** The newest bond has no quote on the first day. */
function dayBonds(day) {
  const quoted = keys.filter((key) => day !== DAYS[0] || key !== "LTN:2033-01-01");
  const quotes = quoted.map((key) => ({ bond: nameOf(key), bond_key: key, maturity: key.slice(-10), years_to_maturity: 5, yield: day === DAYS[0] ? 14.5 : 13.5, buy_rate: 13.4, sell_price: 800 }));
  const bondDays = keys.map((key) => ({ trade_date: day, bond_key: key, business_days: 1261, first_quote_date: key === "LTN:2033-01-01" ? "2026-12-17" : "2020-01-02" }));
  return treasuryDay(quotes, hasNewMarts ? bondDays : []);
}
/** Which reads fail, as the readers say it: with null. */
const nothingLost = { days: [], histories: [], unquoted: false };
let lost = nothingLost;
mock.module("../../server/treasury-prices", () => ({
  getTreasuryReleasePath: async () => "manifest.json",
  getTreasuryReleaseAt: async () => ({ bonds: [...bonds, reserve], quoteDays: DAYS }),
  getTreasuryDayAt: async (_path, day) => (lost.days.includes(day) ? null : dayBonds(day)),
  getUnquotedBondsAt: async () => (lost.unquoted ? null : [unquotedBond(reserve)]),
  // The oldest quote is from before the first day of the page, so no number of the page may count it.
  getBondHistoryOrNull: async (_path, key) =>
    lost.histories.includes(key)
      ? null
      : { quotes: ["2026-10-01", ...DAYS].map((date) => ({ date, yield: date < DAYS[0] ? 20 : 13.5, buy_rate: 13.4, sell_price: date < DAYS[0] ? 999 : 800 })), flows: [] },
}));
const decision = { meeting_date: "2026-12-16", effective_date: "2026-12-17", selic_target: 13.75, previous_target: 14, in_force_since: "2026-12-17" };
let copom = { decisions: [decision], meetingDates: ["2026-12-16", "2027-01-27"] };
mock.module("../../server/copom-decisions", () => ({ getCopomDecisionsAt: async () => copom }));
const route = (await import("../app/renda-fixa/titulos/page")).default;
const { BondsPage } = await import("../components/bonds-page");
const { BondHistory } = await import("../components/bond-history");
const { DayControl, DayState } = await import("../components/day-control");
const { RateOptions } = await import("../components/rate-options");
const { addressesAfterClicks } = await import("./browser-address.mjs");

/** Run the asynchronous components inside a tree, which the static renderer cannot wait for. */
async function resolved(node) {
  if (Array.isArray(node)) return Promise.all(node.map(resolved));
  if (!node?.props) return node;
  if (node.type === BondsPage || node.type === BondHistory) return resolved(await node.type(node.props));
  const props = node.key === null ? {} : { key: node.key };
  for (const [name, value] of Object.entries(node.props)) props[name] = value?.props || Array.isArray(value) ? await resolved(value) : value;
  // Children written one by one need no key, so they are passed one by one again.
  return Array.isArray(props.children) ? createElement(node.type, props, ...props.children) : createElement(node.type, props);
}
async function open(query = {}, wholeWords = "withPunctuation") {
  charts.length = 0;
  const page = await resolved(await route({ searchParams: Promise.resolve(query) }));
  const html = htmlWithWholeTexts(page, wholeWords);
  return { page, html, text: html.replace(/<[^>]+>/g, "") };
}

const opening = await open();
expect(opening.text).toContain("Tesouro Direto: taxas e preços dos títulos públicos em 18/12/2026.");
expect(opening.text).toContain("Em 1 mês, a taxa caiu em todos os 4 títulos prefixados.");
expect(opening.text).toContain("Prefixado 2033: sem dado na comparação; primeiro registro em 17/12/2026.");
expect(opening.text).toContain("Todos os títulos do dia · 8");
expect(opening.text).toContain("Tesouro Reserva 2036: o Tesouro publica as vendas, mas não a taxa nem o preço.");
expect(opening.html).toContain('href="/renda-fixa/LTN%3A2028-01-01"');
expect(opening.html).not.toContain('id="bond-cards"');
expect(opening.text).not.toMatch(/20,00%|999,00/);
expect(opening.text).toContain("Variação desde 18/11/2026");
expect(opening.text).toContain("Os dados desta página começam em 18/11/2026; a linha começa nesse dia.");
expect(charts).toHaveLength(3);
expect(charts[1].annotations.decisions.marks).toHaveLength(1);
expect(charts[2].annotations.toldDecisions).toEqual(charts[1].annotations.decisions.marks);
expect(opening.text).toContain("Decisões do Copom: sem dado antes de 17/12/2026.");
expect(charts[1].annotations.tooltipLines).toEqual(charts[2].annotations.tooltipLines);
expect(opening.html).not.toMatch(/anbima|snapshot|parquet/i);

const selic = await open({ type: "selic" });
expect(selic.text).toContain("Selic meta: 13,75% desde 17/12/2026, objetivo do Copom");

// The meeting of 16 December was held and its rate is not published yet, so the old one is in force only until that day.
copom = { decisions: [{ ...decision, meeting_date: "2026-11-04", effective_date: "2026-11-05" }], meetingDates: ["2026-12-16"] };
expect((await open({ type: "selic" })).text).toContain("Selic meta: sem dado. A Selic meta em vigor neste dia ainda não estava publicada.");
expect((await open({ type: "selic", day: "2026-11-18" })).text).toContain("Selic meta: 13,75%");
// Decisions that could not be read leave the bonds, and the page does not say that the source had nothing.
copom = { decisions: null, meetingDates: [] };
const unreadable = await open({ type: "selic" });
expect(unreadable.text).toContain("Selic meta: sem dado. As decisões do Copom não estão disponíveis agora.");
expect(unreadable.text).toContain("Todos os títulos do dia · 8");
expect((await open()).text).toContain("As decisões do Copom não estão disponíveis agora.");
expect(charts[1].annotations.decisions.marks).toEqual([]);
expect((await open({ type: "selic", day: "2020-01-04" }, "none")).text).toContain("As decisões do Copom não estão disponíveis agora.");
// The note of the type keeps no words whole on that day either, even with a rate to date.
copom = { decisions: [{ ...decision, meeting_date: "2019-12-11", effective_date: "2019-12-12", in_force_since: "2019-12-12" }], meetingDates: [] };
expect((await open({ type: "selic", day: "2020-01-04" }, "none")).text).toContain("13,75% desde 12/12/2019");
// Without the meeting dates the known rate stays, with a warning that it may be outdated.
copom = { decisions: [decision], meetingDates: null };
expect((await open({ type: "selic" })).text).toContain("Selic meta: 13,75% desde 17/12/2026, objetivo do Copom para a taxa básica. Não foi possível verificar agora se há uma decisão mais recente.");
copom = { decisions: [decision], meetingDates: [] };

const four = await open({ bond: "LTN:2032-01-01", others: "LTN:2028-01-01,LTN:2029-01-01,LTN:2031-01-01" });
expect(four.text).toContain("Máximo de quatro títulos. Tire um para acrescentar outro.");
expect(four.html.match(/Tirar Prefixado/g)).toHaveLength(3);
expect(four.text).toContain("0 pontos-base desde 18/11/2026");
expect(four.text).not.toContain("01/10/2026");
expect(charts[1].lines.map(({ name }) => name)).toEqual(["Prefixado 2032", "Prefixado 2028", "Prefixado 2029", "Prefixado 2031"]);
expect(charts[1].legend).toBe(false);
// Where the lines of compared bonds cross, the last bond added lies over the others.
expect(charts[1].measures.lastLineOnTop).toBe(true);
expect(four.html).toMatch(/<button type="button" id="add" aria-disabled="true" data-unavailable="true" aria-describedby="limit">/);
expect(four.html).not.toMatch(/<table(?![^>]*aria-labelledby)/);

const single = await open({ type: "igpm" });
expect(single.html).toContain('class="title-market single"');
expect(single.html).not.toContain('id="maturity-card"');
expect(single.html).not.toContain('id="history-comparison"');
expect(single.text).toContain("Há um título IGP-M+ no dia.");

const unquoted = await open({ type: "selic", bond: reserve.key });
expect(unquoted.text).toContain("Fonte: Tesouro Transparente, vendas");
expect(unquoted.html).not.toContain('class="title-histories"');

const missingType = await open({ type: "educa" });
expect(missingType.text).toContain("Sem dado para comparar os títulos Educa+ neste intervalo.");
expect(missingType.html).not.toContain('id="bond-sheet"');

const closed = await open({ day: "2026-12-20" });
expect(closed.text).toContain("Sem cotação em 20/12/2026. Mostramos o dia anterior com dado: 18/12/2026.");
const early = await open({ day: "2020-01-04" }, "none");
expect(early.text).toContain("Sem dado em 04/01/2020. Os dados começam em 18/11/2026.");
expect(early.text).toContain("Ir para o primeiro dia");
expect(early.html).not.toContain('id="title-results"');

/** The address asked for by one click on a control. The page holds its canonical address and the state of its day, inside a component of its own when it has no results. */
function addressAfter(page, buttonName, Control = DayControl, props = { fieldName: "Dia dos títulos" }) {
  const outermost = page.props.query ? page : page.type(page.props);
  const { selection } = outermost.props.children.props;
  const wrap = (control) => createElement(DayState, { selection, notice: "" }, control);
  const [address] = addressesAfterClicks(Control, props, [buttonName], { query: outermost.props.query, wrap });
  return Object.fromEntries(new URLSearchParams(address.split("?")[1]));
}

// A day that cannot be read keeps the controls, so that the reader can choose another one. So does the day that it is compared with.
for (const day of ["2026-12-18", "2026-11-18"]) {
  lost = { ...nothingLost, days: [day] };
  const broken = await open({ type: "selic", distance: "30" });
  expect(broken.text).toContain("Tesouro Direto: não foi possível ler as taxas agora.");
  expect(broken.text).toContain("Tente de novo em alguns minutos, ou escolha outro dia ou outra comparação.");
  expect(broken.html).toContain('id="day"');
  expect(broken.html).toContain('value="18/12/2026"');
  expect(broken.html).toMatch(/aria-pressed="true"[^>]*>Selic</);
  expect(broken.text).toContain("Selic meta: 13,75% desde 17/12/2026");
  expect(broken.html).not.toContain('id="title-results"');
  expect(charts).toHaveLength(0);
}
// The next day still has the bonds of the address, without those that the release does not carry.
lost = { ...nothingLost, days: ["2026-12-17"] };
const badDay = await open({ day: "2026-12-17", bond: "LTN:2032-01-01", others: "LTN:2028-01-01,LTN:1999-01-01" });
expect(addressAfter(badDay.page, "Dia seguinte")).toMatchObject({ bond: "LTN:2032-01-01", others: "LTN:2028-01-01" });
expect(addressAfter(badDay.page, "Dia seguinte")).not.toHaveProperty("day");

// The bonds without quotes can be missing alone, on every type. The page says that they may be, and does not count what it cannot know.
lost = { ...nothingLost, unquoted: true };
for (const type of ["prefixado", "selic"]) {
  const withoutUnquoted = await open({ type });
  expect(withoutUnquoted.text).toContain("Podem faltar nesta página títulos que o Tesouro vende sem publicar taxa nem preço: não foi possível ler agora as vendas deles.");
  expect(withoutUnquoted.html).toContain('<h2 id="all-bonds-heading">Todos os títulos do dia</h2>');
  expect(withoutUnquoted.text).toMatch(/títulos? (prefixados|Selic) com cotação/);
}
// One of them that the reader had chosen stays chosen. No other bond takes its place on the page or in the address.
const unreadChoice = await open({ type: "selic", bond: reserve.key, day: "2026-12-17" });
expect(unreadChoice.html).toContain('<h2 id="bond-name">Tesouro Reserva 2036</h2><p class="meta">Não foi possível ler agora as vendas deste título. Tente de novo em alguns minutos.</p></section>');
expect(unreadChoice.html).not.toContain('data-selected="true"');
expect(unreadChoice.html).not.toContain('class="title-histories"');
expect(addressAfter(unreadChoice.page, "Dia seguinte").bond).toBe(reserve.key);
const periods = { field: "period", label: "Período", value: "1A", options: [["5A", "5A"]] };
expect(addressAfter(unreadChoice.page, "5A", RateOptions, periods)).toMatchObject({ bond: reserve.key, period: "5A" });

/** The controls of the histories and the buttons that take a compared bond out. */
function expectHistoryControls({ html }, comparedNames) {
  expect(html).toContain('id="periods"');
  // Before the cards and outside them in every state, so that a period button in use is not made again.
  expect(html).toMatch(/<div class="controls" id="history-controls">.*<\/div><div class="title-histories">/);
  expect(html).toContain('id="add"');
  expect([...html.matchAll(/aria-label="Tirar ([^"]+)"/g)].map(([, name]) => name)).toEqual(comparedNames);
}
const unreadableNote = "não foi possível ler agora a história deste título";
// A compared bond that cannot be read keeps its card and its button, and the others keep their lines and colours.
const threeBonds = { bond: "LTN:2032-01-01", others: "LTN:2028-01-01,LTN:2029-01-01" };
lost = nothingLost;
await open(threeBonds);
const [, usualRates] = charts;
lost = { ...nothingLost, histories: ["LTN:2028-01-01"] };
const withoutCompared = await open(threeBonds);
expectHistoryControls(withoutCompared, ["Prefixado 2028", "Prefixado 2029"]);
expect(withoutCompared.text).toContain(`Prefixado 2028indisponível${unreadableNote}`);
expect(withoutCompared.text.split(unreadableNote)).toHaveLength(2);
expect(charts).toHaveLength(3);
expect(charts[1].lines).toEqual([usualRates.lines[0], usualRates.lines[2]]);
expect(charts[1].annotations.tooltipLines.map(({ name }) => name)).toEqual(["Prefixado 2032", "Preço de venda", "Prefixado 2029"]);

// Without the history of the chosen bond, the message takes the place of the charts and everything else stays.
lost = { ...nothingLost, histories: ["LTN:2032-01-01"] };
const withoutChosen = await open(threeBonds);
expectHistoryControls(withoutChosen, ["Prefixado 2028", "Prefixado 2029"]);
expect(withoutChosen.text).toContain("Não foi possível ler agora a história da taxa deste título. Tente de novo em alguns minutos.");
expect(withoutChosen.text).toContain("Não foi possível ler agora a história do preço deste título. Tente de novo em alguns minutos.");
expect(withoutChosen.text).not.toContain("sem cotação no período");
expect(withoutChosen.text).toContain("Todos os títulos do dia · 8");
expect(charts).toHaveLength(1);
lost = nothingLost;

const loading = await open({ state: "loading" });
expect(loading.text).toContain("Carregando os títulos");
expect(loading.text).not.toMatch(/\d/);

/** The blocks of the page and of its cards in their order, by tag and class. The chart, or the bar in its place, is a plot. What takes no space is left out. */
function blocksOf(html) {
  const blocks = [];
  function list(block) {
    const id = block.getAttribute("id");
    if (["notice", "missing-reasons"].includes(id)) return;
    const classes = (block.getAttribute("class") ?? "").split(" ").filter((name) => name && name !== "loading-content");
    blocks.push(id === "maturity-plot" || classes.some((name) => name.endsWith("plot")) ? "plot" : [block.tagName, ...classes].join("."));
  }
  new HTMLRewriter().on(".curve-screen > :not(.loading-status), #title-results > *, .control > *, .card > *, #bond-sheet > *", { element: list }).transform(html);
  return blocks;
}
const idsOf = (html) => [...html.matchAll(/ id="([^"]+)"/g)].map(([, id]) => id);
const notesOf = ({ html }) => [...html.slice(html.indexOf("calculation-columns")).matchAll(/<p>(.*?)<\/p>/g)].map(([, note]) => withoutDigits(note.replace(/<[^>]+>/g, "")));

// A usual day: no bond without a comparison, and the decision in force on the first day drawn is known.
const usualCopom = copom;
copom = { ...copom, decisions: [{ ...decision, effective_date: DAYS[0], in_force_since: DAYS[0] }] };
const usual = await open({ distance: "1" });
copom = usualCopom;
expect(blocksOf(usual.html).length).toBeGreaterThan(40);
expectLoadingHeights(loading.html, charts);
expect(blocksOf(loading.html)).toEqual(blocksOf(usual.html));
expect(notesOf(loading)).toHaveLength(5);
expect(notesOf(loading)).toEqual(notesOf(usual));

// A style that finds a part of the loaded page by its id has to find the same part here.
const styles = ["reference-rate-pages.css", "reference-bonds-page.css"].map((name) => readFileSync(new URL(`../app/${name}`, import.meta.url), "utf8")).join("");
const styledIds = idsOf(usual.html).filter((id) => !["notice", "missing-reasons"].includes(id) && new RegExp(`#${id}\\b(?!-)`).test(styles));
expect(styledIds.length).toBeGreaterThan(10);
expect(styledIds.filter((id) => !idsOf(loading.html).includes(id))).toEqual([]);

hasNewMarts = false;
copom = { decisions: [], meetingDates: [] };
const older = await open();
expect(older.text).toContain("Dias úteis até esta data: sem dado.");
expect(charts[1].annotations.decisions.marks).toEqual([]);
expect(older.text).toContain("Decisões do Copom: sem dado.");
expect(older.html).not.toContain('class="decision-key"');
expect((await open({ type: "selic" })).text).toContain("Selic meta: sem dado de decisão anterior neste arquivo.");
