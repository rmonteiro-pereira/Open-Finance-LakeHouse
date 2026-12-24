// Every state of the Copom page, on made-up expectations.
import { expect, mock } from "bun:test";
import { createElement } from "react";
import { copomDay, decision, forecast, outlook, price, pricedOutlook, UNPUBLISHED } from "./copom-days.mjs";
import { expectLoadingHeights } from "./loading-heights.mjs";
import { htmlWithWholeTexts } from "./whole-texts.mjs";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/navigation", () => ({ usePathname: () => "/renda-fixa/copom", useRouter: () => ({ push() {} }) }));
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
  ChanceBar: ({ chance, earlier }) => createElement("svg", { "data-chance": chance, "data-earlier": earlier }),
  DecisionKey: () => createElement("p", { className: "decision-key" }),
}));

const NEXT = ["R1/2031", "2031-01-29"];
const LAST = ["R8/2031", "2031-12-10"];
const TRADE_DAYS = ["2030-05-02", "2030-11-22", "2030-12-13", "2030-12-16", "2030-12-20"];
const NO_OPTIONS_DAY = "2030-12-16";
const NO_DI_DAY = "2030-12-13";
const SURVEYS = [
  { day: "2030-04-25", publishedDay: "2030-04-29" },
  { day: "2030-12-06", publishedDay: "2030-12-09" },
  { day: "2030-12-18", publishedDay: "2030-12-23" },
];

/** What each day of the made-up release says. Before the calendar of 2031 was announced, its meetings had no date. */
function tradeDay(day, surveyDay) {
  const survey = { surveyDay, forecasts: surveyDay ? [forecast(...NEXT, 10), forecast(...LAST, 9.625), forecast("R1/2032", null, 9.25)] : [] };
  if (day === TRADE_DAYS[0]) {
    const undated = [forecast("R4/2030", "2030-06-19", 10.5), forecast(NEXT[0], null, 10), forecast(LAST[0], null, 9.5)];
    const outlooks = [pricedOutlook("R4/2030", "2030-06-19", 10.4), outlook(NEXT[0], null, UNPUBLISHED), outlook(LAST[0], null, UNPUBLISHED)];
    return copomDay(day, { surveyDay, forecasts: undated, outlooks, prices: [price("R4/2030", 0, 70)] });
  }
  if (day === NO_OPTIONS_DAY) return copomDay(day, { ...survey, outlooks: [NEXT, LAST].map((meeting) => outlook(...meeting, { di: 10, chanceMissing: "no_options" })) });
  const outlooks = [NEXT, LAST].map((meeting) => pricedOutlook(...meeting, day === NO_DI_DAY ? null : 9.8, day === NO_DI_DAY ? { diMissing: "no_usable_contract" } : {}));
  const prices = [price(NEXT[0], -25, 20), price(NEXT[0], 0, 70), price(NEXT[0], 100, 9), price(LAST[0], 0, 99)];
  return copomDay(day, { ...survey, outlooks, prices, largestFitError: day === NO_DI_DAY ? null : 0.5 });
}

const EVES = [
  { meeting: "R7/2030", date: "2030-10-30", target: 10.25, change: -25, median: 10.25, chance: 61.5, chanceMissing: null },
  { meeting: "R8/2030", date: "2030-12-11", target: 10, change: -25, median: 10.25, chance: null, chanceMissing: "no_price_for_decision" },
];
const DECISIONS = [decision("R7/2030", "2030-10-30", "2030-10-31", 10.25, 10.5), decision("R8/2030", "2030-12-11", "2030-12-12", 10, 10.25)];
const release = { days: TRADE_DAYS, tradeDays: TRADE_DAYS, surveys: SURVEYS, decisions: DECISIONS, undecidedMeeting: null, eves: EVES, hasFailed: false };
const openRelease = { ...release, days: SURVEYS.map(({ publishedDay }) => publishedDay), tradeDays: [], eves: EVES.map((eve) => ({ ...eve, chance: null, chanceMissing: null })) };
let currentRelease = release;
/** What the store fails to give. */
const nothingLost = { focus: [], b3: [], prices: [], meetings: [], target: [] };
let lost = nothingLost;
let effectiveReads = 0;
const daysAsked = [];
const meetingsAsked = [];
mock.module("../../server/copom-release", () => ({ getCopomReleasePath: async () => "manifest.json" }));
mock.module("../../server/copom-expectations", () => ({
  getCopomReleaseAt: async () => currentRelease,
  getCopomDayAt: async (_path, day, surveyDay, sources) => {
    daysAsked.push([day, surveyDay]);
    const known = tradeDay(day, surveyDay);
    if (lost.target.includes(day)) return { ...known, outlooks: known.outlooks.map((row) => ({ ...row, di: null, diMissing: "target_not_published" })) };
    const isFocusLost = lost.focus.includes(day);
    const isB3Lost = !sources.b3 || lost.b3.includes(day);
    return {
      ...known,
      focusUnavailable: !sources.focus || isFocusLost,
      forecasts: isFocusLost ? [] : known.forecasts,
      outlooks: isB3Lost ? [] : known.outlooks,
      prices: isB3Lost || lost.prices.includes(day) ? [] : known.prices,
      largestFitError: isB3Lost ? null : known.largestFitError,
    };
  },
  getMeetingRecordAt: async (_path, meeting, sources) => {
    meetingsAsked.push(meeting);
    const isLost = lost.meetings.includes(meeting);
    const chancesOn = (day) => (day === NO_OPTIONS_DAY ? { cut: null, keep: null, hike: null, total: null } : { cut: 20, keep: 70, hike: 9, total: 99 });
    return {
      unavailable: { focus: !sources.focus || isLost, b3: !sources.b3 || isLost },
      forecasts: (isLost ? [] : SURVEYS).map(({ day, publishedDay }) => ({ surveyDay: day, publishedDay, median: 10, lowest: 9, highest: 11 })),
      outlooks: (isLost ? [] : currentRelease.tradeDays).map((day) => ({ day, di: day === NO_DI_DAY ? null : 9.8, ...chancesOn(day) })),
    };
  },
  getEffectiveSelicAt: async () => {
    effectiveReads++;
    return [["2030-12-19", 9.9]];
  },
}));
const route = (await import("../app/renda-fixa/copom/page")).default;

/** Run the asynchronous components inside a tree, which the static renderer cannot wait for. */
async function resolved(node) {
  if (Array.isArray(node)) return Promise.all(node.map(resolved));
  if (!node?.props) return node;
  if (typeof node.type === "function" && node.type.constructor.name === "AsyncFunction") return resolved(await node.type(node.props));
  const props = node.key === null ? {} : { key: node.key };
  for (const [name, value] of Object.entries(node.props)) props[name] = value?.props || Array.isArray(value) ? await resolved(value) : value;
  // Children written one by one need no key, so they are passed one by one again.
  return Array.isArray(props.children) ? createElement(node.type, props, ...props.children) : createElement(node.type, props);
}
async function open(query = {}, wholeWords = "withPunctuation") {
  for (const list of [charts, daysAsked, meetingsAsked]) list.length = 0;
  const page = await resolved(await route({ searchParams: Promise.resolve(query) }));
  const html = htmlWithWholeTexts(page, wholeWords);
  // The outermost part of a page with a day holds its canonical address. A state without results wraps it in a component of its own.
  const outermost = page.props.query ? page : page.type(page.props);
  return { html, text: html.replace(/<[^>]+>/g, ""), address: outermost.props.query };
}
const chartNamed = (start) => charts.find((chart) => chart.title.startsWith(start));
const lineNames = (chart) => chart.lines.map(({ name }) => name);
/** The controls are written once in every state, before the results, so that a new state never makes them again. */
function expectOneSetOfControls(html) {
  const ids = [...html.matchAll(/ id="([^"]+)"/g)].map((match) => match[1]);
  expect(new Set(ids).size).toBe(ids.length);
  expect(html).toMatch(/<div(?: id="copom-results")?><div class="copom-main[^"]*"[^>]*><div class="path-area[^"]*"><div class="controls" id="copom-controls">/);
}

const opening = await open();
expectOneSetOfControls(opening.html);
expect(opening.html).toContain('class="curve-screen copom-screen"');
// The row of the compared days keeps its space over the chart when one day has nothing to write in it.
const EMPTY_DAYS_ROW = /<p id="path-reason"[^>]*><\/p><div id="copom-date-controls" class="curve-tags"><\/div><div id="path-plot">/;
expect(opening.html).toMatch(EMPTY_DAYS_ROW);
/** What the page tells the footer about its data. */
const creditedSource = (html) => /<div class="curve-screen copom-screen"(?: data-source="([^"]*)")?/.exec(html)[1];
expect(creditedSource(opening.html)).toBe("b3");
expect(opening.text).toContain("Focus de 06/12/2030: pesquisa do Banco Central com o mercado. DI futuro e opções da B3 de 20/12/2030.");
expect(opening.text).toContain("as opções dão 70,0% de chance de manter a Selic em 10,00%.");
// The survey of 18 December came out later, so the day still has the one of the 6th.
expect(daysAsked).toContainEqual(["2030-12-20", "2030-12-06"]);
expect(new Set(daysAsked.map(([day]) => day)).size).toBe(daysAsked.length);
expect(opening.text).toContain("Em 40 dias.");
expect(opening.text).toContain("Decidida em 11/12/2030.");
const path = chartNamed("Selic em degraus");
expect(lineNames(path)).toEqual(["Focus", "DI (estimativa)", "Selic decidida"]);
expect(path.dateAxis.positions.map(({ key }) => key).slice(0, 4)).toEqual(["2030-10-31", "2030-12-12", "today", "R1/2031"]);
expect(path.annotations).toMatchObject({ chosenPosition: "R8/2031", dayMark: { date: "today", text: "20/12/2030" }, valueRange: { stepped: true } });
expect(opening.text).toContain("a estimativa por reunião inclui prêmio de risco");
expect(opening.text).toContain("Entre duas decisões: a mediana do Focus caiu no meio");
expect(opening.text).toContain("Em 2032, sem data de reunião divulgada: o DI fica sem dado.");
expect(opening.html).toContain('aria-pressed="true"><span class="atomic">10/12/2031</span>');
expect(opening.text).toContain("12 contratos em 20/12/30. Soma 99,0%.");
expect(opening.html).toContain('data-chance="9"');
expect(opening.text).toContain("Outras decisões");
expect(opening.text).toContain("Como a chance mudou · 29/01/2031");
expect(meetingsAsked).toEqual(["R1/2031", "R8/2031"]);
const chances = chartNamed("Chance por dia");
expect(lineNames(chances)).toEqual(["Cortar", "Manter", "Subir"]);
expect(chances.lines[0].points[3][1]).toBeNaN();
const history = chartNamed("Previsão por dia");
expect(history.lines[0].points.at(-1)[1]).toBeNaN();
expect(history.annotations.endLabels.placement).toBe("atEnds");
// Every rate per meeting that comes from the DI futures is named as an estimate, on a phone too, where some columns are hidden.
expect(lineNames(history)).toEqual(["Focus", "DI (estimativa)"]);
expect(opening.html).toMatch(/<th scope="col" role="columnheader">DI \(estimativa\)<small class="mobile-cell">diferença<\/small><\/th>/);
expect(opening.text).toContain("DI (estimativa) · fim de 2031");
expect(opening.text).toContain("(estimativa) para a mesma reunião de dezembro");
expect(opening.html).not.toMatch(/>\s*DI\s*</);
// A decision is marked on its first day in force, and not on the day of the meeting.
expect(history.annotations.decisions.marks.map(({ date }) => date)).toEqual(["2030-10-31", "2030-12-12"]);
expect(opening.text).toContain("Focus: Última 10,00% · 06/12/2030");
expect(opening.text).toContain("Variação 0 pontos-base");
expect(opening.text).toContain("coincidiu com a Selic decidida em 1 das 2 reuniões");
expect(opening.html.match(/<small>errou<\/small>/g)).toHaveLength(1);
expect(opening.text).toContain("11/12/30: Nenhuma opção com preço correspondia à decisão tomada.");
expect(opening.text).toContain("O diferencial Selic meta e efetiva é 0,10 ponto percentual. Maior erro nos contratos deste dia: 0,500 pontos-base.");
expect(opening.text).toContain("B3: uso não comercial; dados apenas na tela, sem download.");
expect(opening.html).not.toMatch(/snapshot|parquet|mart_/i);

const many = await open({ view: "many", compare: "7,30,91,365" });
expectOneSetOfControls(many.html);
expect(lineNames(chartNamed("Selic em degraus"))).toEqual(["20/12/30", "13/12/30", "02/05/30"]);
expect(chartNamed("Selic em degraus").annotations.endLabels).toEqual({ placement: "column", keys: true });
const COMPARED_CAPTION = '<p class="meta" id="meeting-caption">Taxas em % ao ano. Embaixo: mudança até o dia principal, em <span class="atomic">pontos-base.</span></p>';
expect(many.html).toContain(COMPARED_CAPTION);
expect(many.text).toContain("1 semana · 13/12/30");
expect(many.text).toContain("1 ano · sem dado");
expect(many.html).toContain('class="grid copom-grid many"');
expect(many.html).toContain('data-date="13/12/30"');
expect(many.text).not.toContain("Máximo de cinco datas");

const full = await open({ view: "many", compare: "7,91", pinned: "2030-11-22,2030-12-16" });
expect(full.text).toContain("22/11/30 · Tirar");
expect(full.text).toContain("Máximo de cinco datas. Tire uma para acrescentar outra.");
expect(full.html).toMatch(/id="pin-day" aria-disabled="true"/);
expect(full.html).toMatch(/aria-pressed="false" disabled=""[^>]*>.*?1 mês/);

const comparedDi = await open({ view: "many", kind: "di", compare: "7" });
expect(comparedDi.html).toContain('class="copom-main di-dates"');
expect(comparedDi.html).toContain(COMPARED_CAPTION);
const comparedDiLines = chartNamed("Selic em degraus").lines;
expect(comparedDiLines[0]).toMatchObject({ name: "20/12/30 · DI (estimativa)", endLabel: "20/12/30" });
expect(comparedDi.text).toContain("13/12/30: sem dado. Nenhum contrato atinge a liquidez mínima para o ajuste neste dia.");
expect(chartNamed("Selic em degraus").dateAxis.positions.map(({ key }) => key)).toEqual(["today", "R1/2031", "R8/2031"]);

const withoutDi = await open({ day: NO_DI_DAY });
expect(withoutDi.text).toContain("DI (estimativa): sem dado. Nenhum contrato atinge a liquidez mínima para o ajuste neste dia.");
expect(withoutDi.text).toContain("Sem contrato com liquidez mínima para ajustar o DI neste dia.");
expect(withoutDi.text).toContain("Sem contratos líquidos para o ajuste no dia.");

const withoutOptions = await open({ day: NO_OPTIONS_DAY });
expect(withoutOptions.text).toContain("O arquivo da B3 deste dia veio sem as opções de Copom, então não há chance");
expect(withoutOptions.text).toContain("Reuniões: 29/01/2031, 10/12/2031, 1ª de 2032.");
expect(withoutOptions.html).not.toContain('id="chance-meetings"');
expect(withoutOptions.text).toContain("DI embute 10,00% (estimativa)");

const unannounced = await open({ day: TRADE_DAYS[0], meeting: "R8/2031" });
expect(unannounced.text).toContain("Em 2031, calendário ainda não publicado: o DI fica sem dado.");
expect(unannounced.text).toContain("8ª de 2031. DI: sem dado, pois o calendário de reuniões de 2031 não foi divulgado.");
expect(unannounced.text).toContain("Calendário ainda não publicado.");
expect(unannounced.text).not.toContain("29/01/2031");

// The rate of the decision of the 11th is not in the series yet, so no older one stands in for it.
const LATE_DECISION = { decisions: DECISIONS.slice(0, 1), undecidedMeeting: "2030-12-11" };
currentRelease = { ...release, ...LATE_DECISION };
lost = { ...nothingLost, target: [NO_DI_DAY] };
const lateTarget = await open({ day: NO_DI_DAY });
expect(lateTarget.text).toContain("Selic hojesem dadoA Selic meta em vigor neste dia ainda não estava publicada.");
expect(lateTarget.text).toContain("de chance de manter a Selic.");
expect(lateTarget.text).not.toContain("Decidida em 30/10/2030.");
expect(lateTarget.text).not.toContain("diferencial Selic meta e efetiva");
currentRelease = release;
lost = nothingLost;

const closed = await open({ day: "2030-12-15" });
expect(closed.text).toContain("Sem pregão em 15/12/2030. Mostramos o último dia disponível: 13/12/2030.");

const early = await open({ day: "2020-01-04", pinned: "2030-11-22" }, "none");
expectOneSetOfControls(early.html);
expect(early.text).toContain("Escolha um dia com dados publicados.");
expect(early.text).toContain("Sem dado em 04/01/2020. Focus começa em 25/04/2030; DI e opções começam em 02/05/2030.");
expect(early.html).not.toContain('class="numbers"');
expect(creditedSource(early.html)).toBe("b3");
expect(early.address.pinned).toBe("2030-11-22");
expect(early.html).not.toContain('id="copom-results"');
expect(charts).toHaveLength(0);

const loading = await open({ state: "loading" });
expect(loading.text).toContain("Carregando as previsões");
expect(loading.text).toContain("Reunião por reunião");
expect(loading.text).not.toMatch(/\d/);
expect(loading.html).toContain('aria-busy="true"');
expect(creditedSource(loading.html)).toBeUndefined();
/** The blocks of every card in their order, by tag, class and, for a div, id. The chart, or the bar in its place, is a plot, and an empty message takes no space. */
function blocksOf(html) {
  const blocks = [];
  function list(block) {
    const id = block.getAttribute("id") ?? "";
    const classes = (block.getAttribute("class") ?? "")
      .split(" ")
      .filter((name) => name && name !== "loading-content")
      .join(".");
    if (["path-reason", "notice"].includes(id)) return;
    const name = block.tagName === "div" && id ? `div#${id}` : block.tagName;
    blocks.push(id === "path-plot" || classes.endsWith("plot") ? "plot" : `${name}.${classes.replace("decision-key", "meta")}`);
  }
  new HTMLRewriter().on("#copom-results .card > *", { element: list }).transform(html);
  return blocks;
}
// The history of one month starts after the first decision, so it has no note about the ones before.
expect(blocksOf(loading.html)).toEqual(blocksOf((await open({ period: "1M" })).html));
expectLoadingHeights(loading.html, charts);
expect(loading.html.match(/<small>[^/]*errou/g)).toHaveLength(1);

// A day of which nothing can be read keeps the day and the view on screen, in every view.
const lastDay = TRADE_DAYS.at(-1);
lost = { ...nothingLost, focus: [lastDay], b3: [lastDay] };
for (const view of ["one", "many"]) {
  const broken = await open({ view, pinned: "2030-11-22" });
  expectOneSetOfControls(broken.html);
  expect(broken.text).toContain("Não foi possível ler agora as previsões de 20/12/2030.");
  expect(broken.text).toContain("Tente de novo em alguns minutos ou escolha outro dia.");
  expect(broken.address.pinned).toBe("2030-11-22");
  expect(broken.html).toContain('id="day"');
  expect(creditedSource(broken.html)).toBe("b3");
  expect(broken.html).not.toContain('id="copom-results"');
  expect(charts).toHaveLength(0);
}

// One table that cannot be read takes only its own part, and the page does not say that the source had nothing.
lost = { ...nothingLost, focus: [lastDay] };
const withoutFocus = await open();
expect(withoutFocus.text).toContain("O Focus não está disponível agora. DI futuro e opções da B3 de 20/12/2030.");
expect(withoutFocus.text).toContain("as opções dão 70,0% de chance");
expect(withoutFocus.text).toContain("Focus: sem dado. O Focus não está disponível agora.");
expect(withoutFocus.text).not.toContain("O Focus não tem previsão");
lost = { ...nothingLost, b3: [lastDay] };
const withoutB3 = await open();
expect(withoutB3.text).toContain("Focus de 06/12/2030");
expect(withoutB3.text).toContain("As opções de Copom da B3 não estão disponíveis agora, então não há chance");
lost = { ...nothingLost, prices: [lastDay] };
const withoutPrices = await open();
expect(withoutPrices.text).toContain("As opções de Copom da B3 não estão disponíveis agora, então não há chance");
expect(withoutPrices.text).toContain("O DI embute 9,80% (estimativa)");
lost = { ...nothingLost, meetings: [NEXT[0], LAST[0]] };
const withoutRecords = await open();
expect(withoutRecords.text).toContain("10/12/2031. O Focus não está disponível agora. O DI futuro da B3 não está disponível agora.");
expect(chartNamed("Selic em degraus")).toBeDefined();
// A day that is only compared leaves the chosen one as it is.
lost = { ...nothingLost, focus: [NO_DI_DAY], b3: [NO_DI_DAY] };
expect((await open({ view: "many" })).text).toContain("13/12/30: sem dado. O Focus não está disponível agora.");
lost = nothingLost;

// Before the slices of B3 are released the page opens on Focus and on the decisions.
currentRelease = openRelease;
const readsBefore = effectiveReads;
const openData = await open();
expectOneSetOfControls(openData.html);
expect(openData.text).toContain("Focus de 18/12/2030: pesquisa do Banco Central com o mercado.");
expect(openData.text).not.toContain("opções da B3 de");
expect(creditedSource(openData.html)).toBe("focus");
expect(openData.text).toContain("As opções de Copom da B3 não estão disponíveis agora, então não há chance para a reunião de 29 de janeiro de 2031.");
expect(openData.text).toContain("DI (estimativa): sem dado. O DI futuro da B3 não está disponível agora.");
expect(openData.text).toContain("coincidiu com a Selic decidida em 1 das 2 reuniões");
expect(openData.text).not.toContain("uso não comercial; dados apenas na tela");
expect(effectiveReads).toBe(readsBefore);
expect(lineNames(chartNamed("Selic em degraus"))).toEqual(["Focus", "DI (estimativa)", "Selic decidida"]);
expect((await open({ day: "2030-12-12" })).text).toContain("Sem pesquisa publicada em 12/12/2030. Mostramos a publicação anterior: 09/12/2030.");
expect((await open({ day: "2020-01-04" }, "none")).text).toContain("A primeira pesquisa do Focus saiu em 29/04/2030.");
expect((await open({ view: "many", kind: "di" })).text).toContain("Sem dado: nenhuma das datas tem previsão do DI (estimativa).");

// Without B3's rows the same rule holds: after the meeting the Selic is not known until its rate arrives, and on the day of the meeting the old one is in force.
currentRelease = { ...openRelease, days: ["2030-12-09", "2030-12-11", "2030-12-23"], ...LATE_DECISION };
const afterMeeting = await open({ day: "2030-12-23" });
expect(afterMeeting.text).toContain("Selic hojesem dadoA Selic meta em vigor neste dia ainda não estava publicada.");
expect(
  chartNamed("Selic em degraus")
    .lines.find(({ key }) => key === "decided")
    .points.map(([place]) => place),
).not.toContain("today");
const onMeetingDay = await open({ day: "2030-12-11" });
expect(onMeetingDay.text).toContain("Selic hoje10,25%");
expect(onMeetingDay.text).toContain("Decidida em 30/10/2030.");
currentRelease = openRelease;
expect((await open({ day: "2030-12-23" })).text).toContain("Decidida em 11/12/2030.");

// The chances of the eves come from the options, so B3 is credited for them even when its days could not be read.
currentRelease = { ...openRelease, eves: EVES, hasFailed: true };
const withEveChances = await open();
expect(withEveChances.text).toContain("61,5%");
expect(creditedSource(withEveChances.html)).toBe("b3");

// Without the survey the page still has B3's data, and does not say that no survey came out.
currentRelease = { ...release, surveys: [], hasFailed: true };
const withoutSurvey = await open();
expect(withoutSurvey.text).toContain("O Focus não está disponível agora. DI futuro e opções da B3 de 20/12/2030.");
expect(withoutSurvey.text).toContain("as opções dão 70,0% de chance");
expect(creditedSource(withoutSurvey.html)).toBe("b3");
expect(withoutSurvey.text).toContain("Véspera de cada decisãoO Focus não está disponível agora.");
expect(withoutSurvey.text).not.toContain("Sem dado do Focus");

// Chances of the eves that could not be read leave the rest of the page, and the table does not say that the options had none.
currentRelease = { ...release, eves: EVES.map((eve) => ({ ...eve, chance: null, chanceMissing: "not_available" })), hasFailed: true };
const withoutEveChances = await open();
expect(withoutEveChances.text).toContain("11/12/30: A chance da véspera não está disponível agora.");
expect(withoutEveChances.text).toContain("as opções dão 70,0% de chance");

currentRelease = { ...openRelease, decisions: [] };
const withoutDecisions = await open();
expect(withoutDecisions.text).toContain("As decisões do Copom não têm dado para este dia.");
expect(withoutDecisions.text).toContain("Decisões do Copom: sem dado.");

// Decisions that could not be read are not decisions that do not exist: the number, the history and the table of past decisions say so.
currentRelease = { ...release, decisions: null, eves: [], hasFailed: true };
const readsOfGap = effectiveReads;
const failedDecisions = await open();
expect(failedDecisions.text).toContain("Selic hojesem dadoAs decisões do Copom não estão disponíveis agora.");
expect(failedDecisions.text).toContain("Véspera de cada decisãoAs decisões do Copom não estão disponíveis agora.");
// The number, the note under the history of a meeting and the table.
expect(failedDecisions.text.match(/As decisões do Copom não estão disponíveis agora\./g)).toHaveLength(3);
expect(failedDecisions.text).not.toMatch(/não têm dado para este dia|Decisões do Copom: sem dado|Sem dado: as decisões/);
expect(failedDecisions.text).toContain("as opções dão 70,0% de chance de manter a Selic.");
expect(chartNamed("Previsão por dia").annotations.decisions.marks).toEqual([]);
expect(chartNamed("Selic em degraus").lines.find(({ key }) => key === "decided").points).toEqual([]);
expect(effectiveReads).toBe(readsOfGap);

currentRelease = { days: [], tradeDays: [], surveys: [], decisions: [], undecidedMeeting: null, eves: [], hasFailed: false };
const empty = await open();
expect(empty.text).toContain("Focus, DI futuro e opções: sem dado nesta publicação.");
expect(creditedSource(empty.html)).toBe("focus");
currentRelease.hasFailed = true;
expect((await open()).text).toContain("Focus, DI futuro e opções: não foi possível ler as previsões agora.");
