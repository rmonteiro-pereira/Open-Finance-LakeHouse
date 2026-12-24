import { expect, mock } from "bun:test";
import { createElement } from "react";
import { expectLoadingHeights } from "./loading-heights.mjs";
import { htmlWithWholeTexts } from "./whole-texts.mjs";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/navigation", () => ({ usePathname: () => "/renda-fixa/curva", useRouter: () => ({ push() {} }) }));
const charts = [];
const bars = [];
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
  ChangeBars(props) {
    bars.push(props);
    return createElement("div", { className: "plot" });
  },
  DecisionKey: ({ sample, opening }) => createElement("p", { className: "decision-key" }, sample, opening),
}));

const DAYS = ["2026-11-18", "2026-12-11", "2026-12-17", "2026-12-18"];
const SLOPES = { "1-2": [1, 1, 1, 1], "2-5": [-25, null, 3, 3], "5-10": [null, null, null, null] };
const releases = {
  di: { days: [], slopes: {}, daysWithoutReal: 0, hasFailed: false },
  tesouro: { days: DAYS, slopes: SLOPES, daysWithoutReal: 0, hasFailed: false },
};
const decisions = [
  { meeting_date: "2026-11-04", effective_date: "2026-11-05", selic_target: 14, previous_target: 14.25, in_force_since: "2026-11-05" },
  { meeting_date: "2026-12-09", effective_date: "2026-12-10", selic_target: 13.75, previous_target: 14, in_force_since: "2026-12-10" },
];
let copom = { decisions, meetingDates: ["2026-12-09", "2027-01-27"] };

function bond(key, rate, changes = {}) {
  return { key, maturity: key.slice(-10), rate, drawnOn: "nominal", impliedInflation: null, forwardRate: null, hasCoupons: false, contracts: null, ...changes };
}
/** Each day has the same bonds, one point higher the older it is. The bond of 2032 is younger than the first day. */
function curveDay(day) {
  const age = DAYS.length - 1 - DAYS.indexOf(day);
  const terms = [1, 2, 3, 4, 5, 7, 10].map((years) => ({
    years,
    date: `${2026 + years}-12-20`,
    nominal: years === 10 ? null : 13 + age + years / 100,
    real: years < 3 ? null : 7 + age,
    implied: years < 3 ? null : 5.5,
  }));
  const instruments = [
    bond("LTN:2028-01-01", 13 + age, { forwardRate: 13 + age }),
    ...(age === 3 ? [] : [bond("LTN:2032-01-01", 13.5 + age, { forwardRate: 14 + age, impliedInflation: 5.4 })]),
    bond("NTN-F:2037-01-01", 14 + age, { hasCoupons: true }),
    bond("NTN-B Principal:2029-05-15", 7 + age, { drawnOn: "real", impliedInflation: 5.6 }),
  ];
  return { day, terms, instruments };
}
/** Made-up contracts of the same days. The file of 11/12 came without DAP. */
const DAY_WITHOUT_DAP = "2026-12-11";
function futuresDay(day) {
  const { terms } = curveDay(day);
  const age = DAYS.length - 1 - DAYS.indexOf(day);
  const hasRealContracts = day !== DAY_WITHOUT_DAP;
  const contracts = [
    bond("DI1F28", 20 + age, { maturity: "2028-01-03", contracts: 12000, forwardRate: 20 + age }),
    bond("DI1F29", 21 + age, { maturity: "2029-01-02", contracts: 34567, forwardRate: 22 + age }),
    bond("DI1G29", 21.5 + age, { maturity: "2029-02-01", contracts: 5, drawnOn: null }),
    ...(hasRealContracts ? [bond("DAPK29", 9 + age, { maturity: "2029-05-15", contracts: 2000, drawnOn: "real", impliedInflation: 11 })] : []),
  ];
  return { day, terms: hasRealContracts ? terms : terms.map((term) => ({ ...term, real: null, implied: null })), instruments: contracts };
}
const dayOf = { di: futuresDay, tesouro: curveDay };
/** Which reads fail, as the readers say it: with null. */
const unreadable = { days: [], history: false };
mock.module("../../server/rate-curve", () => ({
  getCurveReleasePath: async () => "manifest.json",
  getCurveReleasesAt: async () => releases,
  getCurveDayAt: async (_path, source, day) => (unreadable.days.includes(day) ? null : dayOf[source](day)),
  getCurveHistoryAt: async (_path, source, _curve, key) => {
    if (unreadable.history) return null;
    return DAYS.flatMap((day) =>
      dayOf[source](day)
        .instruments.filter((item) => item.key === key)
        .map((item) => [day, item.rate, item.impliedInflation, item.contracts]),
    );
  },
}));
mock.module("../../server/copom-decisions", () => ({ getCopomDecisionsAt: async () => copom }));
const route = (await import("../app/renda-fixa/curva/page")).default;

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
async function open(query = {}) {
  charts.length = 0;
  bars.length = 0;
  const html = htmlWithWholeTexts(await resolved(await route({ searchParams: Promise.resolve(query) })), "alone");
  // Every state names its source, because the footer credits the one that the page names.
  expect(html).toMatch(/class="curve-screen curve-page" data-source="(di|tesouro)" aria-busy="(true|false)"/);
  return { html, text: html.replace(/<[^>]+>/g, "") };
}
const idsOf = (html) => [...html.matchAll(/ id="([^"]+)"/g)].map((match) => match[1]);
function expectUniqueIds(html) {
  const ids = idsOf(html);
  expect(ids.filter((id, index) => ids.indexOf(id) !== index)).toEqual([]);
}
const chartNamed = (title) => charts.find((chart) => chart.title === title);

// A release from before the slices of B3 opens on the Tesouro.
const opening = await open();
expect(opening.html).toContain('data-source="tesouro"');
expect(opening.text).not.toContain("dias de B3");
expect(opening.html).not.toContain('id="all-contracts"');
expect(opening.html).toContain('class="curve-screen curve-page"');
expect(opening.text).toContain("Tesouro Direto: taxas de venda dos títulos públicos em 18/12/2026.");
expect(opening.text).toContain("Em 1 mês, o juro prefixado caiu em todos os vencimentos.");
expect(opening.text).toContain("Taxa fixa por ano para emprestar de 18/12/26 até dez/28.");
expect(opening.text).toContain("Três curvas em 18/12/2026");
expect(chartNamed("Taxas por vencimento").lines.map(({ name }) => name)).toEqual(["Prefixada", "Juro real", "Inflação implícita"]);
expect(chartNamed("Taxas por vencimento").annotations.chosenDot).toBe("nominal|LTN:2032-01-01");
expect(chartNamed("Taxas por vencimento").annotations.endLabels).toEqual({ placement: "aboveBelow" });
expect(opening.text).toContain("A distância entre a prefixada e o juro real é, quase toda, a inflação implícita.");
expect(opening.text).toContain("História de um vencimento: prefixada, jan/32");
expect(opening.text).toContain("Sem dado: faltam títulos sem juros semestrais antes e depois desse prazo.");
expect(opening.html.match(/<td>sem dado<\/td>/g)).toHaveLength(5);
expect(opening.html.match(/>5A<\/button>/g)).toHaveLength(1);
expect(opening.html).toContain('id="day"');
expect(opening.html).toContain('id="day-under-chart"');
expect(opening.html).not.toMatch(/anbima|snapshot|parquet/i);
expectUniqueIds(opening.html);

// The slope: a gap where a day has no value, the word beside a negative number, and the decisions from their first day in force.
expect(chartNamed("Inclinação por dia").lines[0].points[1][1]).toBeNaN();
expect(chartNamed("Inclinação por dia").annotations.decisions.marks.map(({ date }) => date)).toEqual(["2026-12-10"]);
expect(opening.text).toContain("Há 1 ano: os dados desta fonte começam em 18/11/2026.");
expect(opening.text).toContain("18/12/2026: sem dado para 10 menos 5 anos;");
expect(opening.text).toContain("curva invertida. ");
expect(opening.text).toContain("Selic meta: 13,75%, decidida em 09/12/2026 (Banco Central). É o objetivo do Copom para a taxa básica.");
expect(chartNamed("Juros a termo").lines.map(({ key }) => key)).toEqual(["chosen", "earlier", "target"]);
expect(opening.text).toContain("até 18/12/2026. A Selic meta vem das decisões do Banco Central");

const several = await open({ view: "many", compare: "1,30" });
expect(chartNamed("Taxas por vencimento").lines.map(({ name }) => name)).toEqual(["18/12/2026", "17/12/2026", "18/11/2026"]);
expect(chartNamed("Taxas por vencimento").lines[0].dots.map(({ echoesChoice }) => echoesChoice)).toEqual([false, true, false]);
expect(chartNamed("Taxas por vencimento").annotations.endLabels).toEqual({ placement: "columnAboveBelow" });
expect(several.text).toContain("Prefixada em várias datas");
expectUniqueIds(several.html);
// The bond of 2032 did not exist on the first day: its cell says so and its bar is left out of a comparison with that day.
expect(several.text).toContain("Sem dado: o título não tinha cotação nesse dia.");
expect(bars[0]).toMatchObject({ subtitle: "contra 17/12/26", dateDomain: ["2028-01-01", "2037-01-01"] });
expect(bars[0].changes).toEqual([
  ["2028-01-01", -100],
  ["2032-01-01", -100],
  ["2037-01-01", -100],
]);
expect(several.html).toContain('data-date="17/12/26" data-chosen="true"');
expect(several.html).not.toContain("Máximo de cinco linhas");

const full = await open({ view: "many", compare: "1,7,30", pinned: "2026-11-18,2026-12-11,2026-12-17", day: "2026-12-18" });
expect(full.text).not.toContain("Máximo de cinco linhas");
expect(full.html.match(/Fixada · Tirar/g)).toHaveLength(6);

const alone = await open({ view: "many", compare: "none" });
expect(alone.text).toContain("Sem dado de comparação: escolha outra data.");
expect(chartNamed("Taxas por vencimento").lines).toHaveLength(1);

const real = await open({ curve: "real,NTN-B Principal:2029-05-15", period: "1M" });
expect(real.text).toContain("História de um vencimento: juro real, mai/29");
expect(chartNamed("Taxa do vencimento por dia").lines[0]).toMatchObject({ color: "var(--d-c2)", points: DAYS.map((day) => [day, 7 + 3 - DAYS.indexOf(day)]) });

const closed = await open({ day: "2026-12-14" });
expect(closed.text).toContain("Sem cotação em 14/12/2026. Mostramos o dia anterior com dado: 11/12/2026.");
expect(closed.text).toContain("Três curvas em 11/12/2026");

const early = await open({ day: "2020-01-04" });
expect(early.text).toContain("Tesouro Direto: sem taxas publicadas em 04/01/2020.");
expect(early.text).toContain("Sem dado de Tesouro Direto em 04/01/2020. Os dados desta fonte começam em 18/11/2026.");
expect(early.text).toContain("Dia anterior ao início desta fonte.");
expect(early.html).not.toContain('id="results"');
// The controls stay in both places, so that the one in use keeps the focus on a narrow screen too.
expect(early.html).toContain("wide-controls");
expect(early.html).toContain("narrow-controls");
expect(early.html).not.toContain('id="curve-card"');
expectUniqueIds(early.html);
expect(charts).toHaveLength(0);

const loading = await open({ state: "loading" });
expect(loading.text).toContain("Carregando as taxas");
expect(loading.text).toContain("Taxas por prazo");
expect(loading.text).not.toMatch(/\d/);
expect(idsOf(loading.html).filter((id) => id.startsWith("day"))).toEqual(["day", "day-under-chart", "day-under-chart-last"]);
expectUniqueIds(loading.html);

// The meeting of 9 December was held and its rate is not published yet, so the old one is not drawn as the Selic in force.
copom = { decisions: decisions.slice(0, 1), meetingDates: ["2026-12-09"] };
const undecided = await open();
expect(undecided.text).toContain("Selic meta: sem dado. A Selic meta em vigor neste dia ainda não estava publicada.");
expect(undecided.text).not.toContain("Selic meta 14,00%");
expect(chartNamed("Juros a termo").lines.map(({ key }) => key)).toEqual(["chosen", "earlier"]);
expect((await open({ day: "2026-11-18" })).text).toContain("Selic meta 14,00%");

// Decisions that could not be read leave the curves, and the page does not say that the source had nothing.
copom = { decisions: null, meetingDates: [] };
const failedDecisions = await open();
expect(failedDecisions.text).toContain("Selic meta: sem dado. As decisões do Copom não estão disponíveis agora.");
expect(failedDecisions.text).not.toContain("Decisões do Copom: sem dado.");
expect(chartNamed("Taxas por vencimento").lines).toHaveLength(3);
expect(chartNamed("Inclinação por dia").annotations.decisions.marks).toEqual([]);

// Without the meeting dates the known rate stays, on the chart too, with a warning that it may be outdated.
copom = { decisions, meetingDates: null };
const unchecked = await open();
expect(unchecked.text).toContain(
  "Selic meta: 13,75%, decidida em 09/12/2026 (Banco Central). É o objetivo do Copom para a taxa básica. Não foi possível verificar agora se há uma decisão mais recente.",
);
expect(chartNamed("Juros a termo").lines.map(({ key }) => key)).toContain("target");
expect((await open({ day: "2026-11-18" })).text).not.toContain("Não foi possível verificar agora se há uma decisão mais recente.");

copom = { decisions: [], meetingDates: [] };
const withoutDecisions = await open();
expect(withoutDecisions.text).toContain("Decisões do Copom: sem dado.");
expect(withoutDecisions.html).not.toContain("decision-key");
expect(chartNamed("Juros a termo").lines.map(({ key }) => key)).toEqual(["chosen", "earlier"]);

// A source that is not there still offers the other one, and no day or view that would lead nowhere.
const missing = await open({ source: "di" });
expect(missing.text).toContain("DI futuro: sem dado nesta publicação.");
expect(missing.html.match(/<button type="button" aria-pressed="false">Tesouro Direto<\/button>/g)).toHaveLength(2);
expect(missing.html).not.toContain('id="day"');
expect(missing.text).not.toContain("Vista");
expectUniqueIds(missing.html);

// A source that could not be read says so, and the other one opens as usual.
releases.di.hasFailed = true;
const failed = await open({ source: "di" });
expect(failed.text).toContain("DI futuro: não foi possível ler as taxas agora.");
expect(failed.text).not.toContain("sem dado nesta publicação");
expect(failed.text).toContain("Tente de novo em alguns minutos ou escolha outra fonte.");
expect(failed.html).not.toContain('id="day"');
expect((await open()).text).toContain("Três curvas em 18/12/2026");
releases.di.hasFailed = false;
releases.tesouro = { ...releases.di };
expect((await open()).text).toContain("Tesouro Direto: sem dado nesta publicação.");

// With the slices of B3 the page opens on them.
releases.di = { days: DAYS, slopes: SLOPES, daysWithoutReal: 1, hasFailed: false };
const futures = await open();
expect(futures.html).toContain('data-source="di"');
expect(futures.text).toContain("DI futuro: contratos da B3 que fixam o juro até uma data. Taxas de ajuste de 18/12/2026.");
expect(futures.text).toContain("História de um vencimento: prefixada, jan/29");
expect(futures.html).not.toContain(">5A</button>");
expect(futures.text).toContain("Todos os contratos de DI do dia");
expect(futures.text).toContain("DI1G29 · fev/29");
expect(futures.text).toContain("34.567");
expect(futures.text).toContain("Há 4 dias de B3 entre 18/11/2026 e 18/12/2026. Em um dia, o arquivo veio sem DAP");
expect(futures.text).toContain("a tela usa contratos de juro real (DAP) com mais de 1 ano, e nenhum cerca esse prazo.");
expect(chartNamed("Taxas por vencimento").lines[0].dots[1].details).toEqual(["Prefixada: 21,00% · 34.567 contratos"]);
expect(chartNamed("Taxas por vencimento").lines[2].dots[0].details).toEqual(["Inflação implícita: 11,00%"]);
expect(chartNamed("Taxa do vencimento por dia").annotations.tooltipLines[0].noteAt("2026-12-18")).toBe(" · 34.567 contratos");

/** The blocks of the results in their order, by tag, id and class. The bar of a chart stands for its plot. */
function blocksOf(html) {
  const blocks = [];
  function list(block) {
    const id = block.getAttribute("id") ?? "";
    const classes = (block.getAttribute("class") ?? "").split(" ").filter((name) => name && name !== "loading-content");
    const hasStyledId = block.tagName === "div" && id;
    blocks.push(classes.some((name) => name === "plot" || name === "loading-plot") ? "plot" : [block.tagName, hasStyledId ? `#${id}` : "", ...classes.map((name) => `.${name}`)].join(""));
  }
  new HTMLRewriter().on("#results > *, #results > * > .card, #results .card > *", { element: list }).transform(html);
  return blocks;
}
// The decisions are known again, so the chart of the slope has its usual key.
copom = { decisions, meetingDates: ["2026-12-09", "2027-01-27"] };
const usual = blocksOf((await open()).html);
expectLoadingHeights(loading.html, charts);
expect(usual.length).toBeGreaterThan(40);
expect(blocksOf(loading.html)).toEqual(usual);

// The page of the Tesouro, which credits only the Tesouro, has no number of a contract, even when the release has them.
const withoutTreasury = releases.tesouro;
releases.tesouro = { days: DAYS, slopes: SLOPES, daysWithoutReal: 0, hasFailed: false };
const beside = await open({ source: "tesouro" });
expect(beside.html).toContain('data-source="tesouro"');
expect(beside.text).toContain("Tesouro Direto: taxas de venda dos títulos públicos em 18/12/2026.");
expect(beside.text).not.toMatch(/21,00%|34\.567|DI1/);
releases.tesouro = withoutTreasury;

const REASON = "O arquivo da B3 deste dia veio sem os contratos de DAP.";
const withoutDap = await open({ day: DAY_WITHOUT_DAP });
expect(withoutDap.text).toContain(`${REASON} A tela mostra só a prefixada.`);
expect(withoutDap.text).toContain(`Sem dado: 11/12/26. ${REASON}`);
expect(chartNamed("Taxas por vencimento").lines.map(({ name }) => name)).toEqual(["Prefixada"]);
expect(withoutDap.html.match(/ · sem dado<\/button>/g)).toHaveLength(2);

const realDays = await open({ day: DAY_WITHOUT_DAP, view: "many", curve: "real", compare: "none", pinned: "2026-11-18" });
expect(realDays.text).toContain(`11/12/2026: ${REASON} As outras datas com dado continuam no gráfico.`);
// The chosen day has no real curve, so the contract is one of those on the other line. A click on that line chooses it.
expect(realDays.text).toContain("História de um vencimento: juro real, mai/29");
const [chosenDayLine, otherDayLine] = chartNamed("Taxas por vencimento").lines;
expect(chosenDayLine.dots).toHaveLength(0);
expect(otherDayLine.dots.map(({ date, echoesChoice }) => [date, echoesChoice])).toEqual([["2029-05-15", true]]);
expect(
  chartNamed("Taxa do vencimento por dia")
    .lines[0].points.filter(([, rate]) => !Number.isNaN(rate))
    .map(([shownDay]) => shownDay),
).toEqual(["2026-11-18"]);
// With one day on the chart there is no other line to choose from.
expect((await open({ day: DAY_WITHOUT_DAP, curve: "real" })).text).toContain("História de um vencimento: juro real, sem dado");
const threeDays = await open({ view: "many", compare: "1,30" });
expect(threeDays.text).toContain("Negociados");
expect(threeDays.text).toContain("34,6 mil");
expect((await open({ view: "many", compare: "1,7,30" })).html).not.toContain('class="traded"');
expect((await open({ source: "di", day: "2025-03-10" })).text).toContain("Sem dado de DI futuro em 10/03/2025. Os dados desta fonte começam em 18/11/2026.");

// A broken file of contracts is found only when a day or a history is read. Both views then say so, and offer another day, the other view and the other source.
for (const failure of [
  { days: ["2026-12-18"], history: false },
  { days: ["2026-12-17"], history: false },
  { days: [], history: true },
]) {
  Object.assign(unreadable, failure);
  for (const view of ["three", "many"]) {
    const broken = await open({ source: "di", view, compare: "1,30" });
    expect(broken.text).toContain("DI futuro: não foi possível ler as taxas agora.");
    expect(broken.html.match(/<button type="button" aria-pressed="false">Tesouro Direto<\/button>/g)).toHaveLength(2);
    expect(broken.text).toContain("Tente de novo em alguns minutos, ou escolha outro dia ou outra fonte.");
    expect(broken.html).toContain('id="day"');
    expect(broken.html).toContain('id="day-under-chart"');
    expect(broken.text).toContain("Vista");
    expect(broken.html).not.toContain('id="results"');
    expectUniqueIds(broken.html);
    expect(charts).toHaveLength(0);
  }
}
