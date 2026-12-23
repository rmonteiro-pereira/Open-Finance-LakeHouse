import { expect, mock } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/navigation", () => ({ usePathname: () => "/renda-fixa/curva", useRouter: () => ({ push() {} }) }));
const charts = [];
const bars = [];
mock.module("../components/chart", () => ({
  Chart(props) {
    charts.push(props);
    return createElement("div", { className: "plot" });
  },
  ChangeBars(props) {
    bars.push(props);
    return createElement("div", { className: "plot" });
  },
  DecisionKey: ({ children }) => createElement("p", { className: "decision-key" }, children),
}));

const DAYS = ["2026-11-18", "2026-12-11", "2026-12-17", "2026-12-18"];
let release = { days: DAYS };
let decisions = [
  { effective_date: "2026-11-05", selic_target: 14, previous_target: 14.25, in_force_since: "2026-11-05" },
  { effective_date: "2026-12-10", selic_target: 13.75, previous_target: 14, in_force_since: "2026-12-10" },
];

function bond(key, rate, changes = {}) {
  return { key, maturity: key.slice(-10), rate, drawnOn: "nominal", impliedInflation: null, forwardRate: null, hasCoupons: false, ...changes };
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
mock.module("../../server/rate-curve", () => ({
  getCurveReleasePath: async () => "manifest.json",
  getCurveReleaseAt: async () => ({ days: release.days, slopes: { "1-2": [1, 1, 1, 1], "2-5": [-25, null, 3, 3], "5-10": [null, null, null, null] } }),
  getCurveDayAt: async (_path, _source, day) => curveDay(day),
  getCurveHistoryAt: async (_path, _source, _curve, key) => DAYS.flatMap((day) => curveDay(day).instruments.filter((item) => item.key === key).map((item) => [day, item.rate, item.impliedInflation])),
}));
mock.module("../../server/copom-decisions", () => ({ getCopomDecisionsAt: async () => decisions }));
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
  const html = renderToStaticMarkup(await resolved(await route({ searchParams: Promise.resolve(query) })));
  return { html, text: html.replace(/<[^>]+>/g, "") };
}
const chartNamed = (title) => charts.find((chart) => chart.title === title);

const opening = await open({ source: "tesouro" });
expect(opening.html).toContain('class="curve-screen curve-page"');
expect(opening.text).toContain("Tesouro Direto: taxas de venda dos títulos públicos em 18/12/2026.");
expect(opening.text).toContain("Em 1 mês, o juro prefixado caiu em todos os vencimentos.");
expect(opening.text).toContain("Taxa fixa por ano para emprestar de 18/12/26 até dez/28.");
expect(opening.text).toContain("Três curvas em 18/12/2026");
expect(chartNamed("Taxas por vencimento").lines.map(({ name }) => name)).toEqual(["Prefixada", "Juro real", "Inflação implícita"]);
expect(chartNamed("Taxas por vencimento").annotations.chosenDot).toBe("nominal|LTN:2032-01-01");
expect(opening.text).toContain("A distância entre a prefixada e o juro real é, quase toda, a inflação implícita.");
expect(opening.text).toContain("História de um vencimento: prefixada, jan/32");
expect(opening.text).toContain("Sem dado: faltam títulos sem juros semestrais antes e depois desse prazo.");
expect(opening.html.match(/<td>sem dado<\/td>/g)).toHaveLength(5);
expect(opening.html.match(/>5A<\/button>/g)).toHaveLength(1);
expect(opening.html).toContain('id="day"');
expect(opening.html).toContain('id="day-under-chart"');
expect(opening.html).not.toMatch(/anbima|snapshot|parquet/i);
const ids = [...opening.html.matchAll(/ id="([^"]+)"/g)].map((match) => match[1]);
expect(new Set(ids).size).toBe(ids.length);

// The slope: a gap where a day has no value, the word beside a negative number, and the decisions from their first day in force.
expect(chartNamed("Inclinação por dia").lines[0].points[1][1]).toBeNaN();
expect(chartNamed("Inclinação por dia").annotations.decisions.marks.map(({ date }) => date)).toEqual(["2026-12-10"]);
expect(opening.text).toContain("Há 1 ano: os dados desta fonte começam em 18/11/2026.");
expect(opening.text).toContain("18/12/2026: sem dado para 10 menos 5 anos;");
expect(opening.text).toContain("curva invertida. ");
expect(opening.text).toContain("Selic meta: 13,75% desde 10/12/2026, objetivo do Copom");
expect(chartNamed("Juros a termo").lines.map(({ key }) => key)).toEqual(["chosen", "earlier", "target"]);
expect(opening.text).toContain("até 18/12/2026. A Selic meta vem das decisões do Banco Central");

const several = await open({ view: "many", compare: "1,30" });
expect(chartNamed("Taxas por vencimento").lines.map(({ name }) => name)).toEqual(["18/12/2026", "17/12/2026", "18/11/2026"]);
expect(chartNamed("Taxas por vencimento").lines[0].dots.map(({ echoesChoice }) => echoesChoice)).toEqual([false, true, false]);
expect(several.text).toContain("Prefixada em várias datas");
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
expect(early.html).not.toContain("narrow-controls");
expect(charts).toHaveLength(0);

const loading = await open({ state: "loading" });
expect(loading.text).toContain("Carregando as taxas");
expect(loading.text).toContain("Taxas por prazo");
expect(loading.text).not.toMatch(/\d/);

decisions = [];
const withoutDecisions = await open();
expect(withoutDecisions.text).toContain("Decisões do Copom: sem dado.");
expect(withoutDecisions.html).not.toContain("decision-key");
expect(chartNamed("Juros a termo").lines.map(({ key }) => key)).toEqual(["chosen", "earlier"]);

release = { days: [] };
expect((await open({ source: "tesouro" })).text).toContain("Tesouro Direto: sem dado nesta publicação.");
