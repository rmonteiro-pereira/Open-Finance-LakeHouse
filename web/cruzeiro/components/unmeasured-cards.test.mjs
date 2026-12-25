import { encodeCurveHistory } from "../domain/curve-history";
import { encodeDecisionMarks } from "../domain/copom-decisions";
import { encodeBondHistory } from "../domain/treasury-bond-history";
import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { createElement as h } from "react";
import { COPOM_DISTANCES } from "../domain/copom-query";
import { renderAtAddress } from "../test-support/browser-address.mjs";
import { BondHistoryCharts } from "./bond-history-charts";
import { BondsMarket } from "./bonds-market";
import { CopomMain, LEAST_PATH_PLOT, TEXTS_AROUND_PLOT } from "./copom-main";
import { heightAfter, LEAST_MATURITY_PLOT_HEIGHT } from "./bond-card-heights";
import { CARD_BORDER, HISTORY_PLOT_HEIGHTS, LEAST_SLOPE_PLOT } from "./curve-card-heights";
import { HistoriesRow } from "./histories-row";
import { SlopeRow } from "./slope-row";

// Until the browser measures the card beside a chart, the style sheet gives the plot its final height, whatever the number of rows.

const ROWS_OF_JANUARY = 24;
const BONDS_OF_JANUARY = 9;
const styleSheet = (name) => readFileSync(new URL(`../app/${name}-page.css`, import.meta.url), "utf8").replace(/\/\*.*?\*\//gs, "");

/** The declarations of the rule with this selector in the windows of at least this width. */
function ruleOf(sheet, leastWidth, selector) {
  const media = styleSheet(sheet)
    .split("@media ")
    .filter((block) => block.startsWith(`(min-width: ${leastWidth}px)`))
    .join("\n");
  const rule = media.split("}").find((block) => {
    const selectors = block.slice(block.lastIndexOf("px) {") + 1, block.lastIndexOf("{")).split(/[,{]/);
    return selectors.some((written) => written.trim() === selector);
  });
  return rule
    ?.slice(rule.lastIndexOf("{") + 1)
    .replace(/\s+/g, " ")
    .trim();
}

function pathOf(view) {
  const meetings = Array.from({ length: ROWS_OF_JANUARY }, (_, index) => ({ key: `R${index}`, name: `${index}` }));
  const points = [["today", 10], ...meetings.map(({ key }) => [key, 10])];
  const dayPath = { day: "2027-01-04", decided: [["today", 10]], focus: points, range: [], di: [], pastPlaces: [], meetingPlaces: meetings, missing: {} };
  const paths = { day: "2027-01-04", lines: [{ day: "2027-01-04", points }], meetingPlaces: meetings, missing: [] };
  return view === "one"
    ? { view, path: dayPath, chosenMeeting: "R1" }
    : { view, kind: "di", paths, compared: { days: ["2027-01-04"], distances: COPOM_DISTANCES.map(([distance]) => ({ distance, isOn: false })), pinned: [] }, chosenMeeting: "R1" };
}
function copomRow(view) {
  const rows = Array.from({ length: ROWS_OF_JANUARY }, (_, index) => h("tr", { key: index }));
  const meetingsCard = h("section", { id: "meeting-card" }, h("table", null, h("tbody", null, rows)));
  return renderAtAddress(h(CopomMain, { controls: null, path: pathOf(view), meetingsCard }));
}

test("the path of the Selic follows the 24 meetings of January from the first frame, by the rule of the loading page", () => {
  const html = copomRow("one");
  expect(html.match(/<tr>/g)).toHaveLength(ROWS_OF_JANUARY);
  expect(html).toStartWith(`<div class="copom-main" data-unmeasured="true" style="--loading-plot-least-height:${LEAST_PATH_PLOT}px;--loading-plot-texts-height:${TEXTS_AROUND_PLOT}px">`);
  expect(html).toContain('<div id="path-plot"><div class="plot"');
  const rule = ruleOf("copom", 1101, ".copom-screen .copom-main[data-unmeasured] #path-plot:has(> .plot)");
  expect(rule).toBe("flex: none; height: calc(100% - var(--loading-plot-texts-height)); min-height: var(--loading-plot-least-height);");
  expect(ruleOf("copom", 1101, ".copom-screen .path-card .loading-plot")).toBe(rule);
  // The reserve of sixteen meetings would hold the plot at another height.
  expect(ruleOf("copom", 1101, ".copom-screen .copom-main[data-unmeasured] #path-plot > .plot[data-reserve]")).toBe("height: 100%; min-height: 0;");
});

test("the comparison of the DI has a height of its own, so it does not follow the table", () => {
  expect(copomRow("many")).toStartWith('<div class="copom-main di-dates">');
});

test("the chart by maturity follows the 9 bonds of January from the first frame", () => {
  const bonds = Array.from({ length: BONDS_OF_JANUARY }, (_, index) => {
    return { key: `LTN:${2028 + index}-01-01`, name: `Prefixado ${2028 + index}`, maturity: `${2028 + index}-01-01`, hasCoupon: false, isQuoted: true, rate: 10, buyRate: 10, price: 500, change: 0 };
  });
  const html = renderAtAddress(h(BondsMarket, { bonds, chosenKey: bonds[0].key, reasons: "" }));
  expect(html.match(/<tr data-bond/g)).toHaveLength(BONDS_OF_JANUARY);
  expect(html).toMatch(/<section class="card" id="maturity-card" data-unmeasured="true">.*<\/section><section class="card" id="title-table-card">/);
  const plot = ".titles-screen #maturity-card[data-unmeasured]";
  expect(ruleOf("bonds", 1101, `${plot} #maturity-plot`)).toEndWith(`flex: 1 0 ${LEAST_MATURITY_PLOT_HEIGHT}px;`);
  expect(ruleOf("bonds", 1101, `${plot} .plot[data-reserve]`)).toBe("flex: 1; min-height: 0;");
  const room = ruleOf("bonds", 1101, ".titles-screen [data-unmeasured] + #title-table-card");
  expect(room).toBe(ruleOf("bonds", 1101, ".titles-screen .loading-content #title-table-card"));
});

test("the price chart ends with the card of the rates from the first frame", () => {
  const history = { days: ["2027-01-04", "2027-01-05"], rates: [[10, 11]], prices: [500, 501] };
  const html = renderAtAddress(
    h(BondHistoryCharts, {
      names: ["Prefixado 2032"],
      history: encodeBondHistory(history),
      decisions: encodeDecisionMarks([], "2027-01-04", "2027-01-05"),
      decisionNote: "",
      rateHeader: null,
      priceHeader: null,
      priceNote: "",
    }),
  );
  expect(html.match(/<section class="card"( data-unmeasured="true")?>/g)).toEqual(['<section class="card">', '<section class="card" data-unmeasured="true">']);
  const card = ".titles-screen .title-histories > .card[data-unmeasured]";
  expect(ruleOf("bonds", 901, `${card}:has(> .plot[data-reserve])`)).toBe("align-self: stretch;");
  expect(ruleOf("bonds", 901, `${card} > .plot[data-reserve]`)).toBe("flex: 1 0 0; min-height: 0;");
});

test("both rows of the curve page fill their cards from the first frame", () => {
  const values = { days: ["2027-01-04", "2027-01-05"], values: [10, 11] };
  const slopes = renderAtAddress(
    h(SlopeRow, {
      slopesCard: h("section"),
      summary: null,
      history: encodeCurveHistory(values),
      isLongHistory: false,
      decisions: encodeDecisionMarks([], "2027-01-04", "2027-01-05"),
      decisionNote: "",
      emptyReason: null,
    }),
  );
  expect(slopes).toStartWith('<div class="curve-more slope-layout" data-unmeasured="true">');
  expect(ruleOf("curve", 1251, ".curve-page .slope-layout[data-unmeasured] .plot[data-reserve]")).toBe(`flex: 1 0 ${LEAST_SLOPE_PLOT}px; min-height: 0;`);
  const forwards = { day: "2027-01-05", steps: [], earlierSteps: [], selicTarget: null };
  const histories = renderAtAddress(
    h(HistoriesRow, { historyHeader: null, history: encodeCurveHistory({ ...values, name: "jan/29", curve: "nominal" }), emptyReason: null, forwardCaption: "", forwards, selicNote: "" }),
  );
  expect(histories).toStartWith('<div class="curve-more" data-unmeasured="true">');
  expect(ruleOf("curve", 1101, ".curve-page .curve-more[data-unmeasured]:not(.slope-layout) .plot[data-reserve]")).toBe("flex: 1 0 calc(var(--plot-height) + 1px);");
});

test("beside a maturity without a history the forward rates do not fill the row", () => {
  const history = { days: ["2027-01-05"], values: [null], name: "jan/29", curve: "nominal" };
  const steps = [{ start: "2027-01-05", end: "2028-01-03", rate: 10 }];
  const forwards = { day: "2027-01-05", steps, earlierSteps: [], selicTarget: null };
  const html = renderAtAddress(h(HistoriesRow, { historyHeader: null, history: encodeCurveHistory(history), emptyReason: null, forwardCaption: "", forwards, selicNote: "" }));
  expect(html).toMatch(/^<div class="curve-more" data-unmeasured="true"><section class="card"><div class="plot plot-empty">.*<div class="plot" [^>]*data-reserve/);
  const [, emptyHeight] = readFileSync(new URL("../app/reference-curve-page.css", import.meta.url), "utf8").match(/\.plot-empty \{\s*min-height: (\d+)px/);
  const room = Number(emptyHeight) - HISTORY_PLOT_HEIGHTS[0] - CARD_BORDER;
  expect(ruleOf("curve", 1101, ".curve-page .curve-more[data-unmeasured]:has(.plot-empty) .card:has(> .plot[data-reserve])")).toBe(`padding-bottom: calc(16px + ${room}px);`);
});

test("a new measure that is the same height does not draw the chart again", () => {
  expect(heightAfter(null, 340)).toBe(340);
  expect(heightAfter(340, 340.01)).toBe(340);
  expect(heightAfter(340, 340.5)).toBe(340.5);
});
