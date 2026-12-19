import { expect, mock } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
const charts = [];
mock.module("../components/chart", () => ({
  Chart(props) {
    charts.push(props);
    return createElement("div", { "data-chart": props.lines[0]?.key });
  },
}));
const { TreasuryFlowHistory } = await import("../components/treasury-history");
const { TreasuryFreshness } = await import("../components/treasury-source");
const bondKey = "LTN:2028-01-01";
const base = { bond_key: bondKey, sale_quantity: null, sale_value: null, sale_unit_price: null, buyback_quantity: null, buyback_value: null };
const flows = [
  { ...base, date: "2026-01-02", sale_quantity: 1, sale_value: 800, sale_unit_price: 800 },
  { ...base, date: "2026-01-05", sale_quantity: 2, sale_value: 1600, sale_unit_price: 800 },
  { ...base, date: "2026-02-02", buyback_quantity: 1, buyback_value: 850 },
  { ...base, date: "2026-02-04", buyback_quantity: 2, buyback_value: 1700 },
];
renderToStaticMarkup(createElement(TreasuryFlowHistory, { flows, bondKey, period: "6M", quoteDates: ["2026-01-02", "2026-02-04"] }));
expect(charts).toHaveLength(2);
expect(charts.every((chart) => chart.lines.length === 1)).toBe(true);
expect(charts[0].lines[0].points).toEqual([
  ["2026-01-02", 800],
  ["2026-01-05", 1600],
]);
expect(charts[1].lines[0].points).toEqual([
  ["2026-02-02", 850],
  ["2026-02-04", 1700],
]);
const stale = renderToStaticMarkup(createElement(TreasuryFreshness, { latestDate: "", generatedAt: "2026-01-01T00:00:00Z", today: "2026-12-18" }));
expect(stale).toContain("Atualização atrasada");
expect(stale).toContain("Publicação");
expect(stale).toContain("01/01/2026");

charts.length = 0;
const empty = renderToStaticMarkup(
  createElement(TreasuryFlowHistory, {
    flows,
    bondKey,
    period: "6M",
    quoteDates: ["2026-06-18", "2026-12-18"],
  }),
);
expect(empty).toContain("Sem vendas a investidores desde 05/01/2026.");
expect(empty).toContain("Sem recompras desde 04/02/2026.");
expect(charts).toHaveLength(0);
const never = renderToStaticMarkup(
  createElement(TreasuryFlowHistory, {
    flows: [],
    bondKey,
    period: "6M",
    quoteDates: ["2026-06-18", "2026-12-18"],
  }),
);
expect(never.match(/Sem registros no período\./g)).toHaveLength(2);
charts.length = 0;
renderToStaticMarkup(
  createElement(TreasuryFlowHistory, {
    flows,
    bondKey,
    period: "Tudo",
    quoteDates: ["2025-01-02", "2026-12-18"],
  }),
);
expect(charts.map((chart) => chart.dateDomain)).toEqual([
  ["2025-01-02", "2026-12-18"],
  ["2025-01-02", "2026-12-18"],
]);

charts.length = 0;
renderToStaticMarkup(
  createElement(TreasuryFlowHistory, {
    flows: [
      { ...base, date: "2026-06-18", sale_value: 100 },
      { ...base, date: "2026-06-19", sale_value: 200, buyback_value: 300 },
    ],
    bondKey,
    period: "6M",
    quoteDates: ["2026-06-22", "2026-12-18"],
  }),
);
expect(charts).toHaveLength(2);
expect(charts[0].dateDomain).toEqual(["2026-06-18", "2026-12-18"]);
expect(charts[0].lines[0].points).toEqual([["2026-06-19", 200]]);
expect(charts[1].lines[0].points).toEqual([["2026-06-19", 300]]);
expect(charts[0].lines[0].endLabel).toBe("Vendas · 19/06/2026");
expect(charts[1].lines[0].endLabel).toBe("Recompras · 19/06/2026");

const cutoffOnly = renderToStaticMarkup(
  createElement(TreasuryFlowHistory, {
    flows: [{ ...base, date: "2026-06-18", sale_value: 100, buyback_value: 200 }],
    bondKey,
    period: "6M",
    quoteDates: ["2026-06-22", "2026-12-18"],
  }),
);
expect(cutoffOnly).toContain("Sem vendas a investidores desde 18/06/2026.");
expect(cutoffOnly).toContain("Sem recompras desde 18/06/2026.");
