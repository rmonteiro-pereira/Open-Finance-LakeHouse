import { expect, mock } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";
import { createElement } from "react";

mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/navigation", () => ({
  notFound() {
    throw new Error("not found");
  },
  usePathname: () => "/renda-fixa",
  useRouter: () => ({ push() {} }),
}));
const chartRenders = [];
mock.module("../components/chart", () => ({
  Chart(props) {
    chartRenders.push(props);
    // These pages are read as they were before the interest rate pages had their own way.
    for (const name of ["tooltipAtTop", "pointerLineUnder", "keepsScale"]) expect(props.measures?.[name]).toBeUndefined();
    return createElement("div", { className: "plot" });
  },
}));
const bond = { key: "LTN:2028-01-01", family: "LTN", maturity: "2028-01-01", name: "Tesouro Prefixado", indexer: "Prefixado", quoteDate: "2025-12-30", rate: null, buyRate: null, price: null };
const quotes = ["2023-06-01", "2024-01-02", "2025-01-02", "2025-07-01", "2025-12-30"].map((date) => ({ date, yield: 13.5, buy_rate: null, sell_price: 875 }));
mock.module("../../server/treasury-prices", () => ({
  getTreasuryReleasePath: async () => "snapshots/public/manifest.json",
  getTreasuryReleaseAt: async () => ({ bonds: [bond], curve: {}, latestDate: "2026-12-16", generatedAt: "2026-12-17T00:00:00Z" }),
  getTreasuryHistoryAt: async () => JSON.stringify({ quotes, flows: [] }),
  treasuryHistory: JSON.parse,
}));
const list = (await import("../app/renda-fixa/page")).default;
const detail = (await import("../app/renda-fixa/[bond]/page")).default;
const { CachedTreasuryList, CachedTreasuryBond } = await import("../components/cached-treasury");
const routeList = await list({ searchParams: Promise.resolve({}) });
const routeDetail = await detail({ params: Promise.resolve({ bond: encodeURIComponent(bond.key) }), searchParams: Promise.resolve({}) });
for (const element of [await CachedTreasuryList(routeList.props), await CachedTreasuryBond(routeDetail.props)]) {
  const html = renderToStaticMarkup(createElement("main", null, element));
  expect(html).not.toMatch(/bcb|demab|bacen|anbima/i);
  expect(html).not.toMatch(/snapshot|\bmart\b|parquet/i);
  expect(html).toContain("Tesouro");
}
expect(renderToStaticMarkup(await CachedTreasuryBond({ ...routeDetail.props, today: "2029-01-01" }))).toContain("Título vencido");
expect(renderToStaticMarkup(await CachedTreasuryList({ ...routeList.props, today: "2029-01-01" }))).not.toContain("data-bond=");
for (const [period, count] of [
  ["6M", 2],
  ["1A", 3],
  ["2A", 4],
  ["Tudo", 5],
]) {
  chartRenders.length = 0;
  const html = renderToStaticMarkup(await CachedTreasuryBond({ ...routeDetail.props, period, today: "2029-01-01" }));
  expect(html).toContain("Períodos contados a partir da última cotação: 30/12/2025.");
  expect(html).toContain("indisponível");
  expect(html).not.toContain("sem dado");
  for (const name of ["Últimos 6 meses", "Último ano", "Últimos 2 anos", "Todo o histórico"]) {
    expect(html).toContain(`aria-label="${name}"`);
    expect(html).toContain(`title="${name}"`);
  }
  const price = chartRenders.find((chart) => chart.lines[0].key === "treasury_price");
  expect(price.currencyAxis).toBe(true);
  expect(price.dateAxis).toBe("calendar");
  expect(price.lines[0].endLabel).toBe("Preço de mercado · 30/12/2025");
  expect(price.lines[0].points).toHaveLength(count);
}
await expect(detail({ params: Promise.resolve({ bond: "LTN:2028-02-30" }), searchParams: Promise.resolve({}) })).rejects.toThrow("not found");
