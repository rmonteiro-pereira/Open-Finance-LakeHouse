import { expect, mock, test } from "bun:test";
import { renderToStaticMarkup } from "react-dom/server";

const line = { t: [Date.UTC(2024, 0, 1), Date.UTC(2025, 0, 1)], v: [1, 2] };
const series = {
  key: "ipca",
  name: "IPCA",
  source: "bacen_sgs",
  domain: "inflation",
  frequency: "monthly",
  redistribution: "open",
  rows: 2,
  last_date: "2025-01-01",
};
const dashboard = {
  manifest: {
    run_id: "example",
    generated_at: "2025-01-01",
    skipped: [],
    marts: [{ name: "closed", redistribution: "derived", download: false, rows: 2, sha256: "checksum" }],
  },
  series: [series],
  baseUrl: "https://example.org",
  macro: { selic_target: line, ipca_12m: line, real_rate: line, debt_to_gdp: line },
  usdBrl: line,
};
mock.module("@/server/snapshot", () => ({ getDashboard: async () => dashboard, status: () => "fresh" }));
mock.module("@/components/Charts", () => ({ Charts: () => null }));
const { default: Page } = await import("./page");

test("listed tables and published source terms are visible", async () => {
  series.attribution = { name: "Banco Central do Brasil", condition: "Credit the source. No open licence was confirmed." };
  const html = renderToStaticMarkup(await Page());
  expect(html).toContain("Listed only");
  expect(html).not.toContain("Charts only");
  expect(html).not.toContain("inside derived marts");
  expect(html).not.toContain("bacen_sgs");
  const [chartSources, rest] = html.split('aria-label="Sources of the charts"')[1].split(/<\/ul>(.*)/s);
  const catalogue = rest.split("Series catalogue")[1];
  for (const place of [chartSources, catalogue]) {
    expect(place).toContain(series.attribution.name);
    expect(place).toContain(series.attribution.condition);
  }
});

test("older catalog entries retain their source name", async () => {
  delete series.attribution;
  expect(renderToStaticMarkup(await Page())).toContain("bacen_sgs");
});
