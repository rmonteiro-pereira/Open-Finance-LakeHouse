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
const bond = { key: "LTN:2028-01-01", family: "LTN", maturity: "2028-01-01", name: "Tesouro Prefixado", indexer: "Prefixado", quoteDate: "2026-12-16", rate: 13.5, buyRate: 13.4, price: 875 };
mock.module("../../server/treasury-prices", () => ({
  getTreasuryReleasePath: async () => "snapshots/public/manifest.json",
  getTreasuryReleaseAt: async () => ({ bonds: [bond], curve: {}, latestDate: "2026-12-16", generatedAt: "2026-12-17T00:00:00Z", histories: { [bond.key]: '{"quotes":[],"flows":[]}' } }),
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
  expect(html).toContain("Tesouro");
}
expect(renderToStaticMarkup(await CachedTreasuryBond({ ...routeDetail.props, today: "2029-01-01" }))).toContain("Título vencido");
expect(renderToStaticMarkup(await CachedTreasuryList({ ...routeList.props, today: "2029-01-01" }))).not.toContain("data-bond=");
await expect(detail({ params: Promise.resolve({ bond: "LTN:2028-02-30" }), searchParams: Promise.resolve({}) })).rejects.toThrow("not found");
