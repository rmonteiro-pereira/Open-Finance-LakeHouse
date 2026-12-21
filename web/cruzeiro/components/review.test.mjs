import { expect, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { Sparkline } from "./chart";
import { chartInspector } from "./chart-rendering";
import { Connect } from "./connect";
import { Icon } from "./icons";

class Element {
  children = [];
  style = {};
  clientWidth = 400;
  offsetWidth = 80;
  textContent = "";
  append(...children) {
    this.children.push(...children);
  }
  replaceChildren(...children) {
    this.children = children;
  }
  setAttribute() {}
  addEventListener() {}
  set innerHTML(value) {
    throw new Error(`HTML interpreted: ${value}`);
  }
}
test("tooltip catalog HTML is rendered only as literal text nodes", () => {
  const previous = globalThis.document;
  globalThis.document = { createElement: () => new Element(), createElementNS: () => new Element() };
  try {
    const plot = new Element();
    const svg = new Element();
    const malicious = '<img src=x onerror="alert(1)">';
    chartInspector(plot, svg, { width: 400, left: 0, right: 400, top: 0, bottom: 200, x: () => 20, count: 1, name: malicious, describe: () => [{ text: malicious, strong: true }] });
    plot.onfocus();
    expect(plot.children[0].children[0].textContent).toBe(malicious);
  } finally {
    globalThis.document = previous;
  }
});
test("missing public origin never exposes the snapshot address", () => {
  const origin = process.env.CRUZEIRO_PUBLIC_ORIGIN;
  const snapshot = process.env.SNAPSHOT_URL;
  delete process.env.CRUZEIRO_PUBLIC_ORIGIN;
  process.env.SNAPSHOT_URL = "https://data.example.org";
  try {
    const html = renderToStaticMarkup(createElement(Connect, { tab: "api", series: [], snapshotId: "test" }));
    expect(html).toContain("endereço ainda não configurado");
    expect(html).not.toContain("data.example.org");
  } finally {
    if (origin === undefined) delete process.env.CRUZEIRO_PUBLIC_ORIGIN;
    else process.env.CRUZEIRO_PUBLIC_ORIGIN = origin;
    if (snapshot === undefined) delete process.env.SNAPSHOT_URL;
    else process.env.SNAPSHOT_URL = snapshot;
  }
});
test("entry source and download use the frozen bank and arrow paths", () => {
  expect(renderToStaticMarkup(createElement(Icon, { name: "source" }))).toContain("M3 10l9-6 9 6M5 10v8M9.5 10v8M14.5 10v8M19 10v8M3 20h18");
  expect(renderToStaticMarkup(createElement(Icon, { name: "download" }))).toContain("M12 4v11M7 11l5 5 5-5M4 20h16");
});

test("missing real interest keeps the independently available inflation chart", async () => {
  const { mock } = await import("bun:test");
  mock.module("next/navigation", () => ({ useRouter: () => ({ push() {} }), usePathname: () => "/painel", useSearchParams: () => new URLSearchParams() }));
  const { Panel } = await import("./panel");
  const points = [
    ["2026-01-01", 1],
    ["2026-02-01", 2],
  ];
  const series = ["selic_meta", "ipca_12m"].map((key) => ({ key, label: key, points, unit: "percent", last_date: "2026-02-01", sourceLabel: "Fonte", code: key }));
  const html = renderToStaticMarkup(createElement(Panel, { series, query: {}, publication: "14/12/2026" }));
  expect(html).toContain("Selic contra inflação");
  expect(html).toContain("Juro real indisponível nesta publicação");
});

test("an incomplete annual table total says dados insuficientes", async () => {
  const { SeriesView } = await import("./series-view");
  const { prepareSeries } = await import("../domain/series");
  const series = prepareSeries({
    manifest: { generated_at: "2026-12-14T00:00:00Z" },
    catalog: [{ key: "ipca", name: "IPCA", domain: "inflation", source: "bacen_sgs", unit: "percent", frequency: "monthly", redistribution: "open" }],
    observations: {
      ipca: [
        { date: "2025-01-01", value: 1 },
        { date: "2025-03-01", value: 1 },
      ],
    },
    tables: {},
  });
  const html = renderToStaticMarkup(createElement(SeriesView, { item: series[0], series, period: "Tudo", query: { tab: "mes-a-mes" }, generatedAt: "2026-12-14T00:00:00Z" }));
  expect(html).toContain("dados insuficientes");
});

test("catalog sparkline reserves its SVG geometry on the server", () => {
  const markup = renderToStaticMarkup(
    createElement(Sparkline, {
      points: [
        ["2026-01-01", 1],
        ["2026-02-01", 2],
      ],
      label: "Série",
    }),
  );
  expect(markup).toContain('width="150" height="30"');
  expect(markup).toContain('aria-label="Tendência de Série"></svg>');
  expect(markup).not.toContain("<path");
});
