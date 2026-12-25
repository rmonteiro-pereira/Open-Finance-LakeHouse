import { decodeHistoryDays } from "../domain/history-days";
import { mock } from "bun:test";
import { plugin } from "bun";
import { readFileSync } from "node:fs";
import { createElement } from "react";
import { registerClientReference, renderToReadableStream } from "next/dist/compiled/react-server-dom-webpack/server.edge";
import { serveRelease } from "./release-server.mjs";
import "./kept-reads.mjs";

/*
 * Usage: NODE_ENV=production bun --conditions=react-server rate-page-data.mjs RELEASE_DIRECTORY PATH
 * Serializes the real page with React Flight without a Next build. Client exports stay references, as in Next.
 */

const manifest = {};
globalThis.__rateClient = (module, name) => {
  const id = `${module}#${name}`;
  manifest[id] = { id: module, chunks: [], name };
  return registerClientReference(() => {}, module, name);
};
const transpiler = new Bun.Transpiler({ loader: "tsx" });
plugin({
  name: "rate-client-boundaries",
  setup(build) {
    build.onLoad({ filter: /\/cruzeiro\/.*\.(tsx|ts)$/ }, ({ path }) => {
      const source = readFileSync(path, "utf8");
      if (!source.startsWith('"use client"')) return { contents: source, loader: path.endsWith(".tsx") ? "tsx" : "ts" };
      const exports = transpiler.scan(source).exports;
      return { contents: exports.map((name) => `export const ${name} = globalThis.__rateClient(${JSON.stringify(path.split("/cruzeiro/")[1])}, ${JSON.stringify(name)});`).join("\n"), loader: "js" };
    });
  },
});
mock.module("next/font/local", () => ({ default: () => ({ variable: "font", style: { fontFamily: "font" } }) }));
mock.module("../app/globals.css", () => ({}));
mock.module("next/cache", () => ({ cacheLife() {} }));
mock.module("next/server", () => ({ connection: async () => {} }));
mock.module("next/link", () => ({ default: globalThis.__rateClient("next/link", "default") }));

function flightText(data, reference) {
  const marker = `${reference}:T`;
  const start = data.indexOf(marker) + marker.length;
  const comma = data.indexOf(",", start);
  const length = parseInt(data.slice(start, comma), 16);
  return Buffer.from(data.slice(comma + 1))
    .subarray(0, length)
    .toString();
}

export async function ratePageData(directory, address) {
  const store = serveRelease(directory);
  process.env.SNAPSHOT_URL = store.url.replace(/\/$/, "");
  try {
    const url = new URL(address, "http://localhost");
    const kind = url.pathname.split("/").at(-1);
    const modules = {
      curva: ["curve-page", "CurvePage", "rate-curve", "getCurveReleasePath"],
      titulos: ["bonds-page", "BondsPage", "treasury-prices", "getTreasuryReleasePath"],
      copom: ["copom-page", "CopomPage", "copom-release", "getCopomReleasePath"],
    };
    const [file, component, reader, getPath] = modules[kind];
    const Page = (await import(`../components/${file}.tsx`))[component];
    const releasePath = await (await import(`../../server/${reader}.ts`))[getPath]();
    const errors = [];
    const Layout = (await import("../app/layout.tsx")).default;
    const tree = createElement(Layout, null, createElement(Page, { releasePath, query: Object.fromEntries(url.searchParams) }));
    const stream = renderToReadableStream(tree, manifest, { onError: (error) => errors.push(error) });
    const data = await new Response(stream).text();
    if (errors.length) throw errors[0];
    if (!/"id":"(?:(?:copom|title)-)?results"/.test(data)) throw new Error(`${address} rendered no results`);
    const historyDays = [...data.matchAll(/"history":\{"days":"([^"\n]+)"/g)].map((match) => decodeHistoryDays(match[1].startsWith("$") ? flightText(data, match[1].slice(1)) : match[1]).length);
    const chosenMeetings = [...data.matchAll(/"chosen":\{"key":"([^"\n]+)"/g)].map((match) => match[1]);
    return { bytes: Buffer.byteLength(data), data, historyDays, chosenMeetings, requests: store.requests };
  } finally {
    store.stop();
  }
}
if (import.meta.main) {
  const result = await ratePageData(...process.argv.slice(2));
  console.log(JSON.stringify({ bytes: result.bytes, historyDays: result.historyDays, chosenMeetings: result.chosenMeetings, requests: result.requests.length }));
  process.exit(0);
}
