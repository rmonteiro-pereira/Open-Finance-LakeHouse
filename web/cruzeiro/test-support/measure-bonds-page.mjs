/*
 * Usage: bun measure-bonds-page.mjs CANDIDATE_ORIGIN [PATH ...]
 *
 * Measures what the bonds page sends to the browser: the page data that React reads (the "opening data"), and the whole HTML.
 * It fails when the opening data of the first address passes the limit. Use a production build: development pages carry debug data.
 */
import { gzipSync } from "node:zlib";

const LIMIT_IN_BYTES = 60_000;
const DEFAULT_PATHS = [
  "/renda-fixa/titulos",
  "/renda-fixa/titulos?type=ipca&period=5A&bond=NTN-B+Principal%3A2029-05-15&others=NTN-B+Principal%3A2035-05-15%2CNTN-B+Principal%3A2040-08-15%2CNTN-B+Principal%3A2050-08-15",
];

const [origin, ...givenPaths] = process.argv.slice(2);
if (!origin) throw new Error("Usage: bun measure-bonds-page.mjs CANDIDATE_ORIGIN [PATH ...]");

/** The text of the page data, which Next writes into scripts as JSON strings. */
function pageData(html) {
  const chunks = [...html.matchAll(/self\.__next_f\.push\((\[.*?\])\)<\/script>/gs)].map((match) => JSON.parse(match[1])[1]);
  return chunks.filter((chunk) => typeof chunk === "string").join("");
}

async function measure(path) {
  const response = await fetch(origin + path);
  if (!response.ok) throw new Error(`${path} answered HTTP ${response.status}`);
  const html = await response.text();
  if (!html.includes('id="title-results"')) throw new Error(`${path} has no results, so its weight means nothing`);
  const data = pageData(html);
  if (!data) throw new Error(`${path} has no page data in the expected scripts`);
  return { path, dataBytes: Buffer.byteLength(data), dataGzip: gzipSync(data).length, htmlBytes: Buffer.byteLength(html), htmlGzip: gzipSync(html).length };
}

const results = [];
for (const path of givenPaths.length ? givenPaths : DEFAULT_PATHS) results.push(await measure(path));
console.table(results);
if (results[0].dataBytes > LIMIT_IN_BYTES) {
  console.error(`The opening data has ${results[0].dataBytes} bytes, over the limit of ${LIMIT_IN_BYTES}.`);
  process.exit(1);
}
