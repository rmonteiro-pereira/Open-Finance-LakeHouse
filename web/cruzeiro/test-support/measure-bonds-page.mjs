/*
 * Usage: bun measure-bonds-page.mjs CANDIDATE_ORIGIN [PATH ...]
 *
 * Measures what the bonds page, or another rate page given by its paths, sends to the browser: the page data that React reads (the "opening data"), and the whole HTML.
 * It fails when the page data of any given address passes the limit. Without addresses it opens the bonds page and its heaviest view,
 * and only the opening is held to the limit. Use a production build: development pages carry debug data.
 */
import { gzipSync } from "node:zlib";

const LIMIT_IN_BYTES = 60_000;
const BONDS_OPENING = "/renda-fixa/titulos";
/** Four bonds over five years, the most that the bonds page can send. */
const BONDS_HEAVIEST = "/renda-fixa/titulos?type=ipca&period=5A&bond=NTN-B+Principal%3A2029-05-15&others=NTN-B+Principal%3A2035-05-15%2CNTN-B+Principal%3A2040-08-15%2CNTN-B+Principal%3A2050-08-15";

/** The text of the page data, which Next writes into scripts as JSON strings. */
export function pageData(html) {
  const chunks = [...html.matchAll(/self\.__next_f\.push\((\[.*?\])\)<\/script>/gs)].map((match) => JSON.parse(match[1])[1]);
  return chunks.filter((chunk) => typeof chunk === "string").join("");
}

export async function measurePage(origin, path) {
  const response = await fetch(origin + path);
  if (!response.ok) throw new Error(`${path} answered HTTP ${response.status}`);
  const html = await response.text();
  if (!/ id="((copom|title)-)?results"/.test(html)) throw new Error(`${path} has no results, so its weight means nothing`);
  const data = pageData(html);
  if (!data) throw new Error(`${path} has no page data in the expected scripts`);
  return { path, dataBytes: Buffer.byteLength(data), dataGzip: gzipSync(data).length, htmlBytes: Buffer.byteLength(html), htmlGzip: gzipSync(html).length };
}

if (import.meta.main) {
  const [origin, ...givenPaths] = process.argv.slice(2);
  if (!origin) throw new Error("Usage: bun measure-bonds-page.mjs CANDIDATE_ORIGIN [PATH ...]");
  const results = [];
  const limitedPaths = givenPaths.length ? givenPaths : [BONDS_OPENING];
  const reportedPaths = givenPaths.length ? [] : [BONDS_HEAVIEST];
  for (const path of [...limitedPaths, ...reportedPaths]) results.push(await measurePage(origin, path));
  console.table(results);
  const tooHeavy = results.filter(({ path, dataBytes }) => limitedPaths.includes(path) && dataBytes > LIMIT_IN_BYTES);
  for (const { path, dataBytes } of tooHeavy) console.error(`${path} has ${dataBytes} bytes of page data, over the limit of ${LIMIT_IN_BYTES}.`);
  if (tooHeavy.length) process.exit(1);
}
