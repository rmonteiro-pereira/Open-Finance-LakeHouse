import { expect, mock } from "bun:test";
import { largeParquet } from "./large-parquet.mjs";
mock.module("next/cache", () => ({ cacheLife() {} }));
const { readTreasuryRelease, readTreasurySummary } = await import("../../server/snapshot");
const smallQuotes = Buffer.from(
  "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",
  "base64",
);
const smallFlows = Buffer.from(
  "UEFSMRUAFRQVJiwVAhUAFQYVBgAAKLUv/SAKUQAAAgAAAAIBQlEAABUAFTAVQiwVAhUAFQYVBgAAKLUv/SAYwQAAAgAAAAIBDgAAAExUTjoyMDI4LTAxLTAxFQAVGhUsLBUCFQAVBhUGAAAotS/9IA1pAAACAAAAAgEDAAAATFROFQAVNhVILBUCFQAVBhUGAAAotS/9IBvZAAACAAAAAgERAAAAVGVzb3VybyBQcmVmaXhhZG8VABUUFSYsFQIVABUGFQYAACi1L/0gClEAAAIAAAACAcBSAAAVABUUFSYsFQIVABUGFQYAACi1L/0gClEAAAIAAAACARQAAAAVABUUFSYsFQIVABUGFQYAACi1L/0gClEAAAIAAAACAVxEAAAVABUUFSYsFQIVABUGFQYAACi1L/0gClEAAAIAAAACAS4iAAAVABUMFR4sFQIVABUGFQYAACi1L/0gBjEAAAIAAAACABUAFQwVHiwVAhUAFQYVBgAAKLUv/SAGMQAAAgAAAAIAFQIZvDUAGA1kdWNrZGJfc2NoZW1hFRQAFQIlAhgEZGF0ZSUMABUMJQIYCGJvbmRfa2V5JQAAFQwlAhgLYm9uZF9mYW1pbHklAAAVDCUCGAlib25kX3R5cGUlAAAVAiUCGAhtYXR1cml0eSUMABUCJQIYDXNhbGVfcXVhbnRpdHklChUCFQQsXBUCFQQAAAAVAiUCGApzYWxlX3ZhbHVlJQoVAhUKLFwVAhUKAAAAFQIlAhgPc2FsZV91bml0X3ByaWNlJQoVAhUILFwVAhUIAAAAFQolAhgQYnV5YmFja19xdWFudGl0eQAVCiUCGA1idXliYWNrX3ZhbHVlABYCGRwZrCYAHBUCGRUAGRgEZGF0ZRUMFgIWNhZIJgg8GARCUQAAGARCUQAAFgAoBEJRAAAYBEJRAAAREQAAACYAHBUMGRUAGRgIYm9uZF9rZXkVDBYCFlIWZCZQPBgOTFROOjIwMjgtMDEtMDEYDkxUTjoyMDI4LTAxLTAxFgAoDkxUTjoyMDI4LTAxLTAxGA5MVE46MjAyOC0wMS0wMRERAAAAJgAcFQwZFQAZGAtib25kX2ZhbWlseRUMFgIWPBZOJrQBPBgDTFROGANMVE4WACgDTFROGANMVE4REQAAACYAHBUMGRUAGRgJYm9uZF90eXBlFQwWAhZYFmomggI8GBFUZXNvdXJvIFByZWZpeGFkbxgRVGVzb3VybyBQcmVmaXhhZG8WACgRVGVzb3VybyBQcmVmaXhhZG8YEVRlc291cm8gUHJlZml4YWRvEREAAAAmABwVAhkVABkYCG1hdHVyaXR5FQwWAhY2Fkgm7AI8GATAUgAAGATAUgAAFgAoBMBSAAAYBMBSAAAREQAAACYAHBUCGRUAGRgNc2FsZV9xdWFudGl0eRUMFgIWNhZIJrQDPBgEFAAAABgEFAAAABYAKAQUAAAAGAQUAAAAEREAAAAmABwVAhkVABkYCnNhbGVfdmFsdWUVDBYCFjYWSCb8AzwYBFxEAAAYBFxEAAAWACgEXEQAABgEXEQAABERAAAAJgAcFQIZFQAZGA9zYWxlX3VuaXRfcHJpY2UVDBYCFjYWSCbEBDwYBC4iAAAYBC4iAAAWACgELiIAABgELiIAABERAAAAJgAcFQoZFQAZGBBidXliYWNrX3F1YW50aXR5FQwWAhYuFkAmjAU8NgIAAAAmABwVChkVABkYDWJ1eWJhY2tfdmFsdWUVDBYCFi4WQCbMBTw2AgAAABbQBBYCJggWhAYAKChEdWNrREIgdmVyc2lvbiB2MS41LjYgKGJ1aWxkIDA2OWNjOWY5YjUpGawcAAAcAAAcAAAcAAAcAAAcAAAcAAAcAAAcAAAcAAAAAgQAAFBBUjE=",
  "base64",
);

let quotes = smallQuotes;
let flows = smallFlows;
let ranges = [];
let supportsRanges = true;
let activeRequests = 0;
let maximumActiveRequests = 0;
/** The files of a release have a directory of their own, because the reader keeps the footer of each file. */
const manifestIn = (directory) => ({
  generated_at: "2026-12-17T00:00:00Z",
  marts: [
    { name: "mart_yield_curve", path: `${directory}/quotes`, bytes: quotes.length, redistribution: "derived", download: false, inputs: ["tesouro_direto"] },
    { name: "mart_treasury_flow_daily", path: `${directory}/flows`, bytes: flows.length, redistribution: "open", download: true, inputs: ["tesouro_sales", "tesouro_buybacks"] },
  ],
});
const server = Bun.serve({
  port: 0,
  async fetch(request) {
    const path = new URL(request.url).pathname;
    const [, directory, file] = path.split("/");
    if (file === "manifest") return Response.json(manifestIn(directory));
    const data = file === "quotes" ? quotes : flows;
    const range = request.headers.get("range");
    ranges.push(range);
    activeRequests++;
    maximumActiveRequests = Math.max(maximumActiveRequests, activeRequests);
    await new Promise((resolve) => setTimeout(resolve, 5));
    activeRequests--;
    if (!supportsRanges || !range) return new Response(data);
    const match = /^bytes=(\d+)-(\d+)$/.exec(range);
    if (!match) return new Response("range required", { status: 400 });
    const start = Number(match[1]);
    const end = Number(match[2]);
    return new Response(data.subarray(start, end + 1), {
      status: 206,
      headers: { "Content-Range": `bytes ${start}-${end}/${data.length}` },
    });
  },
});
process.env.SNAPSHOT_URL = server.url.toString();
/** The two rows that every way of reading must find. */
function expectRelease(release) {
  expect(release.quotes).toHaveLength(1);
  expect(release.flows).toHaveLength(1);
  expect(release.quotes[0].sell_price).toBe(875);
  expect(release.flows[0].sale_value).toBe(1750);
}

function expectSummary(summary) {
  expect(summary.latestDate).toBe("2026-12-16");
  expect(summary.quoteDays).toEqual(["2026-12-15", "2026-12-16"]);
  expect(summary.currentQuotes.map((quote) => quote.bond_key)).toEqual(["LFT:2030-03-01"]);
  expect(summary.quotes.some((quote) => quote.bond_key === "LTN:2028-01-01")).toBe(true);
}

try {
  // A small table comes whole, once, whatever is read from it afterwards.
  const whole = await readTreasuryRelease("small/manifest", "LTN:2028-01-01");
  expectRelease(whole);
  expectSummary(await readTreasurySummary("small/manifest"));
  expect(ranges).toEqual([null, null]);

  quotes = largeParquet(smallQuotes);
  flows = largeParquet(smallFlows);
  for (const supported of [true, false]) {
    supportsRanges = supported;
    const manifestPath = supported ? "with-ranges/manifest" : "without-ranges/manifest";
    ranges = [];
    expect(await readTreasuryRelease(manifestPath, "LTN:2028-01-01")).toEqual(whole);
    expect(maximumActiveRequests).toBeLessThanOrEqual(6);
    expect(ranges.every((range) => range !== null)).toBe(true);
    expect(ranges).toHaveLength(supported ? 6 : 2);
    if (supported) expect(ranges).toContain(`bytes=${quotes.length - 8}-${quotes.length - 1}`);
    expectSummary(await readTreasurySummary(manifestPath));
  }
} finally {
  server.stop(true);
}
