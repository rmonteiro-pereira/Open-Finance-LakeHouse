import { afterAll, expect, test } from "bun:test";
import { buildRateWeightRelease } from "../test-support/rate-weight-release.mjs";
import path from "node:path";
import { RATE_PAGE_ADDRESSES, HEAVY_BOND_ADDRESS } from "../test-support/rate-page-addresses.mjs";

const release = buildRateWeightRelease();
afterAll(() => release.dispose());
const support = path.resolve(import.meta.dir, "../test-support");

function measure(address) {
  const { directory } = release;
  const result = Bun.spawnSync([process.execPath, "--conditions=react-server", path.join(support, "rate-page-data.mjs"), directory, address], {
    env: { ...process.env, NODE_ENV: "production" },
    stdout: "pipe",
    stderr: "pipe",
  });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
  return JSON.parse(result.stdout.toString());
}

for (const { address, flightCeiling } of RATE_PAGE_ADDRESSES) {
  test(`page data stays under 60,000 bytes: ${address}`, () => {
    const measured = measure(address);
    expect(measured.bytes).toBeLessThanOrEqual(flightCeiling);
    if (address.includes("/copom")) {
      expect(measured.chosenMeetings).toContain(address.includes("meeting=") ? "R2/2027" : "R8/2027");
    }
    if (address.includes("period=5A")) {
      expect(measured.historyDays.length).toBeGreaterThan(0);
      expect(measured.historyDays.every((count) => count === 1250)).toBe(true);
    }
  });
}

const { coverage } = release;

test("synthetic releases retain five years of Treasury quotes and a full year of both futures curves", () => {
  expect(coverage.mart_yield_curve.rows).toBe(63512);
  expect(coverage.mart_yield_curve.days).toBe(1250);
  expect(coverage.mart_yield_curve.identities).toBe(73);
  expect(coverage.mart_treasury_curve_terms.rows).toBe(8750);
  expect(coverage.mart_treasury_curve_terms.days).toBe(1250);
  expect(coverage.mart_rate_futures_daily.rows).toBe(15996);
  expect(coverage.mart_rate_futures_daily.days).toBe(248);
  expect(coverage.mart_rate_futures_daily.identities).toBe(86);
  expect(coverage.mart_rate_futures_curve_terms.rows).toBe(1736);
  expect(coverage.mart_rate_futures_curve_terms.days).toBe(248);
});

test("one cold visit to four bonds on an old day makes at most nine store requests", () => {
  const { oldDay } = coverage.mart_yield_curve;
  expect(measure(`${HEAVY_BOND_ADDRESS}&day=${oldDay}`).requests).toBeLessThanOrEqual(9);
});

for (const source of ["di", "tesouro"]) {
  test(`one cold curve visit with four pinned days makes at most eleven store requests: ${source}`, () => {
    const table = source === "di" ? "mart_rate_futures_daily" : "mart_treasury_curve_terms";
    const { oldDay, pinned } = coverage[table];
    const address = `/renda-fixa/curva?source=${source}&view=many&compare=none&day=${oldDay}&pinned=${pinned.join(",")}`;
    expect(measure(address).requests).toBeLessThanOrEqual(11);
  });
}
