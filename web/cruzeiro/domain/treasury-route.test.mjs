import { expect, test } from "bun:test";
import { fileURLToPath } from "node:url";

test("public treasury routes contain only Tesouro data and retain matured detail addresses", () => {
  const script = fileURLToPath(new URL("../test-support/treasury-route-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});

test("the raw reader requests only the two authorised tables and their explicit columns", () => {
  const script = fileURLToPath(new URL("../test-support/treasury-reader-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});

test("disjoint retail-flow dates stay visible and stale flow-only releases are labelled", () => {
  const script = fileURLToPath(new URL("../test-support/treasury-flow-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});

test("the cached list summary never reads or contains bond histories", () => {
  const script = fileURLToPath(new URL("../test-support/treasury-summary-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});

test("treasury reads old layouts through HTTP ranges and falls back when ranges are unsupported", () => {
  const script = fileURLToPath(new URL("../test-support/treasury-range-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});

test("the reader of a day asks for its two tables alone, and an older release has only the quotes", () => {
  const script = fileURLToPath(new URL("../test-support/bonds-reader-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});

test("one day costs the footer and the row groups that hold it", () => {
  const script = fileURLToPath(new URL("../test-support/bonds-range-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});

test("the bonds page covers every state of the approved design", () => {
  const script = fileURLToPath(new URL("../test-support/bonds-route-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});

test("a day or a history that cannot be read is logged and does not take the bonds page down", () => {
  const script = fileURLToPath(new URL("../test-support/bonds-failure-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});
