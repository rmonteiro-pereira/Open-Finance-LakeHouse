import { expect, test } from "bun:test";
import { fileURLToPath } from "node:url";

function runCase(name) {
  const script = fileURLToPath(new URL(`../test-support/${name}`, import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
}

test("the Copom page covers every state of the approved design", () => runCase("copom-route-case.mjs"));

test("the Copom readers ask only for the tables that the site may show, and keep what can be read", () => runCase("copom-reader-case.mjs"));

test("a new release is read before its first visitors, once and one request at a time", () => runCase("copom-preparation-case.mjs"));
