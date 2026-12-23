import { expect, test } from "bun:test";
import { fileURLToPath } from "node:url";

function runCase(name) {
  const script = fileURLToPath(new URL(`../test-support/${name}`, import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
}

test("the curve page covers every state of the approved design", () => runCase("curve-route-case.mjs"));

test("the curve readers ask only for the tables that the site may show", () => runCase("curve-reader-case.mjs"));
