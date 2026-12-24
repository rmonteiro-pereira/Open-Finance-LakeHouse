import { expect, test } from "bun:test";
import { fileURLToPath } from "node:url";

test("a chart whose reserved height changes frees its box at once and is drawn again before the browser paints", () => {
  const script = fileURLToPath(new URL("../test-support/chart-plot-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});
