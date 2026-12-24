import { expect, test } from "bun:test";
import { fileURLToPath } from "node:url";

test("a loading page is drawn for a request, with the day of that request and never the day of the build", () => {
  const script = fileURLToPath(new URL("../test-support/loading-day-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});
