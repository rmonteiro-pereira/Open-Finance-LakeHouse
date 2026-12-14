import { expect, test } from "bun:test";
import { fileURLToPath } from "node:url";

test("unrelated failing marts are never fetched and real interest is optional", () => {
  // The dashboard tests replace the shared reader module in their process.
  const script = fileURLToPath(new URL("../test-support/snapshot-reader-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});
