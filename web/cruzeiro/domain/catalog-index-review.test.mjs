import { expect, test } from "bun:test";
import { fileURLToPath } from "node:url";

test("the layout reader fetches only the catalog files and never parses a parquet file", () => {
  // The reader module is replaced by other tests in this process, so the case runs in its own.
  const script = fileURLToPath(new URL("../test-support/catalog-index-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});
