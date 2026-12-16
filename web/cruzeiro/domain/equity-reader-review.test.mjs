import { expect, test } from "bun:test";
import { fileURLToPath } from "node:url";

test("only the non-commercial site slice is read, and only its seven columns", () => {
  // The reader module is replaced by other tests in this process, so the case runs in its own.
  const script = fileURLToPath(new URL("../test-support/equity-reader-case.mjs", import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
});
