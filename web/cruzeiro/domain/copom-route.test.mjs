import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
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

test("the script that compares with the approved page refuses to write the rows of B3 inside a git repository", () => {
  const script = fileURLToPath(new URL("../test-support/copom-fixture.mjs", import.meta.url));
  const folder = mkdtempSync(path.join(tmpdir(), "copom-fixture-"));
  const messageOf = (destination) => Bun.spawnSync([process.execPath, script, "no-page.html", destination, "approved"], { stdout: "pipe", stderr: "pipe" }).stderr.toString();
  try {
    expect(messageOf(fileURLToPath(new URL("./answers.json", import.meta.url)))).toContain("must not be written inside a git repository");
    // Outside a repository the script goes on to read the page, which does not exist here.
    expect(messageOf(path.join(folder, "answers.json"))).toContain("no-page.html");
  } finally {
    rmSync(folder, { recursive: true });
  }
});
