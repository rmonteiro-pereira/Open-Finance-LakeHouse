import { expect, test } from "bun:test";
import { mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

function runCase(name) {
  const script = fileURLToPath(new URL(`../test-support/${name}`, import.meta.url));
  const result = Bun.spawnSync([process.execPath, script], { stdout: "pipe", stderr: "pipe" });
  expect(result.stderr.toString()).toBe("");
  expect(result.exitCode).toBe(0);
}

test("the curve page covers every state of the approved design", () => runCase("curve-route-case.mjs"));

test("the curve readers ask only for the tables that the site may show", () => runCase("curve-reader-case.mjs"));

test("a new release is read before its first visitors, once and one read at a time", () => runCase("curve-preparation-case.mjs"));

test("the script that compares with the approved page refuses to write the rows of B3 inside any git repository", () => {
  const script = fileURLToPath(new URL("../test-support/curve-fixture.mjs", import.meta.url));
  const folder = mkdtempSync(path.join(tmpdir(), "curve-fixture-"));
  // Bun prints the lines around an error too, and they have the same words. Only the error itself starts this way.
  const refusal = "error: The rows of B3 must not be written inside a git repository.";
  const messageOf = (destination) => Bun.spawnSync([process.execPath, script, "no-page.html", destination, "di"], { stdout: "pipe", stderr: "pipe" }).stderr.toString();
  try {
    // Outside a repository the script goes on to read the page, which does not exist here.
    expect(messageOf(path.join(folder, "answers.json"))).toContain("no-page.html");
    expect(messageOf(path.join(folder, "answers.json"))).not.toContain(refusal);
    // A worktree has a file with this name.
    writeFileSync(path.join(folder, ".git"), "gitdir: elsewhere");
    expect(messageOf(path.join(folder, "answers.json"))).toContain(refusal);
    expect(messageOf(fileURLToPath(new URL("./answers.json", import.meta.url)))).toContain(refusal);
    expect(readdirSync(folder)).toEqual([".git"]);
  } finally {
    rmSync(folder, { recursive: true });
  }
});
