import { expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";

const IMPORT_PATTERN = /from\s+"(\.{1,2}\/[^"]+)"/g;
const SOURCE_EXTENSIONS = [".tsx", ".ts"];

function resolveSource(importer, specifier) {
  const base = path.resolve(path.dirname(importer), specifier);
  return SOURCE_EXTENSIONS.map((extension) => base + extension).find(existsSync);
}

/** Every server-side file a module pulls in. A file that starts with "use client" is not followed: it runs in the browser, where the session belongs. */
function serverSideFiles(entry, seen = new Set()) {
  if (seen.has(entry)) return seen;
  const source = readFileSync(entry, "utf8");
  if (/^\s*"use client"/.test(source)) return seen;
  seen.add(entry);
  for (const match of source.matchAll(IMPORT_PATTERN)) {
    const imported = resolveSource(entry, match[1]);
    if (imported) serverSideFiles(imported, seen);
  }
  return seen;
}

const VISITOR_READS = [/next\/headers/, /\bcookies\s*\(/, /\bheaders\s*\(/, /use-session/, /\buseSession\b/];

for (const view of ["cached-series-view.tsx", "cached-catalog.tsx"]) {
  test(`${view} reads nothing about the visitor on the server, so its cached output is the same for everyone`, () => {
    const files = serverSideFiles(path.resolve(import.meta.dir, view));
    expect(files.size).toBeGreaterThan(3);
    for (const file of files) {
      const source = readFileSync(file, "utf8");
      for (const pattern of VISITOR_READS) expect(`${path.basename(file)} ${pattern.test(source)}`).toBe(`${path.basename(file)} false`);
    }
  });
}

test("the Parquet writer belongs only to test support", async () => {
  const web = path.resolve(import.meta.dir, "../..");
  const glob = new Bun.Glob("**/*.{ts,tsx,mjs,js}");
  for (const folder of ["server", "cruzeiro/app", "cruzeiro/components", "cruzeiro/domain"]) {
    for await (const relative of glob.scan(path.join(web, folder))) {
      if (relative.endsWith(".test.mjs")) continue;
      const source = readFileSync(path.join(web, folder, relative), "utf8");
      expect(source).not.toContain("hyparquet-writer");
      expect(source).not.toContain("rate-weight-release");
    }
  }
});

test("the browser code of the interest rate pages does not bring the validation library", async () => {
  const entrypoints = ["bonds-market", "bond-history-charts", "copom-main", "curve-market", "histories-row", "meeting-history-card", "selic-path-card", "slope-row"];
  const build = await Bun.build({ entrypoints: entrypoints.map((name) => path.join(import.meta.dir, `${name}.tsx`)), target: "browser", packages: "external" });
  expect(build.success).toBe(true);
  for (const output of build.outputs) expect(await output.text()).not.toMatch(/from\s*"zod"/);
});
