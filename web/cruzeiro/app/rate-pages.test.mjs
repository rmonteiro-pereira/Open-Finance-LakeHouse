import { expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";

const siteDirectory = path.resolve(import.meta.dir, "..");
const rateStyleFiles = ["reference-rate-pages.css", "rate-pages.css"];
const bondStyleFiles = ["reference-bonds-page.css", "bonds-page.css"];
const curveStyleFiles = ["reference-curve-page.css", "curve-page.css"];
const copomStyleFiles = ["reference-copom-page.css", "copom-page.css"];
const readStyles = (name) => readFileSync(path.join(import.meta.dir, name), "utf8").replace(/\/\*[\s\S]*?\*\//g, "");

/** The selectors of a style file, without at-rules and animation steps. A comma inside parentheses does not separate selectors. */
function selectorsOf(styles) {
  const headers = [...styles.matchAll(/([^{};]+)\{/g)].map((match) => match[1].trim());
  return headers.filter((header) => !/^(@|\d+%)/.test(header)).flatMap((header) => header.split(/,(?![^(]*\))/).map((selector) => selector.trim()));
}

function sourceFiles(directory) {
  return readdirSync(path.join(siteDirectory, directory), { recursive: true })
    .filter((name) => /\.tsx?$/.test(name))
    .map((name) => path.join(directory, name));
}

test("every rule is limited to the rate page frame, so no other page changes", () => {
  for (const name of rateStyleFiles) {
    const selectors = selectorsOf(readStyles(name));
    expect(selectors.length).toBeGreaterThan(5);
    for (const selector of selectors) expect(selector).toMatch(/^(:where\(\.curve-screen\)|\.curve-screen)(?![\w-])/);
  }
});

test("every rule of the bonds page is limited to that page", () => {
  for (const name of bondStyleFiles) {
    const selectors = selectorsOf(readStyles(name));
    expect(selectors.length).toBeGreaterThan(1);
    for (const selector of selectors) expect(selector).toMatch(/^(:where\(\.titles-screen\)|(\.curve-screen)?\.titles-screen)(?![\w-])/);
  }
});

test("every rule of the curve page is limited to that page", () => {
  for (const name of curveStyleFiles) {
    const selectors = selectorsOf(readStyles(name));
    expect(selectors.length).toBeGreaterThan(4);
    for (const selector of selectors) expect(selector).toMatch(/^(:where\(\.curve-page\)|\.curve-page)(?![\w-])/);
  }
});

test("every rule of the Copom page is limited to that page", () => {
  for (const name of copomStyleFiles) {
    const selectors = selectorsOf(readStyles(name));
    expect(selectors.length).toBeGreaterThan(4);
    for (const selector of selectors) expect(selector).toMatch(/^(:where\(\.copom-screen\)|(\.curve-screen)?\.copom-screen)(?![\w-])/);
  }
});

test("a page changes only its own credits in the footer, even while Next keeps it hidden in the document", () => {
  const rules = selectorsOf(readStyles("treasury.css")).filter((selector) => selector.includes(":has("));
  expect(rules.length).toBeGreaterThan(3);
  const ownCredits = /^\.ofl:has\((\.curve-page\[[^\]]+\]\) \.curve-credits|\.copom-screen\[[^\]]+\]\) \.copom-credits)(?![\w-])/;
  for (const selector of rules) expect(selector).toMatch(ownCredits);
});

test("every element that the approved styles name by its id is on the pages, so no rule is lost", () => {
  const components = sourceFiles("components").map((name) => readFileSync(path.join(siteDirectory, name), "utf8"));
  const approvedStyles = [rateStyleFiles, bondStyleFiles, curveStyleFiles, copomStyleFiles].map(([name]) => readStyles(name));
  const ids = new Set(approvedStyles.flatMap(selectorsOf).flatMap((selector) => [...selector.matchAll(/#([a-z][\w-]*)/g)].map((match) => match[1])));
  expect(ids.size).toBeGreaterThan(10);
  const lost = [...ids].filter((id) => !components.some((source) => source.includes(`"${id}"`)));
  expect(lost).toEqual([]);
});

test("only the rate page frame uses the class that turns these rules on", () => {
  const users = [...sourceFiles("app"), ...sourceFiles("components")].filter((name) => readFileSync(path.join(siteDirectory, name), "utf8").includes("curve-screen"));
  expect(users).toEqual([path.join("components", "rate-screen.tsx")]);
});

test("the animation name is not used by another style file", () => {
  const others = readdirSync(import.meta.dir).filter((name) => name.endsWith(".css") && !rateStyleFiles.includes(name));
  for (const name of others) expect(readStyles(name)).not.toMatch(/@keyframes\s+loading-pulse\b/);
});

test("colours come from tokens and no text is cut", () => {
  for (const name of [...rateStyleFiles, ...bondStyleFiles, ...curveStyleFiles, ...copomStyleFiles]) {
    const styles = readStyles(name);
    expect(styles).not.toMatch(/:[^;{}]*(#[\da-f]{3,8}\b|\b(rgb|hsl|lab|oklch)a?\()[^;{}]*;/i);
    expect(styles).not.toMatch(/text-overflow|line-clamp|nowrap|overflow:\s*hidden/);
  }
});
