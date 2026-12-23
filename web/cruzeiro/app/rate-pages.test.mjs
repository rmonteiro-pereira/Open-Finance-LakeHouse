import { expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { COPOM_VIEW_OPTIONS } from "../components/copom-controls";
import { CopomSourceCredits } from "../components/treasury-source";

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

test("the two views of the Copom page share a row on a phone 390 px wide", () => {
  // Widths in Manrope 600, without the spaces and in font sizes, read from the font file.
  const letters = { "Focus e DI, um dia": 7.612, "Uma previsão, várias datas": 12.055 };
  // The widest space among the system fonts measured. Those of Arial (0.278) and Roboto (0.248) are narrower.
  const widestSpace = 0.3;
  const fontSize = 13;
  const [, padding] = /@media \(max-width: 600px\) \{\s*\.copom-screen #copom-views button \{\s*padding-inline: (\d+)px;/.exec(readStyles("copom-page.css"));
  const [, gap] = /\.curve-screen \.options \{[^}]*gap: (\d+)px;/.exec(readStyles("reference-rate-pages.css"));
  const widths = COPOM_VIEW_OPTIONS.map(([, name]) => (letters[name] + (name.split(" ").length - 1) * widestSpace) * fontSize + 2 * Number(padding));
  // The row is as wide as the screen less the margins of the page, the card and the row itself.
  expect(widths[0] + widths[1] + Number(gap)).toBeLessThan(320);
  for (const file of ["copom-controls.tsx", "copom-loading.tsx"]) expect(readFileSync(path.join(siteDirectory, "components", file), "utf8")).toContain('id="copom-views"');
});

/** The credits that the footer of the Copom page shows while the document holds these pages. Every rule with a condition has the same weight, so the last one wins. */
function creditsShown(pages) {
  const shown = { "b3-credit": {}, "open-credit": {} };
  const rules = [...readStyles("treasury.css").matchAll(/([^{}]+)\{([^{}]*)\}/g)].filter(([, header]) => header.includes(".copom-credits"));
  for (const [, header, body] of rules) {
    const declarations = Object.fromEntries([...body.matchAll(/([a-z]+): ([a-z]+);/g)].map(([, property, value]) => [property, value]));
    for (const selector of header.split(/,(?![^(]*\))/)) {
      const condition = /:has\((\.copom-screen\[[^\]]+\])\)/.exec(selector)?.[1];
      if (condition && !pages.includes(condition)) continue;
      for (const name of Object.keys(shown)) if (selector.includes(`.${name}`)) Object.assign(shown[name], declarations);
    }
  }
  return Object.keys(shown).filter((name) => shown[name].display !== "none" && shown[name].visibility !== "hidden");
}

test("the footer credits B3 whenever the Copom page shows its data", () => {
  const [withB3, focusOnly, loading] = ['.copom-screen[data-source="b3"]', '.copom-screen[data-source="focus"]', '.copom-screen[aria-busy="true"]'];
  expect(creditsShown([withB3])).toEqual(["b3-credit"]);
  expect(creditsShown([focusOnly])).toEqual(["open-credit"]);
  expect(creditsShown([loading])).toEqual([]);
  // A page that says nothing gets the whole credit, and so does a visit from another tab before the page arrives.
  expect(creditsShown([])).toEqual(["b3-credit"]);
  // Next keeps a page that was left in the document, so an older copy may say something else.
  for (const older of [focusOnly, loading]) expect(creditsShown([older, withB3])).toEqual(["b3-credit"]);

  const credits = renderToStaticMarkup(createElement(CopomSourceCredits));
  expect(credits).toContain('<p class="meta b3-credit">Fontes: Banco Central (Selic e Focus) · B3 (DI e opções), uso não comercial</p>');
  expect(credits).toContain('<p class="meta open-credit">Fonte: Banco Central (Selic e Focus)</p>');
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
