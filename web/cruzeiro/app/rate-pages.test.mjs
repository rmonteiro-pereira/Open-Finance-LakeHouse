import { expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { COPOM_VIEW_OPTIONS } from "../components/copom-controls";
import { Shell } from "../components/shell";
import { CopomSourceCredits, CurveSourceCredits } from "../components/treasury-source";
import { renderAtAddress } from "../test-support/browser-address.mjs";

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
  const ownCredits = /^\.ofl:has\((\.curve-page(\[[^\]]+\])+\) \.curve-credits|\.copom-screen(\[[^\]]+\])+\) \.copom-credits)(?![\w-])/;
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

test("the two views of the Copom page share a row on a phone 390 px wide, with the approved padding", () => {
  // Widths in Manrope 600, without the spaces and in font sizes, and the width of its space, read from the font file.
  const letters = { "Focus e DI, um dia": 7.612, "Uma previsão, várias datas": 12.055 };
  const space = 0.2;
  const fontSize = 13;
  const [, padding] = /\.curve-screen \.options button \{[^}]*padding: \d+px (\d+)px;/.exec(readStyles("reference-rate-pages.css"));
  expect(readStyles("copom-page.css")).not.toContain("#copom-views button");
  const [, gap] = /\.curve-screen \.options \{[^}]*gap: (\d+)px;/.exec(readStyles("reference-rate-pages.css"));
  const widths = COPOM_VIEW_OPTIONS.map(([, name]) => (letters[name] + (name.split(" ").length - 1) * space) * fontSize + 2 * Number(padding));
  // The row is as wide as the screen less the margins of the page, the card and the row itself.
  expect(widths[0] + widths[1] + Number(gap)).toBeCloseTo(315.9, 1);
  expect(widths[0] + widths[1] + Number(gap)).toBeLessThan(320);
  for (const file of ["copom-controls.tsx", "copom-loading.tsx"]) expect(readFileSync(path.join(siteDirectory, "components", file), "utf8")).toContain('id="copom-views"');
});

/** The options of each local font of the layout, as they are written there. */
function layoutFonts() {
  const layout = readFileSync(path.join(import.meta.dir, "layout.tsx"), "utf8");
  return Object.fromEntries([...layout.matchAll(/const (\w+) = localFont\(\{([\s\S]*?)\n\}\);/g)].map(([, name, options]) => [name, options]));
}

test("the space of Manrope comes from the font file that every page already has", () => {
  const { manrope, manropeSpace, geistMono } = layoutFonts();
  // These options are in the name of the file that the build emits. One that differs would be a second download.
  for (const option of ["src", "preload", "adjustFontFallback"]) {
    const written = (options) => new RegExp(`^  ${option}: (.*),$`, "m").exec(options)?.[1];
    expect(written(manropeSpace)).toBe(written(manrope));
  }
  expect(manrope).toContain('value: "U+0000-001F, U+0021-009F, U+00A1-10FFFF"');
  expect(manropeSpace).toContain('value: "U+0020, U+00A0"');
  // Geist Mono has its own space on every page, as in the approved ones.
  expect(geistMono).not.toContain("unicode-range");
});

test("only the interest rate pages and their footer use the space of Manrope", () => {
  const users = readdirSync(import.meta.dir)
    .filter((name) => name.endsWith(".css"))
    .flatMap((name) => [...readStyles(name).matchAll(/([^{};]+)\{[^{}]*var\(--font-sans-with-space\)/g)].map(([, selector]) => selector.trim()));
  expect(users.sort()).toEqual([".curve-screen", ".site-footer[data-rate-page]"]);
  const hasMark = (path) => renderAtAddress(createElement(Shell, { items: [] }), { path }).includes('data-rate-page="true"');
  for (const page of ["curva", "copom", "titulos"]) expect(hasMark(`/renda-fixa/${page}`)).toBe(true);
  for (const other of ["/", "/renda-fixa", "/renda-fixa/LTN%3A2032-01-01", "/creditos"]) expect(hasMark(other)).toBe(false);
});

/**
 * The lines of a footer that are shown while the document holds these pages, each given by its attributes.
 * The rules stand in the order of their weight, so the last one that applies wins.
 */
function creditsShown(footer, names, pages) {
  const shown = Object.fromEntries(names.map((name) => [name, {}]));
  const rules = [...readStyles("treasury.css").matchAll(/([^{}]+)\{([^{}]*)\}/g)].filter(([, header]) => header.includes(`.${footer}`));
  for (const [, header, body] of rules) {
    const declarations = Object.fromEntries([...body.matchAll(/([a-z]+): ([a-z]+);/g)].map(([, property, value]) => [property, value]));
    for (const selector of header.split(/,(?![^(]*\))/)) {
      const conditions = selector.match(/\[[^\]]+\]/g) ?? [];
      if (conditions.length && !pages.some((page) => conditions.every((condition) => page.includes(condition)))) continue;
      for (const name of names) if (selector.includes(`.${name}`)) Object.assign(shown[name], declarations);
    }
  }
  return names.filter((name) => shown[name].display !== "none" && shown[name].visibility !== "hidden");
}

test("the footer credits B3 whenever the curve page shows its futures", () => {
  const shownWith = (...pages) => creditsShown("curve-credits", ["futures-source", "treasury-source"], pages);
  const [futures, treasury] = ['[data-source="di"][aria-busy="false"]', '[data-source="tesouro"][aria-busy="false"]'];
  const loading = '[data-source="di"][aria-busy="true"]';
  expect(shownWith(futures)).toEqual(["futures-source"]);
  expect(shownWith(treasury)).toEqual(["treasury-source"]);
  expect(shownWith(loading)).toEqual([]);
  expect(shownWith()).toEqual(["futures-source", "treasury-source"]);
  // With an older copy of the page in the document, neither source loses its credit.
  expect(shownWith(loading, futures)).toEqual(["futures-source"]);
  expect(shownWith(loading, treasury)).toEqual(["treasury-source"]);
  expect(shownWith(futures, treasury)).toEqual(["futures-source", "treasury-source"]);
  expect(renderToStaticMarkup(createElement(CurveSourceCredits))).toContain('<p class="meta futures-source">Fonte: B3, uso não comercial · Selic: Banco Central</p>');
});

test("the footer credits B3 whenever the Copom page shows its data", () => {
  const shownWith = (...pages) => creditsShown("copom-credits", ["b3-credit", "open-credit"], pages);
  const [withB3, focusOnly, loading] = ['[data-source="b3"][aria-busy="false"]', '[data-source="focus"][aria-busy="false"]', '[aria-busy="true"]'];
  expect(shownWith(withB3)).toEqual(["b3-credit"]);
  expect(shownWith(focusOnly)).toEqual(["open-credit"]);
  expect(shownWith(loading)).toEqual([]);
  // A page that says nothing gets the whole credit.
  expect(shownWith()).toEqual(["b3-credit"]);
  // Next keeps a page that was left in the document, so an older copy may say something else.
  for (const older of [focusOnly, loading]) expect(shownWith(older, withB3)).toEqual(["b3-credit"]);

  const credits = renderToStaticMarkup(createElement(CopomSourceCredits));
  expect(credits).toContain('<p class="meta b3-credit">Fontes: Banco Central (Selic e Focus) · B3 (DI e opções), uso não comercial</p>');
  expect(credits).toContain('<p class="meta open-credit">Fonte: Banco Central (Selic e Focus)</p>');
});

test("the footer has the credits of the curve and Copom pages at the address where each one opens", () => {
  const shell = readFileSync(path.join(siteDirectory, "components", "shell.tsx"), "utf8");
  for (const [page, credits] of [
    ["CurvePage", "CurveSourceCredits"],
    ["CopomPage", "CopomSourceCredits"],
  ]) {
    const routes = sourceFiles("app").filter((name) => name.endsWith("page.tsx") && readFileSync(path.join(siteDirectory, name), "utf8").includes(`<${page} `));
    expect(routes.length).toBeGreaterThan(0);
    for (const route of routes) expect(shell).toContain(`"/${path.relative("app", path.dirname(route))}": ${credits}`);
  }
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
