import { execFileSync } from "node:child_process";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { expect, test } from "bun:test";

const origin = process.env.CRUZEIRO_BROWSER_ORIGIN;
const directory = fileURLToPath(new URL(".", import.meta.url));
const routes = ["/", "/series", "/series/ipca", "/acoes", "/acoes/petr4", "/renda-fixa", "/comparar", "/renda-fixa/NTN-B%3A2035-05-15"];
const widths = [390, 1440];
// The original fonts already used the system fallback for these UI markers.
const systemMarkers = { Manrope: "▲▼✓", GeistMono: "✓" };

function readCharmaps() {
  const python = `
import json
from fontTools.ttLib import TTFont
fonts = {}
for name in ("Manrope", "GeistMono"):
    with TTFont(name + ".woff2") as font:
        fonts[name] = "".join(chr(codepoint) for codepoint in font.getBestCmap())
print(json.dumps(fonts))
`;
  return JSON.parse(execFileSync(process.env.PYTHON || "python3", ["-c", python], { cwd: directory, encoding: "utf8" }));
}

function renderedCharacters() {
  const fonts = { Manrope: new Set(), GeistMono: new Set() };
  const firstFamily = (variable) => getComputedStyle(document.documentElement).getPropertyValue(variable).trim().split(",")[0].replace(/["']/g, "");
  const mono = firstFamily("--font-geist-mono");
  // The interest rate pages name first the Manrope that has only the space.
  const sans = [firstFamily("--font-manrope"), firstFamily("--font-manrope-space")];

  function add(text, style) {
    const face = style.fontFamily.split(",")[0].replace(/["']/g, "");
    if (!sans.includes(face) && face !== mono) return;
    if (style.visibility !== "visible") return;
    if (style.textTransform === "uppercase") text = text.toLocaleUpperCase(document.documentElement.lang);
    if (style.textTransform === "lowercase") text = text.toLocaleLowerCase(document.documentElement.lang);
    const characters = fonts[face === mono ? "GeistMono" : "Manrope"];
    for (const character of text) {
      // Control characters can determine wrapping without drawing a glyph.
      if (!/[\p{Cc}\p{Cf}]/u.test(character)) characters.add(character);
    }
  }

  function collectTextNodes() {
    const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
    const range = document.createRange();
    for (let node = walker.nextNode(); node; node = walker.nextNode()) {
      if (node.parentElement.closest("script, style, noscript, title, desc, textarea")) continue;
      range.selectNodeContents(node);
      if (range.getClientRects().length) add(node.textContent, getComputedStyle(node.parentElement));
    }
  }

  function collectControlAndGeneratedText() {
    for (const element of document.querySelectorAll("body *")) {
      if (!element.getClientRects().length) continue;
      if (element.matches("input, textarea")) {
        if (element.value) add(element.value, getComputedStyle(element));
        else add(element.placeholder, getComputedStyle(element, "::placeholder"));
      }
      for (const pseudo of ["::before", "::after"]) {
        const style = getComputedStyle(element, pseudo);
        const literal = style.content.match(/^"(.*)"$/u);
        if (literal) add(literal[1], style);
      }
    }
  }
  collectTextNodes();
  collectControlAndGeneratedText();
  return Object.fromEntries(Object.entries(fonts).map(([name, characters]) => [name, [...characters].join("")]));
}

async function checkRoutes(page, charmaps, width, missing) {
  const localOrigin = new URL(origin).origin;
  await page.route("**/*", (route) => (new URL(route.request().url()).origin === localOrigin ? route.continue() : route.abort()));
  for (const path of routes) {
    const response = await page.goto(origin + path, { waitUntil: "networkidle" });
    expect(response?.status()).toBe(200);
    await page.evaluate(() => document.fonts.ready);
    const preloads = await page.locator('link[rel="preload"][as="font"]').evaluateAll((links) => links.map((link) => link.href));
    expect(preloads).toEqual([expect.stringMatching(/\/Manrope[.-][\w.-]+\.woff2$/)]);
    const usage = await page.evaluate(renderedCharacters);
    for (const [name, characters] of Object.entries(usage)) {
      expect(characters.length).toBeGreaterThan(0);
      for (const character of characters) {
        if (charmaps[name].includes(character) || systemMarkers[name].includes(character)) continue;
        missing.push({ path, width, name, character });
      }
    }
  }
}

test.skipIf(!origin)(
  "the eight public routes keep their rendered characters in the font subsets",
  async () => {
    const require = createRequire(import.meta.url);
    const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright-core");
    const charmaps = readCharmaps();
    for (const map of Object.values(charmaps)) {
      for (const character of "R$%·–—←↑→↓≤≥0123456789") expect(map).toContain(character);
    }

    const missing = [];
    const browser = await chromium.launch({
      executablePath: process.env.CHROMIUM_BINARY,
      args: ["--no-sandbox", "--disable-dev-shm-usage", "--disable-background-networking"],
    });
    try {
      for (const width of widths) {
        const context = await browser.newContext({ viewport: { width, height: width === 390 ? 844 : 900 } });
        const page = await context.newPage();
        await checkRoutes(page, charmaps, width, missing);
        await context.close();
      }
    } finally {
      await browser.close();
    }
    expect(missing).toEqual([]);
  },
  90_000,
);
