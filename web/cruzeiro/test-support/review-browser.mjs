/* Usage: bun review-browser.mjs ORIGIN OUTPUT_DIRECTORY [--resume]. Requires Playwright and Chromium. */
import { createRequire } from "node:module";
import fs from "node:fs";
import path from "node:path";
import { reviewOverlays } from "./review-overlays.mjs";
const require = createRequire(import.meta.url);
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright-core");
const [origin, output] = process.argv.slice(2);
const results = [];
function check(name, condition) {
  results.push({ name, passed: Boolean(condition) });
  if (!condition) throw new Error(name);
}
const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_BINARY, args: ["--no-sandbox"] });
const page = await browser.newPage({ viewport: { width: 1440, height: 1000 } });
await page.route("**/*", (route) => (/^http:\/\/(localhost|127\.0\.0\.1):/.test(route.request().url()) ? route.continue() : route.abort()));
async function open(route) {
  await page.goto(origin + route, { waitUntil: "networkidle" });
}
try {
  await open("/series?marked=cdi,ipca&frequency=constructor&columns=value&columns=value&columns=source&size=5&page=1.5");
  check("inherited filters render and duplicate columns are bounded", (await page.locator(".catalog-table th").count()) === 4);
  check("fractional pages start at the first row and disable previous", await page.locator('[data-action="previous"]').isDisabled());
  check("disabled pagination uses the approved dashed border", (await page.locator('[data-action="previous"]').evaluate((element) => getComputedStyle(element).borderStyle)) === "dashed");
  await page.locator('[data-mark="selic_meta"]').click();
  await page.waitForURL(/marked=ipca%2Cselic_meta/);
  check("marking a public row never restores a withheld key", !new URL(page.url()).searchParams.get("marked").includes("cdi"));
  await page.locator('[data-pick="over"]').first().click();
  await page.waitForURL(/selected=over/);
  check("column arrays survive row selection", new URL(page.url()).searchParams.getAll("columns").join(",") === "source,value");
  await open("/series?size=5&page=999");
  check("last page disables next", await page.locator('[data-action="next"]').isDisabled());
  await open("/series?size=todas&selected=none");
  const indexValue = await page
    .locator("tr")
    .filter({ has: page.locator('[data-pick="ibc_br"]') })
    .locator(".column-value")
    .evaluate((cell) => {
      const unit = cell.querySelector("small");
      const value = [...cell.childNodes].find((node) => node.nodeType === Node.TEXT_NODE && node.textContent.trim());
      if (!unit || !value) return false;
      const range = document.createRange();
      range.selectNodeContents(value);
      return unit.textContent === "índice" && unit.getBoundingClientRect().top >= range.getBoundingClientRect().bottom;
    });
  check("index catalog value places the unit on its own line", indexValue);
  await open("/comparar");
  await page.locator('[data-focus="eur_brl"]').click();
  await page.waitForURL(/highlight=eur_brl/);
  await page.reload({ waitUntil: "networkidle" });
  check("highlight survives reload with four series", (await page.locator(".pick").count()) === 4 && (await page.locator('[data-focus="eur_brl"]').getAttribute("aria-pressed")) === "true");
  const strokes = await page.locator('[data-chart="comparison"] path.ln').evaluateAll((elements) => elements.map((element) => element.getAttribute("stroke")));
  check(
    "highlight accents one line and greys the other three",
    strokes.filter((value) => value === "var(--d-c2)").length === 1 && strokes.filter((value) => value === "var(--d-neutral)").length === 3,
  );
  await page.setViewportSize({ width: 390, height: 1000 });
  await open("/comparar");
  const riskLayout = await page.locator('[data-chart="risk"]').evaluate((plot) => {
    const labels = [...plot.querySelectorAll("text")];
    const dollar = labels.find((label) => label.textContent === "Dólar").getBoundingClientRect();
    const euro = labels.find((label) => label.textContent === "Euro").getBoundingClientRect();
    const separated = dollar.right + 2 <= euro.left || euro.right + 2 <= dollar.left || dollar.bottom + 2 <= euro.top || euro.bottom + 2 <= dollar.top;
    const ticks = labels.filter((label) => label.getAttribute("y") === "278").map((label) => label.getBoundingClientRect());
    return { separated, spaced: ticks.every((box, index) => !index || box.left >= ticks[index - 1].right + 2) };
  });
  check("phone scatter separates Dollar and Euro labels", riskLayout.separated);
  check("phone scatter ticks leave space between numbers", riskLayout.spaced);
  for (const tab of ["api", "mcp"]) {
    await open(`/conectar?tab=${tab}`);
    check(`${tab} highlights Menu on phone`, (await page.locator(".tabbar [data-on]").innerText()).includes("Menu"));
  }
  await page.close();
  check("open controls matrix", await reviewOverlays(browser, origin, output, process.argv.includes("--resume")));
} finally {
  fs.mkdirSync(output, { recursive: true });
  fs.writeFileSync(path.join(output, "review-browser.json"), JSON.stringify(results, null, 2));
  await browser.close();
}
console.log(JSON.stringify({ passed: results.filter((item) => item.passed).length, total: results.length }));
