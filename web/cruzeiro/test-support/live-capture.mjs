/* Usage: PLAYWRIGHT_MODULE=... CHROMIUM_BINARY=... bun live-capture.mjs ORIGIN EXPECTED_JSON OUTPUT_DIRECTORY */
import { createRequire } from "node:module";
const loadPackage = createRequire(import.meta.url);
const { chromium } = loadPackage(process.env.PLAYWRIGHT_MODULE || "playwright-core");
import fs from "node:fs";
import path from "node:path";
const [origin, expectedFile, output] = process.argv.slice(2);

function observedValues(text) {
  const decimal = (value) => value.match(/-?\d[\d.]*,\d+/)?.[0];
  const counts = text.tiles[3].note.match(/\d+/g) || [];
  return {
    atual: decimal(text.hero),
    variacao_12m: decimal(text.delta),
    minima: decimal(text.tiles[0].value),
    maxima: decimal(text.tiles[1].value),
    ultima_mudanca: decimal(text.tiles[2].value),
    mudancas: text.tiles[3].value.match(/\d+/)?.[0],
    altas: counts[0],
    quedas: counts[1],
    ipca_12m: decimal(text.tiles[4].value),
    selic_anualizada: decimal(text.tiles[5].value),
  };
}

async function run() {
  fs.mkdirSync(output, { recursive: true });
  const expected = JSON.parse(fs.readFileSync(expectedFile));
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_BINARY, args: ["--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage", "--disable-background-networking"] });
  const checks = [];
  for (const width of [1440, 390]) {
    for (const theme of ["dark", "light"]) {
      const context = await browser.newContext({ viewport: { width, height: 1000 }, colorScheme: theme });
      await context.addInitScript((value) => localStorage.setItem("cruzeiro-theme", value), theme);
      const page = await context.newPage();
      await page.route("**/*", (route) => (/^http:\/\/(localhost|127\.0\.0\.1):/.test(route.request().url()) ? route.continue() : route.abort()));
      for (const series of ["catalog", "selic_meta", "ipca"]) {
        await page.goto(origin + (series === "catalog" ? "/series" : "/series/" + series), { waitUntil: "networkidle" });
        await page.waitForSelector(`.ofl[data-t="${theme}"]`);
        if (await page.getByText("Os dados não puderam ser carregados", { exact: true }).count()) throw Error("Live snapshot did not load");
        await page.evaluate(() => document.fonts.ready);
        await page.waitForTimeout(200);
        await page.addStyleTag({ content: "nextjs-portal { display: none; }" });
        await page.screenshot({ path: path.join(output, `${series}-${width}-${theme}.png`), fullPage: true });
        if (series === "catalog" || width !== 1440 || theme !== "dark") continue;
        const visible = await page.evaluate(() => ({
          hero: document.querySelector(".big").textContent,
          delta: document.querySelector(".delta > span").textContent,
          tiles: [...document.querySelectorAll(".tiles .tile")].map((tile) => ({ value: tile.querySelector("b").textContent, note: tile.lastElementChild.textContent })),
        }));
        const observed = observedValues(visible);
        checks.push(...expected.checks.filter((check) => check.series === series).map((check) => ({ ...check, observed: observed[check.field], passed: observed[check.field] === check.text })));
      }
      await context.close();
    }
  }
  await browser.close();
  fs.writeFileSync(path.join(output, "numbers.json"), JSON.stringify({ snapshot: expected.snapshot, checks }, null, 2));
  console.log(JSON.stringify({ checked: checks.length, passed: checks.filter((check) => check.passed).length }));
  if (checks.some((check) => !check.passed)) process.exitCode = 1;
}
run().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
