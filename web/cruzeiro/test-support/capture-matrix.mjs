/* Usage: PLAYWRIGHT_MODULE=... CHROMIUM_BINARY=... bun capture-matrix.mjs REFERENCE_HTML CANDIDATE_URL OUTPUT_DIRECTORY */
import { createRequire } from "node:module";
const loadPackage = createRequire(import.meta.url);
const { chromium } = loadPackage(process.env.PLAYWRIGHT_MODULE || "playwright-core");
import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";

const [referenceFile, candidateOrigin, outputDirectory, frozenFile] = process.argv.slice(2);
const selectedScreens = process.env.CAPTURE_SCREENS?.split(",");
const tabs = [
  ["historico", "Histórico"],
  ["indicadores", "Indicadores"],
  ["mes-a-mes", "Mês a mês"],
  ["qualidade-e-origem", "Qualidade e origem"],
];
const catalogScenarios = [
  { screen: "series-default", route: "/series", hash: "catalogo", state: {} },
  { screen: "series-filter", route: "/series?family=Inflação", hash: "catalogo", state: { family: "Inflação" } },
  { screen: "series-drawer", route: "/series?selected=ipca", hash: "catalogo", state: { selected: "ipca", mobileDrawer: true } },
  { screen: "series-empty", route: "/series?q=zzzzzz", hash: "catalogo", state: { query: "zzzzzz" } },
  { screen: "series-page2", route: "/series?page=1", hash: "catalogo", state: { pageIndex: 1 } },
];
const scenarios = [
  ...catalogScenarios,
  ...["selic_meta", "ipca"].flatMap((key) => tabs.map(([tab, label]) => ({ screen: `${key}-${tab}`, route: `/series/${key}?tab=${tab}`, hash: `serie:${key}`, state: { tab: label } }))),
];

async function overflow(page) {
  return page.evaluate(() =>
    [...document.querySelectorAll(".ofl *")].flatMap((element) => {
      if (!(element instanceof HTMLElement) || !element.clientWidth || !element.clientHeight || !element.getClientRects().length) return [];
      const textNodes = [...element.childNodes].filter((child) => child.nodeType === Node.TEXT_NODE && child.textContent.trim());
      if (!textNodes.length || (element.scrollWidth <= element.clientWidth && element.scrollHeight <= element.clientHeight)) return [];
      const style = getComputedStyle(element);
      const box = element.getBoundingClientRect();
      let inkOutside = false;
      for (const node of textNodes) {
        const range = document.createRange();
        range.selectNodeContents(node);
        const ink = range.getBoundingClientRect();
        if (ink.left < box.left - 1 || ink.right > box.right + 1 || ink.top < box.top - 1 || ink.bottom > box.bottom + 1) inkOutside = true;
      }
      const clips = inkOutside && [style.overflowX, style.overflowY].some((value) => ["hidden", "clip", "auto", "scroll"].includes(value));
      return [
        {
          element: element.tagName + "." + element.className,
          text: textNodes
            .map((node) => node.textContent)
            .join("")
            .trim(),
          width: element.scrollWidth > element.clientWidth,
          height: element.scrollHeight > element.clientHeight,
          inkOutside,
          clips,
        },
      ];
    }),
  );
}

async function capture() {
  fs.mkdirSync(outputDirectory, { recursive: true });
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_BINARY, args: ["--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage", "--disable-background-networking"] });
  const recordsFile = path.join(outputDirectory, "captures.json");
  const records = fs.existsSync(recordsFile) ? JSON.parse(fs.readFileSync(recordsFile)) : [];
  for (const width of [1440, 390, 768]) {
    for (const theme of ["dark", "light"]) {
      const context = await browser.newContext({ viewport: { width, height: 1000 }, colorScheme: theme, deviceScaleFactor: 1 });
      await context.addInitScript((chosen) => localStorage.setItem("cruzeiro-theme", chosen), theme);
      const page = await context.newPage();
      await page.route("**/*", (route) => (/^(file:|http:\/\/(localhost|127\.0\.0\.1):)/.test(route.request().url()) ? route.continue() : route.abort()));
      for (const scenario of scenarios.filter((entry) => !selectedScreens || selectedScreens.includes(entry.screen))) {
        const name = `${scenario.screen}-${width}-${theme}`;
        const directory = path.join(outputDirectory, name);
        fs.mkdirSync(directory, { recursive: true });
        for (const [file, imageName] of [
          [referenceFile, "reference.png"],
          [frozenFile, "frozen.png"],
        ]) {
          if (!file || width === 768 || fs.existsSync(path.join(directory, imageName))) continue;
          await page.goto("about:blank");
          await page.goto(pathToFileURL(path.resolve(file)).href + "#" + scenario.hash);
          await page.evaluate(
            ({ theme, changes }) => {
              Object.assign(state, changes, { theme });
              render();
            },
            { theme, changes: scenario.state },
          );
          await page.evaluate(() => document.fonts.ready);
          await page.screenshot({ path: path.join(directory, imageName), fullPage: true });
        }
        await page.goto(candidateOrigin + scenario.route, { waitUntil: "networkidle" });
        await page.waitForSelector(`.ofl[data-t="${theme}"]`);
        if (await page.getByText("Os dados não puderam ser carregados", { exact: true }).count()) throw new Error("Candidate snapshot failed: " + scenario.screen);
        await page.evaluate(() => document.fonts.ready);
        await page.waitForTimeout(200);
        await page.addStyleTag({ content: "nextjs-portal { display: none; }" });
        if (width !== 768) await page.screenshot({ path: path.join(directory, "candidate.png"), fullPage: true });
        const findings = await overflow(page);
        const existing = records.findIndex((record) => record.directory === name);
        if (existing !== -1) records.splice(existing, 1);
        records.push({ screen: scenario.screen, width, theme, directory: name, overflow: findings });
        fs.writeFileSync(path.join(outputDirectory, "captures.json"), JSON.stringify(records, null, 2));
        console.log(name);
      }
      await context.close();
    }
  }
  await browser.close();
}

capture().catch((error) => {
  console.error(error);
  process.exit(1);
});
