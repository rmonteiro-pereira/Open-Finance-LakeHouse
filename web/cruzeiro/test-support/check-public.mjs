/* Usage: PLAYWRIGHT_MODULE=... CHROMIUM_BINARY=... bun check-public.mjs ORIGIN OUTPUT_DIRECTORY [EXPECTED_JSON] */
import { createRequire } from "node:module";
import fs from "node:fs";
import path from "node:path";
const loadPackage = createRequire(import.meta.url);
const { chromium } = loadPackage(process.env.PLAYWRIGHT_MODULE || "playwright-core");
const [origin, output, expectedFile] = process.argv.slice(2);
const routes = [
  ["entrada", "/"],
  ["painel", "/painel"],
  ["comparar", "/comparar"],
  ["comparar-eur-brl", "/comparar?selected=eur_brl,usd_brl"],
  ["api", "/conectar"],
  ["mcp", "/conectar?tab=mcp"],
  ["series", "/series?selected=none"],
  ["selic", "/series/selic_meta"],
];

async function textOverflow(page) {
  return page.evaluate(() => {
    const findings = [];
    for (const element of document.querySelectorAll(".ofl *")) {
      if (!element.getClientRects().length || getComputedStyle(element).visibility === "hidden") continue;
      for (const child of element.childNodes) {
        if (child.nodeType !== Node.TEXT_NODE || !child.textContent.trim()) continue;
        const range = document.createRange();
        range.selectNodeContents(child);
        for (const ink of range.getClientRects()) {
          let ancestor = element;
          while (ancestor && ancestor !== document.body) {
            const style = getComputedStyle(ancestor);
            const box = ancestor.getBoundingClientRect();
            if (["hidden", "clip", "auto", "scroll"].includes(style.overflowX) && (ink.left < box.left - 1 || ink.right > box.right + 1))
              findings.push({ text: child.textContent, ancestor: ancestor.className, axis: "x" });
            if (["hidden", "clip", "auto", "scroll"].includes(style.overflowY) && (ink.top < box.top - 1 || ink.bottom > box.bottom + 1))
              findings.push({ text: child.textContent, ancestor: ancestor.className, axis: "y" });
            ancestor = ancestor.parentElement;
          }
          if (ink.left < -1 || ink.right > innerWidth + 1) findings.push({ text: child.textContent, axis: "viewport" });
        }
      }
    }
    return findings;
  });
}

async function open(page, route) {
  await page.goto(origin + route, { waitUntil: "networkidle" });
  await page.evaluate(() => document.fonts.ready);
  await page.addStyleTag({ content: "nextjs-portal {display:none}" });
}

async function interactions(page) {
  await open(page, "/comparar");
  await page.getByRole("button", { name: "Retirar IPCA", exact: true }).click();
  await page.waitForURL(/selected=/);
  if ((await page.locator(".pick").count()) !== 3) throw Error("Removal did not update selection");
  await page.getByRole("button", { name: "Variação %", exact: true }).click();
  await page.waitForURL(/mode=/);
  await page.getByRole("button", { name: "6M", exact: true }).click();
  await page.waitForURL(/period=6M/);
  await page.reload({ waitUntil: "networkidle" });
  if ((await page.locator('[data-mode="Variação %"][data-on]').count()) !== 1) throw Error("Comparison mode lost on reload");
  await page.getByPlaceholder("Adicionar série à comparação").fill("IPCA");
  await page.locator('[aria-label="Séries encontradas"] button').first().click();
  await page.waitForFunction(() => document.querySelectorAll(".pick").length === 4);
  for (const label of ["Salvar comparação", "Baixar a tabela"]) {
    if ((await page.getByRole("link", { name: label, exact: true }).getAttribute("href")) !== "/app/acesso") throw Error("Invalid access action: " + label);
  }
  await open(page, "/painel");
  await page.locator("button.select").click();
  await page.getByRole("option", { name: "Juros", exact: true }).click();
  await page.waitForURL(/set=Juros/);
  if ((await page.locator(".kpi").count()) !== 5) throw Error("Interest set contains a duplicate or withheld series");
  await page.locator("button.select").click();
  await page.getByRole("option", { name: "Inflação", exact: true }).click();
  await page.waitForURL(/set=/);
  await page.waitForFunction(() => document.querySelectorAll(".kpi").length === 4);
  await open(page, "/conectar");
  await page.getByRole("link", { name: "MCP", exact: true }).click();
  await page.waitForURL(/tab=mcp/);
  for (const name of ["list_series", "get_series", "get_observations", "list_tables", "get_status"]) {
    if (!(await page.locator(".account").innerText()).includes(name)) throw Error("Missing real tool: " + name);
  }
}

async function run() {
  fs.mkdirSync(output, { recursive: true });
  const expected = expectedFile ? JSON.parse(fs.readFileSync(expectedFile)) : null;
  const checks = [];
  const overflow = [];
  const browser = await chromium.launch({ executablePath: process.env.CHROMIUM_BINARY, args: ["--no-sandbox", "--disable-gpu", "--disable-dev-shm-usage", "--disable-background-networking"] });
  for (const width of [1440, 1355, 768, 390]) {
    for (const theme of ["dark", "light"]) {
      const context = await browser.newContext({ viewport: { width, height: 1000 }, colorScheme: theme });
      await context.addInitScript((value) => localStorage.setItem("cruzeiro-theme", value), theme);
      const page = await context.newPage();
      await page.route("**/*", (route) => (/^http:\/\/(localhost|127\.0\.0\.1):/.test(route.request().url()) ? route.continue() : route.abort()));
      for (const [name, route] of routes) {
        await open(page, route);
        const findings = await textOverflow(page);
        overflow.push({ name, width, theme, findings });
        if (width !== 768) await page.screenshot({ path: path.join(output, `${name}-${width}-${theme}.png`), fullPage: true });
        if (width !== 1440 || theme !== "dark" || !expected) continue;
        for (const check of expected.checks.filter((item) => item.route === route)) {
          const observed = await page.locator(check.selector).innerText();
          checks.push({ ...check, observed, passed: observed.includes(check.text) });
        }
      }
      if (!expected) await states(page, width, theme, overflow);
      if (width === 1440 && theme === "dark") await interactions(page);
      await context.close();
    }
  }
  await browser.close();
  fs.writeFileSync(path.join(output, "overflow.json"), JSON.stringify(overflow, null, 2));
  fs.writeFileSync(path.join(output, "checks.json"), JSON.stringify({ snapshot: expected?.snapshot, checks, interactions: "passed" }, null, 2));
  const clipped = overflow.reduce((sum, item) => sum + item.findings.length, 0);
  console.log(JSON.stringify({ screens: overflow.length, clipped, numbers: checks.length, passed: checks.filter((item) => item.passed).length, interactions: "passed" }));
  if (clipped || checks.some((check) => !check.passed)) process.exitCode = 1;
}

async function states(page, width, theme, overflow) {
  const labels = { loading: "Carregando", error: "Os dados não puderam ser carregados", empty: "Nenhum dado disponível", partial: "Parte dos dados está indisponível" };
  for (const route of ["/", "/painel", "/comparar", "/conectar"]) {
    for (const [state, label] of Object.entries(labels)) {
      await open(page, `${route}?state=${state}`);
      if (!(await page.locator(".content").innerText()).includes(label)) throw Error(`Missing ${state} in ${route}`);
      const name = `${route.slice(1) || "entrada"}-${state}`;
      overflow.push({ name, width, theme, findings: await textOverflow(page) });
      if (width !== 768) await page.screenshot({ path: path.join(output, `${name}-${width}-${theme}.png`), fullPage: true });
    }
  }
}

run().catch((error) => {
  console.error(error);
  process.exit(1);
});
