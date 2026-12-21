import { afterAll, beforeAll, expect, test } from "bun:test";
import fixture from "../domain/account-api-fixture.json";

const origin = process.env.CRUZEIRO_BROWSER_ORIGIN;
const browserTest = test.skipIf(!origin);
let browser;

beforeAll(async () => {
  if (!origin) return;
  const { chromium } = await import(process.env.PLAYWRIGHT_MODULE || "playwright");
  browser = await chromium.launch({ executablePath: process.env.CHROMIUM_BINARY, args: ["--no-sandbox", "--disable-dev-shm-usage"] });
});

afterAll(async () => {
  await browser?.close();
});

async function openPage(width) {
  const context = await browser.newContext({ viewport: { width, height: 900 } });
  const page = await context.newPage();
  await page.route("**/*", route => {
    if (new URL(route.request().url()).origin === origin) return route.continue();
    return route.abort();
  });
  return page;
}

for (const width of [390, 1000, 1440]) {
  browserTest(`one pagination portal opens and selects at ${width}px`, async () => {
    const page = await openPage(width);
    try {
      await page.goto(`${origin}/series?selected=none`, { waitUntil: "networkidle" });
      await page.evaluate(() => {
        window.maximumListboxes = 0;
        new MutationObserver(() => {
          window.maximumListboxes = Math.max(window.maximumListboxes, document.querySelectorAll('[role="listbox"]').length);
        }).observe(document.body, { childList: true, subtree: true });
      });
      await page.locator('[data-filter="Linhas por página"]:visible').click();
      await page.getByRole("listbox").waitFor();
      expect(await page.getByRole("listbox").count()).toBe(1);
      await page.getByRole("option", { name: "10", exact: true }).click();
      await page.waitForURL(url => url.searchParams.get("size") === "10");
      await page.waitForLoadState("networkidle");
      expect(await page.getByRole("listbox").count()).toBe(0);
      expect(await page.evaluate(() => window.maximumListboxes)).toBe(1);
      expect(await page.locator('[data-filter="Linhas por página"]:visible').innerText()).toContain("10");
    } finally {
      await page.context().close();
    }
  }, 30000);
}

browserTest("phone page three shows rows 16–20 and preserves its page on selection", async () => {
  const page = await openPage(390);
  try {
    await page.goto(`${origin}/series?page=3&selected=none`, { waitUntil: "networkidle" });
    expect(await page.locator(".catalog-phone .foot").innerText()).toContain("16 a 20");
    expect(await page.locator(".catalog-phone .pcard").count()).toBe(5);
    await page.locator(".catalog-phone .pcard").first().click();
    await page.waitForURL(url => url.searchParams.get("selected") !== "none");
    expect(new URL(page.url()).searchParams.get("page")).toBe("3");
    expect(new URL(page.url()).searchParams.get("size")).toBe("5");
    await page.getByRole("dialog").waitFor();
    expect(await page.getByRole("dialog").count()).toBe(1);
  } finally {
    await page.context().close();
  }
}, 30000);

browserTest("follow state and mutations survive both directions across 900px", async () => {
  const page = await openPage(1000);
  const mutations = [];
  let reads = 0;
  await page.route("**/account-api/**", route => {
    const request = route.request();
    const path = new URL(request.url()).pathname;
    if (path === "/account-api/me") return route.fulfill({ json: fixture.me.member });
    if (request.method() === "GET") {
      reads++;
      return route.fulfill({ json: { items: [], next_cursor: null } });
    }
    mutations.push(request.method());
    if (request.method() === "POST") return route.fulfill({ status: 201, json: fixture.saved.followed.items[1] });
    return route.fulfill({ status: 204 });
  });
  try {
    await page.goto(`${origin}/series/ipca`, { waitUntil: "networkidle" });
    await page.getByRole("button", { name: "Seguir a série", exact: true }).click();
    await page.getByRole("button", { name: "Seguindo. Parar de seguir a série", exact: true }).waitFor();
    await page.setViewportSize({ width: 800, height: 900 });
    await page.getByRole("button", { name: "Seguindo. Parar de seguir a série", exact: true }).click();
    await page.getByRole("button", { name: "Seguir a série", exact: true }).waitFor();
    await page.setViewportSize({ width: 1000, height: 900 });
    expect(await page.getByRole("button", { name: "Seguir a série", exact: true }).count()).toBe(1);
    expect(mutations).toEqual(["POST", "DELETE"]);
    expect(reads).toBe(1);
  } finally {
    await page.context().close();
  }
}, 30000);

browserTest("only the displayed stock layout draws candles across the breakpoint", async () => {
  const page = await openPage(1440);
  try {
    await page.goto(`${origin}/acoes`, { waitUntil: "networkidle" });
    const desktop = page.locator(".stock-desktop-list");
    const phone = page.locator(".stock-phone-list");
    await desktop.locator("canvas").first().waitFor();
    expect(await phone.locator("canvas").count()).toBe(0);
    await page.getByRole("button", { name: "Ordenar por Último preço" }).click();
    expect(await desktop.locator('th[aria-sort="ascending"]').innerText()).toContain("Último preço");

    await page.setViewportSize({ width: 390, height: 900 });
    await phone.locator("canvas").first().waitFor();
    expect(await desktop.locator("canvas").count()).toBe(0);
    await page.getByRole("textbox", { name: "Buscar ação por nome ou código" }).fill("PETR4");
    expect(await phone.locator(".stock-phone-row").count()).toBe(1);
    expect(await phone.locator(".stock-phone-row").innerText()).toContain("Petrobras");

    await page.setViewportSize({ width: 1440, height: 900 });
    await desktop.locator("canvas").first().waitFor();
    expect(await phone.locator("canvas").count()).toBe(0);
  } finally {
    await page.context().close();
  }
}, 30000);

browserTest("phone menu, global search and series period remain interactive", async () => {
  const page = await openPage(390);
  try {
    await page.goto(`${origin}/series/ipca`, { waitUntil: "networkidle" });
    await page.locator(".tabbar").getByText("Menu", { exact: true }).click();
    await page.getByRole("dialog", { name: "Menu" }).waitFor();
    await page.keyboard.press("Escape");

    await page.locator('[data-period="6M"]:visible').click();
    await page.waitForURL(url => url.searchParams.get("period") === "6M");

    await page.getByRole("textbox", { name: "Buscar série, ação ou código" }).fill("PETR4");
    const search = page.getByRole("dialog", { name: "Buscar séries e ações" });
    await search.getByRole("link", { name: /Petrobras.*PETR4/ }).click();
    await page.waitForURL("**/acoes/petr4");
  } finally {
    await page.context().close();
  }
}, 30000);
