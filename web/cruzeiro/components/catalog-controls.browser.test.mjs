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
  await page.route("**/*", (route) => {
    if (new URL(route.request().url()).origin === origin) return route.continue();
    return route.abort();
  });
  return page;
}

for (const width of [390, 1000, 1440]) {
  browserTest(
    `one pagination portal opens and selects at ${width}px`,
    async () => {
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
        await page.waitForURL((url) => url.searchParams.get("size") === "10");
        await page.waitForLoadState("networkidle");
        expect(await page.getByRole("listbox").count()).toBe(0);
        expect(await page.evaluate(() => window.maximumListboxes)).toBe(1);
        expect(await page.locator('[data-filter="Linhas por página"]:visible').innerText()).toContain("10");
      } finally {
        await page.context().close();
      }
    },
    30000,
  );
}

browserTest(
  "phone page three shows rows 16–20 and preserves its page on selection",
  async () => {
    const page = await openPage(390);
    try {
      await page.goto(`${origin}/series?page=3&selected=none`, { waitUntil: "networkidle" });
      expect(await page.locator(".catalog-phone .foot").innerText()).toContain("16 a 20");
      expect(await page.locator(".catalog-phone .pcard").count()).toBe(5);
      await page.locator(".catalog-phone .pcard").first().click();
      await page.waitForURL((url) => url.searchParams.get("selected") !== "none");
      expect(new URL(page.url()).searchParams.get("page")).toBe("3");
      expect(new URL(page.url()).searchParams.get("size")).toBe("5");
      await page.getByRole("dialog").waitFor();
      expect(await page.getByRole("dialog").count()).toBe(1);
    } finally {
      await page.context().close();
    }
  },
  30000,
);

browserTest(
  "follow state and mutations survive both directions across 900px",
  async () => {
    const page = await openPage(1000);
    await page.addInitScript(() => localStorage.setItem("cruzeiro:signed-in", "1"));
    const mutations = [];
    let reads = 0;
    await page.route("**/account-api/**", (route) => {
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
  },
  30000,
);

browserTest(
  "the phone menu loads on first keyboard use and returns focus after Escape",
  async () => {
    const page = await openPage(390);
    try {
      await page.goto(origin, { waitUntil: "networkidle" });
      const menu = page.locator(".tabbar").getByRole("button", { name: "Menu" });
      const dialog = page.getByRole("dialog", { name: "Menu" });
      expect(await dialog.count()).toBe(0);
      await menu.press("Enter");
      await dialog.getByRole("link", { name: "Renda fixa" }).waitFor();
      await page.keyboard.press("Escape");
      await dialog.waitFor({ state: "hidden" });
      await page.waitForFunction(() => document.activeElement?.textContent.trim() === "Menu");
    } finally {
      await page.context().close();
    }
  },
  30000,
);

browserTest(
  "global search keeps the typed term and focuses the dialog input on first use",
  async () => {
    const page = await openPage(1440);
    try {
      await page.goto(origin, { waitUntil: "networkidle" });
      await page.keyboard.press("/");
      const search = page.getByRole("textbox", { name: "Buscar série, ação ou código" });
      const dialog = page.getByRole("dialog", { name: "Buscar séries e ações" });
      await search.fill("PETR4");
      const field = dialog.getByRole("textbox", { name: "Pesquisar no catálogo" });
      await field.waitFor();
      expect(await field.inputValue()).toBe("PETR4");
      await page.waitForFunction(() => document.activeElement?.getAttribute("aria-label") === "Pesquisar no catálogo");
      await dialog.getByRole("link", { name: "Petrobras PN · PETR4" }).click();
      await page.waitForURL(`${origin}/acoes/petr4`);
    } finally {
      await page.context().close();
    }
  },
  30000,
);

browserTest(
  "the comparison keeps a reserved risk plot and draws it when scrolled into view",
  async () => {
    const page = await openPage(390);
    try {
      await page.goto(`${origin}/comparar`, { waitUntil: "networkidle" });
      const chart = page.locator('[data-chart="comparison"]');
      const risk = page.locator('[data-chart="risk"]');
      expect((await chart.boundingBox()).height).toBe(280);
      expect((await risk.boundingBox()).height).toBe(300);
      expect(await risk.locator("svg").count()).toBe(0);
      await chart.locator("svg").waitFor();
      await risk.scrollIntoViewIfNeeded();
      await risk.locator("svg").waitFor();
      expect((await risk.boundingBox()).height).toBe(300);
    } finally {
      await page.context().close();
    }
  },
  30000,
);

browserTest(
  "changing a stock period and sort order still updates the screen",
  async () => {
    const page = await openPage(1440);
    try {
      await page.goto(`${origin}/acoes`, { waitUntil: "networkidle" });
      const sort = page.getByRole("button", { name: "Ordenar por Último preço" });
      await sort.click();
      expect(await sort.locator("..").getAttribute("aria-sort")).toBe("ascending");
      await sort.click();
      expect(await sort.locator("..").getAttribute("aria-sort")).toBe("descending");
      await page.goto(`${origin}/acoes/petr4`, { waitUntil: "networkidle" });
      const period = page.getByRole("group", { name: "Período" }).getByRole("button", { name: "1M", exact: true });
      await period.click();
      expect(await period.getAttribute("aria-pressed")).toBe("true");
      await page.locator('.stock-canvas[aria-label*="período 1M"] canvas').first().waitFor();
    } finally {
      await page.context().close();
    }
  },
  30000,
);

browserTest(
  "the stock sector filters keep their phone rows while the font loads",
  async () => {
    const page = await openPage(390);
    let releaseFonts;
    const fontGate = new Promise((resolve) => {
      releaseFonts = resolve;
    });
    await page.route("**/*.woff2", async (route) => {
      await fontGate;
      await route.continue();
    });
    try {
      await page.goto(`${origin}/acoes`, { waitUntil: "domcontentloaded" });
      const chips = page.locator(".stocks-sectors .chip");
      await chips.first().waitFor();
      const rows = () => chips.evaluateAll((buttons) => buttons.map((button) => button.offsetTop - buttons[0].offsetTop));
      const before = await rows();
      releaseFonts();
      await page.evaluate(() => document.fonts.ready);
      expect(await rows()).toEqual(before);
    } finally {
      releaseFonts();
      await page.context().close();
    }
  },
  30000,
);

browserTest(
  "only the displayed stock layout draws candles across the breakpoint",
  async () => {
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
  },
  30000,
);

browserTest(
  "phone menu, global search and series period remain interactive",
  async () => {
    const page = await openPage(390);
    try {
      await page.goto(`${origin}/series/ipca`, { waitUntil: "networkidle" });
      await page.locator(".tabbar").getByText("Menu", { exact: true }).click();
      await page.getByRole("dialog", { name: "Menu" }).waitFor();
      await page.keyboard.press("Escape");

      await page.locator('[data-period="6M"]:visible').click();
      await page.waitForURL((url) => url.searchParams.get("period") === "6M");

      await page.getByRole("textbox", { name: "Buscar série, ação ou código" }).fill("PETR4");
      const search = page.getByRole("dialog", { name: "Buscar séries e ações" });
      await search.getByRole("link", { name: /Petrobras.*PETR4/ }).click();
      await page.waitForURL("**/acoes/petr4");
    } finally {
      await page.context().close();
    }
  },
  30000,
);

browserTest(
  "public follow and save links do not read a visitor session",
  async () => {
    const page = await openPage(390);
    const accountReads = [];
    page.on("request", (request) => {
      if (new URL(request.url()).pathname.startsWith("/account-api/")) accountReads.push(request.url());
    });
    try {
      for (const path of ["/series/ipca", "/acoes/petr4", "/comparar"]) {
        await page.goto(`${origin}${path}`, { waitUntil: "networkidle" });
        await page
          .getByRole("link", { name: /Seguir a|Salvar comparação/ })
          .first()
          .waitFor();
      }
      expect(accountReads).toEqual([]);
    } finally {
      await page.context().close();
    }
  },
  30000,
);
