import { afterAll, beforeAll, expect, test } from "bun:test";

const origin = process.env.CRUZEIRO_BROWSER_ORIGIN;
// Shorter than the limit of a test, so that a wrong theme fails its own test and leaves the browser open for the next one.
const THEME_WAIT_MS = 5000;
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

async function openPage(colorScheme) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, colorScheme });
  const page = await context.newPage();
  await page.route("**/*", (route) => {
    if (new URL(route.request().url()).origin === origin) return route.continue();
    return route.abort();
  });
  return page;
}

/** The theme the page is painted in, and the one its button offers. */
function themeOnScreen(page) {
  return page.evaluate(() => ({
    painted: document.querySelector(".ofl").dataset.t,
    offered: document.querySelector('[data-action="theme"]').getAttribute("aria-label"),
  }));
}

const IN_DARK = { painted: "dark", offered: "Mudar para claro" };
const IN_LIGHT = { painted: "light", offered: "Mudar para escuro" };

async function expectTheme(page, expected) {
  const isOffered = (label) => document.querySelector('[data-action="theme"]').getAttribute("aria-label") === label;
  // The comparison below says what was on screen when the wait ends without the expected button.
  await page.waitForFunction(isOffered, expected.offered, { timeout: THEME_WAIT_MS }).catch(() => {});
  expect(await themeOnScreen(page)).toEqual(expected);
}

browserTest(
  "a page opened in the system's dark theme offers the light one, and follows the system while open",
  async () => {
    const page = await openPage("dark");
    try {
      await page.goto(`${origin}/`, { waitUntil: "networkidle" });
      await expectTheme(page, IN_DARK);
      await page.emulateMedia({ colorScheme: "light" });
      await expectTheme(page, IN_LIGHT);
      await page.emulateMedia({ colorScheme: "dark" });
      await expectTheme(page, IN_DARK);
    } finally {
      await page.context().close();
    }
  },
  30000,
);

browserTest(
  "a click as soon as the button works leaves the page and the button in the same theme",
  async () => {
    const page = await openPage("dark");
    try {
      // The click comes in the first moment the page reacts, before a person could do it.
      await page.addInitScript(() => {
        // The document has no root element yet when this script starts.
        const themeWasChosen = () => Boolean(document.documentElement?.dataset.theme);
        const clickWhenReady = () => {
          document.querySelector('[data-action="theme"]')?.click();
          if (!themeWasChosen()) setTimeout(clickWhenReady, 0);
        };
        clickWhenReady();
      });
      await page.goto(`${origin}/`, { waitUntil: "networkidle" });
      await expectTheme(page, IN_LIGHT);
    } finally {
      await page.context().close();
    }
  },
  30000,
);
