import fs from "node:fs";
import path from "node:path";

async function bounds(locator) {
  return locator.evaluate((element) => {
    const box = element.getBoundingClientRect();
    return { x: box.x, y: box.y, width: box.width, height: box.height, right: box.right, bottom: box.bottom };
  });
}

async function clipping(page) {
  return page.evaluate(() => {
    const findings = [];
    for (const element of document.querySelectorAll(".ofl *")) {
      if (!element.getClientRects().length || getComputedStyle(element).visibility === "hidden") continue;
      if (element.closest('[aria-hidden="true"], [inert]')) continue;
      for (const node of element.childNodes) {
        if (node.nodeType !== Node.TEXT_NODE || !node.textContent.trim()) continue;
        const range = document.createRange();
        range.selectNodeContents(node);
        for (const ink of range.getClientRects()) {
          if (ink.left < -1 || ink.right > innerWidth + 1) findings.push(node.textContent.trim());
          let parent = element;
          while (parent && parent !== document.body) {
            const style = getComputedStyle(parent);
            const box = parent.getBoundingClientRect();
            // A scrollable popup exposes its complete content through scrolling.
            if (["hidden", "clip"].includes(style.overflowX) && (ink.left < box.left - 1 || ink.right > box.right + 1)) findings.push(node.textContent.trim());
            if (["hidden", "clip"].includes(style.overflowY) && (ink.top < box.top - 1 || ink.bottom > box.bottom + 1)) findings.push(node.textContent.trim());
            parent = parent.parentElement;
          }
        }
      }
    }
    return [...new Set(findings)];
  });
}

/** Exercise open controls with independent mouse, touch and keyboard contexts. */
export async function reviewOverlays(browser, origin, output, resume = false) {
  const measuresFile = path.join(output, "measures.json");
  const saved = resume && fs.existsSync(measuresFile) ? JSON.parse(fs.readFileSync(measuresFile)) : [];
  const records = saved.filter((record) => record.checks.at(-1)?.name === "/nada: noindex" && record.checks.every((check) => check.passed));
  fs.mkdirSync(path.join(output, "open"), { recursive: true });
  const pending = [1440, 1355, 768, 390].flatMap((width) => ["dark", "light"].flatMap((theme) => ["mouse", "touch", "keyboard"].map((mode) => ({ width, theme, mode }))));
  async function worker() {
    while (pending.length) {
      const { width, theme, mode } = pending.shift();
      if (records.some((record) => record.width === width && record.theme === theme && record.mode === mode)) continue;
      const context = await browser.newContext({ viewport: { width, height: 1000 }, colorScheme: theme, hasTouch: mode === "touch" });
      await context.addInitScript((value) => localStorage.setItem("cruzeiro-theme", value), theme);
      const page = await context.newPage();
      const record = { width, theme, mode, checks: [], measurements: [], captures: [] };
      records.push(record);
      await page.route("**/*", (route) => (/^http:\/\/(localhost|127\.0\.0\.1):/.test(route.request().url()) ? route.continue() : route.abort()));
      function check(name, passed, detail) {
        record.checks.push({ name, passed: Boolean(passed), detail });
        fs.writeFileSync(path.join(output, "measures.json"), JSON.stringify(records, null, 2));
      }
      async function open(route) {
        await page.goto(origin + route, { waitUntil: "networkidle" });
        await page.waitForSelector(`.ofl[data-t="${theme}"]`);
        await page.evaluate(() => document.fonts.ready);
      }
      async function activate(locator) {
        if (mode === "touch") {
          await locator.tap();
        } else if (mode === "keyboard") {
          await locator.focus();
          await page.keyboard.press("Enter");
        } else {
          await locator.click();
        }
        await page.waitForTimeout(100);
      }
      async function capture(name) {
        const filename = `open/${width}-${theme}-${mode}-${name}.png`;
        await page.screenshot({ path: path.join(output, filename), fullPage: false });
        record.captures.push(filename);
        const overflow = await clipping(page);
        check(`${name}: zero clipped text`, overflow.length === 0, overflow);
      }
      async function outside() {
        if (mode === "touch") return page.touchscreen.tap(3, 3);
        return page.mouse.click(3, 3);
      }
      async function listClosed(name) {
        await page.waitForTimeout(100);
        check(name, (await page.getByRole("listbox").count()) === 0);
      }
      try {
        for (const route of ["/series?selected=none", "/painel", "/series/selic_meta"]) {
          await open(route);
          const labels = await page.locator("button.select").evaluateAll((elements) => elements.map((element) => element.dataset.filter));
          if (route.startsWith("/series?")) {
            const geometry = await page.locator(".filters").evaluate((strip) =>
              [...strip.querySelectorAll(".search, button.select")].map((element) => {
                const box = element.getBoundingClientRect();
                const text = element.querySelector(".select-text")?.getBoundingClientRect();
                const arrow = element.querySelector(".select-arrow")?.getBoundingClientRect();
                return {
                  name: element.dataset.filter ?? "search",
                  height: box.height,
                  centre: box.y + box.height / 2,
                  top: box.top,
                  arrowDelta: text && arrow ? Math.abs(text.y + text.height / 2 - arrow.y - arrow.height / 2) : 0,
                };
              }),
            );
            record.measurements.push({ geometry });
            check(
              "filter heights match within 1px",
              geometry.every((item) => Math.abs(item.height - geometry[0].height) <= 1),
              geometry,
            );
            check(
              "filter centres match on each wrapped row within 1px",
              geometry.every((item) => geometry.filter((other) => Math.abs(other.top - item.top) < 2).every((other) => Math.abs(item.centre - other.centre) <= 1)),
            );
            check(
              "arrows centred within 1px",
              geometry.every((item) => item.arrowDelta <= 1),
              geometry,
            );
          }
          for (const label of labels) {
            const button = page.locator("button.select").and(page.locator(`[data-filter="${label}"]`));
            await button.scrollIntoViewIfNeeded();
            await activate(button);
            const list = page.getByRole("listbox");
            await list.waitFor();
            const anchor = await bounds(button);
            const popup = await bounds(list);
            const colours = await list.evaluate((element) => ({
              background: getComputedStyle(element).backgroundColor,
              text: getComputedStyle(element).color,
              expected: getComputedStyle(document.querySelector(".ofl")).getPropertyValue("--d-surface").trim(),
            }));
            record.measurements.push({ route, label, anchor, popup, colours });
            check(`${label}: below trigger and inside screen`, (label === "Linhas por página" || popup.y >= anchor.bottom - 1) && popup.x >= 0 && popup.right <= width + 1 && popup.bottom <= 1001, {
              anchor,
              popup,
            });
            check(
              `${label}: themed opaque list`,
              colours.background !== "rgba(0, 0, 0, 0)" &&
                colours.background !== colours.text &&
                (await list.evaluate((element) => {
                  const probe = document.createElement("span");
                  probe.style.backgroundColor = "var(--d-surface)";
                  element.append(probe);
                  const expected = getComputedStyle(probe).backgroundColor;
                  probe.remove();
                  return getComputedStyle(element).backgroundColor === expected;
                })),
              colours,
            );
            check(
              `${label}: above content`,
              await list.evaluate((element) => {
                const box = element.getBoundingClientRect();
                return element.contains(document.elementFromPoint(box.x + box.width / 2, box.y + 10));
              }),
            );
            check(`${label}: arrow visible`, await button.locator(".select-arrow").isVisible());
            await capture(`${route === "/painel" ? "painel" : route.includes("selic_meta") ? "serie" : "filters"}-${label}`);
            await page.keyboard.press("Escape");
            await listClosed(`${label}: Escape closes`);
            check(`${label}: Escape returns focus`, await button.evaluate((element) => element === document.activeElement));
            await activate(button);
            await outside();
            await listClosed(`${label}: outside closes`);
            check(`${label}: outside returns focus`, await button.evaluate((element) => element === document.activeElement));
            if (mode === "touch") await button.tap({ position: { x: 2, y: 2 } });
            else await button.click({ position: { x: 2, y: 2 } });
            await page.waitForTimeout(100);
            check(`${label}: border opens`, await page.getByRole("listbox").isVisible());
            const beforeArrow = await page.locator(".choice[data-highlighted]").allTextContents();
            await page.keyboard.press("ArrowDown");
            await page.waitForTimeout(50);
            const afterArrow = await page.locator(".choice[data-highlighted]").allTextContents();
            check(`${label}: arrows move highlight`, afterArrow.length === 1 && JSON.stringify(beforeArrow) !== JSON.stringify(afterArrow), { beforeArrow, afterArrow });
            const optionText = await page.getByRole("option").first().innerText();
            const letter = optionText
              .trim()[0]
              .normalize("NFD")
              .replace(/[\u0300-\u036f]/g, "");
            await page.keyboard.press(letter);
            await page.waitForTimeout(100);
            const highlighted = await page.locator(".choice[data-highlighted]").innerText();
            check(
              `${label}: typeahead highlights matching letter`,
              highlighted
                .normalize("NFD")
                .replace(/[\u0300-\u036f]/g, "")
                .toLocaleLowerCase()
                .startsWith(letter.toLocaleLowerCase()),
              highlighted,
            );
            await page.keyboard.press("Enter");
            await listClosed(`${label}: Enter chooses and closes`);
            check(`${label}: selection returns focus`, await button.evaluate((element) => element === document.activeElement));
            await activate(button);
            await page.getByRole("listbox").waitFor();
            await page.getByRole("option").first().click();
            await listClosed(`${label}: pointer choice closes`);
          }
          if (labels.length > 1) {
            await activate(page.locator(`[data-filter="${labels[0]}"]`));
            await activate(page.locator(`[data-filter="${labels[1]}"]`));
            check(
              "another filter closes the first",
              (await page.getByRole("listbox").count()) === 1 &&
                (await page.locator(`[data-filter="${labels[1]}"]`).getAttribute("aria-expanded")) === "true" &&
                (await page.locator(`[data-filter="${labels[0]}"]`).getAttribute("aria-expanded")) === "false",
            );
            await page.keyboard.press("Escape");
          }
        }
        await open("/series?selected=none");
        await modal("columns", page.getByRole("button", { name: "Colunas", exact: true }));
        await open("/series?selected=none");
        await modal("search", null);
        if (width <= 900) {
          await open("/series?selected=none");
          await modal("menu", page.locator(".tabbar").getByText("Menu", { exact: true }));
          await open("/series?selected=none");
          await modal("drawer", page.locator('[data-pick="selic_meta"]').first());
        }
        const notFoundTexts = { "/series/cdi": "Esta série não foi encontrada", "/renda-fixa/nao-existe": "Este título não foi encontrado", "/nada": "Página não encontrada" };
        for (const [route, text] of Object.entries(notFoundTexts)) {
          await open(route);
          check(`${route}: not-found text`, await page.getByText(text, { exact: true }).isVisible());
          check(`${route}: noindex`, await page.locator('meta[name="robots"]').evaluateAll((elements) => elements.some((element) => element.content.includes("noindex"))));
        }
      } catch (error) {
        check("journey completed", false, String(error));
      } finally {
        await context.close();
        fs.writeFileSync(path.join(output, "measures.json"), JSON.stringify(records, null, 2));
      }
      async function modal(name, trigger) {
        async function show() {
          if (trigger) await activate(trigger);
          else {
            await page.locator('[data-search="global"]').focus();
            await page.keyboard.type("IPCA", { delay: 80 });
            check("search: continuous typing stays in the dialog input", (await page.getByRole("textbox", { name: "Pesquisar no catálogo" }).inputValue()) === "IPCA");
          }
          await page.getByRole("dialog").waitFor();
        }
        await show();
        const dialog = page.getByRole("dialog");
        const close = dialog.locator('[aria-label="Fechar"], [data-action="close-drawer"]');
        const closeBox = await bounds(close);
        check(`${name}: close target at least 44px`, closeBox.width >= 44 && closeBox.height >= 44, closeBox);
        check(
          `${name}: themed`,
          await dialog.evaluate((element) => {
            const probe = document.createElement("span");
            probe.style.background = element.classList.contains("drawer") ? "var(--d-card)" : "var(--d-surface)";
            element.append(probe);
            const expected = getComputedStyle(probe).background;
            probe.remove();
            return getComputedStyle(element).background === expected;
          }),
        );
        await capture(name);
        const before = await page.evaluate(() => scrollY);
        await page.mouse.move(3, 3);
        if (mode === "touch") {
          const session = await context.newCDPSession(page);
          await session.send("Input.synthesizeScrollGesture", { x: 3, y: 300, yDistance: -500, gestureSourceType: "touch" });
          await session.detach();
        } else if (mode === "keyboard") {
          await page.keyboard.press("PageDown");
        } else {
          await page.mouse.wheel(0, 500);
        }
        await page.waitForTimeout(150);
        check(`${name}: no background scroll`, (await page.evaluate(() => scrollY)) === before);
        await page.keyboard.press("Escape");
        await page
          .getByRole("dialog")
          .waitFor({ state: "hidden", timeout: 5000 })
          .catch(() => {});
        check(`${name}: Escape closes`, (await page.getByRole("dialog").count()) === 0);
        await show();
        await outside();
        await page
          .getByRole("dialog")
          .waitFor({ state: "hidden", timeout: 5000 })
          .catch(() => {});
        check(`${name}: outside closes`, (await page.getByRole("dialog").count()) === 0);
        await show();
        const link = dialog.locator("a[href]").first();
        if (await link.count()) {
          await activate(link);
          await page.waitForTimeout(300);
          check(`${name}: link closes`, (await page.getByRole("dialog").count()) === 0);
        } else {
          await activate(close);
          await page
            .getByRole("dialog")
            .waitFor({ state: "hidden", timeout: 5000 })
            .catch(() => {});
          check(`${name}: close button closes`, (await page.getByRole("dialog").count()) === 0);
        }
      }
    }
  }
  await worker();
  const checks = records.flatMap((record) => record.checks);
  console.log(JSON.stringify({ overlayChecks: checks.length, failed: checks.filter((check) => !check.passed) }));
  return checks.every((check) => check.passed);
}
