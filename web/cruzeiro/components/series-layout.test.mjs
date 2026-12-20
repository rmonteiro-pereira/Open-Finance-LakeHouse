import { expect, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { DesktopActions, SeriesLayout } from "./series-layout";

test("server markup includes phone actions between the hero and summary", () => {
  const markup = renderToStaticMarkup(createElement(SeriesLayout, { hero: "hero", actions: "actions", summary: "summary" }));
  expect(markup).toContain('<div class="phone-only">actions</div>');
  expect(markup.indexOf("hero")).toBeLessThan(markup.indexOf("actions"));
  expect(markup.indexOf("actions")).toBeLessThan(markup.indexOf("summary"));
  expect(renderToStaticMarkup(createElement(DesktopActions, null, "actions"))).toContain('class="desktop-only"');
});
