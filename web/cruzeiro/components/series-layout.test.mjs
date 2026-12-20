import { expect, test } from "bun:test";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { SeriesLayout } from "./series-layout";

test("server markup contains a single actions instance for both layouts", () => {
  const markup = renderToStaticMarkup(createElement(SeriesLayout, { title: "title", hero: "hero", actions: "unique-actions", summary: "summary" }));
  expect(markup.split("unique-actions")).toHaveLength(2);
  expect(markup).toContain('class="series-actions"');
  expect(markup).toContain('class="s4 series-hero"');
  expect(markup).toContain('class="s8 series-summary"');
});
