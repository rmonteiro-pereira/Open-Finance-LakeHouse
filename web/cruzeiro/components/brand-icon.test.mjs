import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { BRAND_GREEN, MARK_LINES, MARK_STARS } from "./icons";

const icon = readFileSync(new URL("../app/icon.svg", import.meta.url), "utf8");
const themes = readFileSync(new URL("../app/reference-themes.css", import.meta.url), "utf8");

test("the SVG tab icon draws the current brand mark", () => {
  const drawings = [...icon.matchAll(/ d="([^"]+)"/g)].map((match) => match[1]);
  expect(drawings).toEqual([MARK_LINES, MARK_STARS]);
});

test("the SVG tab icon takes the site's colours in light and in dark", () => {
  // The dark theme comes first in the file, so its colours are the first ones found.
  const darkColour = (name) => themes.match(new RegExp(`${name}: (#[0-9a-f]{6});`))[1];
  const [light, dark] = icon.split("@media (prefers-color-scheme: dark)");
  expect(light).toContain(`.page { fill: #ffffff; }`);
  expect(light).toContain(`.mark { color: ${BRAND_GREEN}; }`);
  expect(dark).toContain(`.page { fill: ${darkColour("--d-surface")}; }`);
  expect(dark).toContain(`.mark { color: ${darkColour("--d-accent")}; }`);
});
