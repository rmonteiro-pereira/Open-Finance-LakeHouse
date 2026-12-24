import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { BRAND_GREEN, MARK_LINES, MARK_STARS } from "./icons";

test("the SVG tab icon draws the current brand mark in the brand green", () => {
  const icon = readFileSync(new URL("../app/icon.svg", import.meta.url), "utf8");
  const drawings = [...icon.matchAll(/ d="([^"]+)"/g)].map((match) => match[1]);
  expect(drawings).toEqual([MARK_LINES, MARK_STARS]);
  const colours = [...icon.matchAll(/#[0-9a-f]{6}/g)].map((match) => match[0]);
  expect(new Set(colours)).toEqual(new Set(["#ffffff", BRAND_GREEN]));
});
