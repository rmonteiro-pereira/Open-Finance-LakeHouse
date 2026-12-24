import { expect, test } from "bun:test";
import { createElement as h } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { Choice } from "./choice";

const options = [
  ["a", "Título inventado 2040"],
  ["b", "Título inventado com um nome comprido 2045"],
];
const props = { label: "Comparar", value: "a", options, onChange() {}, triggerText: "Título inventado 2040" };

test("a choice with the native face shows the select of the browser with every option, and only its trigger can be used", () => {
  const html = renderToStaticMarkup(h(Choice, { ...props, nativeFace: true, id: "face" }));
  const [, attributes, listed] = /<select([^>]*)>(.*)<\/select>/.exec(html);
  expect(attributes).toContain('inert=""');
  expect(attributes).toContain('id="face"');
  // The longest option decides the width of the box, so all of them are there.
  expect(listed.replace(/<[^>]+>/g, "|")).toBe(`|${options[0][1]}||${options[1][1]}|`);
  expect(listed).toContain('<option value="a" selected="">');
  const [button, ...others] = html.match(/<button.*?<\/button>/g);
  expect(others).toEqual([]);
  expect(button).toContain('aria-label="Comparar: Título inventado 2040"');
  expect(button).not.toContain("select-arrow");
});

test("a face that is off looks off", () => {
  expect(renderToStaticMarkup(h(Choice, { ...props, nativeFace: true, disabled: true }))).toMatch(/<select[^>]* disabled=""/);
});

test("every other choice keeps the look of the site", () => {
  const html = renderToStaticMarkup(h(Choice, props));
  expect(html).not.toContain("<select");
  expect(html).toContain('<span class="select-text">Título inventado 2040</span>');
  expect(html).toContain('class="select-arrow"');
});
