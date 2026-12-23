import { labelShape, type LabelSettings, type Shape } from "./chart-shapes";

/** Render the approved SVG elements without changing their order. */
export function node<K extends keyof SVGElementTagNameMap>(tag: K, attributes: Record<string, string | number> = {}, textContent?: string) {
  const element = document.createElementNS("http://www.w3.org/2000/svg", tag);
  Object.entries(attributes).forEach(([key, value]) => element.setAttribute(key, String(value)));
  if (textContent !== undefined) element.textContent = textContent;
  return element;
}
/** Turn a described drawing into live elements, keeping its order. */
export function svgElement({ tag, attributes, text, children }: Shape): SVGElement {
  const element = node(tag, attributes, text);
  element.append(...children.map(svgElement));
  return element;
}
export function label(x: number, y: number, text: string, settings: LabelSettings = {}) {
  return svgElement(labelShape(x, y, text, settings)) as SVGTextElement;
}
