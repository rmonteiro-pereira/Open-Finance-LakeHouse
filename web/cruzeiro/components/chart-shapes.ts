/**
 * One SVG element as plain data, so the server and the browser can share the same drawing code.
 * With `isMoved`, the browser draws a text at the origin and then moves it to its `x` and `y`. A browser cuts the position of a text to 1/64 of a pixel but not a move,
 * so this decides on which part of a pixel its letters fall.
 */
export type Shape = { tag: keyof SVGElementTagNameMap; attributes: Record<string, string | number>; text?: string; children: Shape[]; isMoved?: boolean };
export type LabelSettings = { anchor?: string; size?: number; strong?: boolean; sans?: boolean; halo?: boolean };

export function shape(tag: Shape["tag"], attributes: Shape["attributes"] = {}, text?: string): Shape {
  return { tag, attributes, text, children: [] };
}

/** An outline in the background colour keeps a label readable over a line. */
const LABEL_HALO = { stroke: "var(--d-surface)", "stroke-width": 4, "paint-order": "stroke" };

/** A chart label in the approved sizes, weights and colours. */
export function labelShape(x: number, y: number, text: string, settings: LabelSettings = {}): Shape {
  return shape(
    "text",
    {
      x,
      y,
      "text-anchor": settings.anchor || "start",
      "font-size": settings.size || 11,
      "font-weight": settings.strong ? 600 : 400,
      "font-family": settings.sans ? "var(--font-sans)" : "var(--font-mono)",
      fill: settings.strong ? "var(--d-text)" : "var(--d-muted)",
      ...(settings.halo ? LABEL_HALO : {}),
    },
    text,
  );
}

export type Box = { x: number; y: number; width: number; height: number };

/** Two boxes touch when less than `gap` separates them. */
export function boxesTouch(first: Box, second: Box, gap: number): boolean {
  const apartHorizontally = first.x > second.x + second.width + gap || first.x + first.width < second.x - gap;
  const apartVertically = first.y > second.y + second.height + gap || first.y + first.height < second.y - gap;
  return !apartHorizontally && !apartVertically;
}

/** The monospaced chart font gives every character this share of the font size. */
const CHARACTER_WIDTH = 0.6;

/** The width of a chart label in the monospaced font. The server has no page on which to measure text. */
export function textWidth(text: string, size: number): number {
  return text.length * CHARACTER_WIDTH * size;
}
