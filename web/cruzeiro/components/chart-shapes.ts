/** One SVG element as plain data, so the server and the browser can share the same drawing code. */
export type Shape = { tag: keyof SVGElementTagNameMap; attributes: Record<string, string | number>; text?: string; children: Shape[] };
export type LabelSettings = { anchor?: string; size?: number; strong?: boolean; sans?: boolean };

export function shape(tag: Shape["tag"], attributes: Shape["attributes"] = {}, text?: string): Shape {
  return { tag, attributes, text, children: [] };
}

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
    },
    text,
  );
}
