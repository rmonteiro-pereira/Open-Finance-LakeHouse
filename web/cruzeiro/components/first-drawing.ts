import type { ComparedSeries } from "../domain/comparison";
import { chartSettings, type SeriesChartProps } from "./chart-settings";
import { lineDrawing, seriesChartInput, type DrawOptions, type LineDrawing, type RenderLine } from "./chart-rendering";
import type { Shape } from "./chart-shapes";
import { DECISION_TEXT } from "./chart-marks";
import { comparisonChartInput } from "./comparison-chart";

/**
 * The server cannot measure the plot, so it draws for these widths and lets the drawing stretch.
 * They are the plot widths of a 390 px phone and of a 1440 px laptop, where the browser's own drawing is then identical.
 */
const PHONE_PLOT = 332;
/** The main chart of a page with two columns, and one that fills the page. */
export const WIDE_PLOT = { column: 841, page: 1286 };

export type LineChartProps = SeriesChartProps & { bars?: undefined; band?: undefined };
type ChartInput = { lines: RenderLine[]; options: DrawOptions };

const HORIZONTAL_ATTRIBUTES = new Set(["x", "x1", "x2", "cx"]);

function escaped(value: string | number): string {
  return String(value).replaceAll("&", "&amp;").replaceAll('"', "&quot;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
}

function markup(tag: string, attributes: Record<string, string | number>, content = ""): string {
  const written = Object.entries(attributes).map(([name, value]) => ` ${name}="${escaped(value)}"`);
  return `<${tag}${written.join("")}>${content}</${tag}>`;
}

function rounded(value: number): number {
  return Math.round(value * 100) / 100;
}

/** Shorter coordinates keep the page small. A hundredth of a pixel cannot be seen. */
function roundedPath(path: string): string {
  const shortPath = path.replace(/-?\d+\.\d+/g, (value) => String(rounded(Number(value))));
  return withoutRepeatedSteps(shortPath);
}

/** A stepped line has a point for every day, but most days keep the value. One horizontal stroke to the next change draws the same line. */
function withoutRepeatedSteps(path: string): string {
  const steps = path.match(/H[^HV]+V[^HV]+/g);
  if (!steps) return path;
  const start = path.slice(0, path.indexOf("H"));
  let height = start.split(" ")[1];
  const kept = steps.filter((step, index) => {
    const nextHeight = step.split("V")[1];
    const changes = nextHeight !== height;
    height = nextHeight;
    return changes || index === steps.length - 1;
  });
  return start + kept.join("");
}

/** Place a shape by its share of the space between the axes, so it stays right at any width. Labels outside the axes keep their distance to them. */
function stretchedShape(item: Shape, left: number, right: number, height: number): string {
  const innerWidth = right - left;
  if (item.tag === "path") {
    const path = markup("path", { ...item.attributes, d: roundedPath(String(item.attributes.d)), "vector-effect": "non-scaling-stroke" });
    const frame = { width: "100%", height, viewBox: `${left} 0 ${innerWidth} ${height}`, preserveAspectRatio: "none", overflow: "visible" };
    return markup("svg", frame, path);
  }
  const attributes: Record<string, string | number> = {};
  for (const [name, value] of Object.entries(item.attributes)) {
    if (!HORIZONTAL_ATTRIBUTES.has(name)) {
      attributes[name] = typeof value === "number" ? rounded(value) : value;
      continue;
    }
    const inside = Math.min(right, Math.max(left, Number(value)));
    attributes[name] = `${rounded(((inside - left) / innerWidth) * 100)}%`;
    if (inside !== value) attributes.dx = rounded(Number(value) - inside);
  }
  return markup(item.tag, attributes, escaped(item.text ?? ""));
}

function stretchedDrawing({ svg, left, right, inspector }: LineDrawing, size: FirstDrawingSize): string {
  const { width } = inspector;
  const height = Number(svg.attributes.height);
  const content = svg.children.map((item) => stretchedShape(item, left, right, height)).join("");
  const style = `margin-left:${left}px;width:calc(100% - ${left + width - right}px);max-width:none;overflow:visible`;
  const frame: Record<string, string | number> = { height, role: "img", "aria-label": svg.attributes["aria-label"], style };
  // The key of the decisions depends on the text that fits at this width.
  if (svg.attributes[DECISION_TEXT]) frame[DECISION_TEXT] = svg.attributes[DECISION_TEXT];
  return markup("div", { "data-size": size }, markup("svg", frame, content));
}

type FirstDrawingSize = "phone" | "wide";

/**
 * The chart as HTML for the page's first paint, in a phone and a wide version; CSS shows the one that fits. The browser replaces it with its own drawing.
 * With `hasMediumHeight`, neither version fits a medium window, which keeps the reserved box until the browser draws.
 */
function firstDrawing(input: (size: FirstDrawingSize) => ChartInput, wideWidth: number, hasMediumHeight = false): string | undefined {
  const sizes = [
    { size: "phone", width: PHONE_PLOT },
    { size: "wide", width: wideWidth },
  ] as const;
  const versions = sizes.map(({ size, width }) => {
    const { lines, options } = input(size);
    const drawing = lineDrawing(width, lines, options);
    return drawing ? stretchedDrawing(drawing, size) : "";
  });
  const content = versions.join("");
  return content ? `<div class="first-drawing"${hasMediumHeight ? " data-medium-height" : ""}>${content}</div>` : undefined;
}

/** Line charts only: bars and the filled band have shapes this markup does not write. */
export function firstSeriesDrawing(props: LineChartProps, wideWidth: number): string | undefined {
  return firstDrawing((size) => seriesChartInput(chartSettings(props), size), wideWidth, props.measures?.mediumHeight !== undefined);
}

export function firstComparisonDrawing(items: ComparedSeries[], mode: string, highlight: string, wideWidth: number): string | undefined {
  return firstDrawing((size) => comparisonChartInput(items, mode, highlight, size === "phone"), wideWidth);
}
