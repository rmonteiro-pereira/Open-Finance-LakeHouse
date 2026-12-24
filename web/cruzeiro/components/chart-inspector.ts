import { nearestDotIndex, nearestPointIndex } from "../domain/chart-line";
import { node } from "./chart-elements";

export type TooltipText = { text: string; strong?: boolean; color?: string; dash?: string; width?: number };
export type Inspector = {
  width: number;
  top: number;
  bottom: number;
  /** Set by the `tooltipAtTop` of the measures. */
  tooltipAtTop?: boolean;
  /** Set by the `pointerLineUnder` of the measures. */
  pointerLineUnder?: boolean;
  /** Set by the `keepsScale` of the measures. */
  keepsScale?: boolean;
  x: (index: number) => number;
  count: number;
  /** Where each value sits, when the chart is a scatter of dots instead of values in order from left to right. */
  dots?: { x: number; y: number }[];
  name: string;
  describe: (index: number) => TooltipText[];
  /** The value to show for a place in the drawing. Without it, the nearest one is shown. */
  stopAt?: (x: number) => number;
  /** The dot of each value, when the chart is read at its dots. */
  dotKeys?: string[];
  /** The date of each value, when the chart is read along its dates. */
  dates?: string[];
};
/** The approved place of the tooltip on the interest rate pages, in pixels: its distance to the top of the drawing and to the pointer. */
const TOP_TOOLTIP = { top: 2, gap: 14 };
/** The other charts keep the tooltip to the right of the pointer, or as near to it as the plot allows. */
const USUAL_POINTER_GAP = 12;
/** A line with its own dash or width shows a sample of itself in the tooltip, so that two lines can be told apart without their colours. The others show a dot. */
function tooltipSwatch({ color = "", dash = "", width }: TooltipText): Element {
  if (dash || width !== undefined) {
    const sample = node("svg", { width: 22, height: 10, "aria-hidden": "true", class: "line-swatch", style: "flex:none" });
    sample.append(node("line", { x1: 0, x2: 22, y1: 5, y2: 5, stroke: color, "stroke-width": width ?? 2, "stroke-dasharray": dash }));
    return sample;
  }
  const swatch = document.createElement("i");
  swatch.style.background = color;
  return swatch;
}
/** Keep the text on one side of the pointer, so that it never lies over the line that it explains. It goes to the left where the right side has no room. */
function besidePointer(pointerX: number, tipWidth: number, plotWidth: number): number {
  const isRoomy = pointerX + TOP_TOOLTIP.gap + tipWidth <= plotWidth;
  return isRoomy ? pointerX + TOP_TOOLTIP.gap : pointerX - TOP_TOOLTIP.gap - tipWidth;
}
/** Inspect the published values with pointer or keyboard. The result lets other controls of the chart show the values too. `onShow` receives the value shown, or null when it is hidden. */
export function chartInspector(plot: HTMLElement, svg: SVGSVGElement, config: Inspector, onShow: (index: number | null) => void = () => {}) {
  const cross = node("line", { y1: config.top, y2: config.bottom, stroke: "var(--d-strong)", "stroke-width": 1, visibility: "hidden" });
  if (config.pointerLineUnder) svg.prepend(cross);
  else svg.append(cross);
  const tip = document.createElement("div");
  tip.className = "tip";
  tip.hidden = true;
  if (config.tooltipAtTop) {
    tip.style.top = `${TOP_TOOLTIP.top}px`;
    tip.style.bottom = "auto";
  }
  plot.append(tip);
  const positions = Array.from({ length: config.count }, (_, index) => config.x(index));
  const stopAt = config.stopAt ?? ((x: number) => nearestPointIndex(positions, x));
  let selected = config.count - 1;
  plot.tabIndex = 0;
  plot.setAttribute("role", "group");
  plot.setAttribute("aria-label", config.name + ". Use as setas para consultar os valores.");
  function showAt(index: number) {
    selected = Math.max(0, Math.min(config.count - 1, index));
    cross.setAttribute("x1", String(config.x(selected)));
    cross.setAttribute("x2", String(config.x(selected)));
    cross.setAttribute("visibility", "visible");
    const parts = config.describe(selected);
    tip.replaceChildren(
      ...parts.map((part) => {
        const text = document.createElement(part.strong ? "b" : "span");
        text.textContent = part.text;
        if (part.color) text.prepend(tooltipSwatch(part));
        return text;
      }),
    );
    tip.hidden = false;
    const ratio = plot.clientWidth / config.width;
    const pointerX = config.x(selected) * ratio;
    const wantedLeft = config.tooltipAtTop ? besidePointer(pointerX, tip.offsetWidth, plot.clientWidth) : pointerX + USUAL_POINTER_GAP;
    tip.style.left = Math.max(0, Math.min(plot.clientWidth - tip.offsetWidth, wantedLeft)) + "px";
    plot.setAttribute("aria-description", parts.map((part) => part.text).join(", "));
    onShow(selected);
  }
  function hide() {
    tip.hidden = true;
    cross.setAttribute("visibility", "hidden");
    onShow(null);
  }
  function drawingX(clientX: number): number {
    const box = svg.getBoundingClientRect();
    return config.keepsScale ? clientX - box.left : ((clientX - box.left) / box.width) * config.width;
  }
  svg.addEventListener("pointermove", (event) => {
    const box = svg.getBoundingClientRect();
    const pointerX = drawingX(event.clientX);
    if (config.dots) {
      const pointerY = ((event.clientY - box.top) / box.width) * config.width;
      showAt(nearestDotIndex(config.dots, pointerX, pointerY));
      return;
    }
    showAt(stopAt(pointerX));
  });
  svg.addEventListener("pointerleave", hide);
  plot.onfocus = () => showAt(selected);
  plot.onblur = hide;
  plot.onkeydown = (event) => {
    const moves: Record<string, number> = { ArrowLeft: -1, ArrowRight: 1, Home: -Infinity, End: Infinity };
    if (!(event.key in moves)) return;
    event.preventDefault();
    showAt(selected + moves[event.key]);
  };
  return {
    showAt: (x: number) => showAt(stopAt(x)),
    hide,
    stopAt: (clientX: number) => stopAt(drawingX(clientX)),
  };
}
