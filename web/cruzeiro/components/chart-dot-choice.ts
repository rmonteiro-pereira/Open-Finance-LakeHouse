import { nearestDotIndex } from "../domain/chart-line";
import type { ChooseDot } from "./chart-settings";
import { dotDescription, type PlacedDot } from "./chart-marks";

/** Farthest a click may land from a dot and still choose it. It gives a small dot the target of a 44 px button. */
const CLICK_REACH = 22;

type DotChoice = {
  /** What the chart shows, for its accessible name. */
  chartName: string;
  /** The width in which the dots are placed. The page may show the drawing narrower. */
  width: number;
  dots: PlacedDot[];
  chosenDot?: string;
  onChooseDot: ChooseDot;
  /** Show and hide the values at a horizontal position. */
  showAt: (x: number) => void;
  hide: () => void;
};

function dotKey(element: EventTarget | null): string | null {
  return (element as Element | null)?.getAttribute?.("data-dot") ?? null;
}

/** The key of the dot that has the keyboard focus. A new drawing replaces the dots, and gives the focus back to this one. */
export function focusedDot(plot: HTMLElement): string | null {
  return plot.contains(document.activeElement) ? dotKey(document.activeElement) : null;
}

/**
 * Turn the dots of a drawing into a group of options, of which one is chosen, for pointer and keyboard.
 * The chart keeps one stop in the tab order: arrows move between dots, and Enter or the space bar chooses one.
 * Moving does not choose, because a choice can make the page ask the server for data.
 */
export function makeDotsChoosable(plot: HTMLElement, svg: SVGSVGElement, choice: DotChoice, focusedKey: string | null) {
  const { dots, chosenDot, onChooseDot } = choice;
  const elements = new Map([...svg.querySelectorAll<SVGCircleElement>("[data-dot]")].map((circle) => [dotKey(circle), circle]));
  const options = [...dots].sort((first, second) => first.x - second.x || first.y - second.y).map((placed) => ({ ...placed, element: elements.get(placed.dot.key)! }));
  if (!options.length) return;

  function moveFocus(index: number) {
    const target = Math.max(0, Math.min(options.length - 1, index));
    options.forEach(({ element }, position) => element.setAttribute("tabindex", position === target ? "0" : "-1"));
    options[target].element.focus();
  }

  function pressKey(event: KeyboardEvent, index: number) {
    const targets: Record<string, number> = {
      ArrowLeft: index - 1,
      ArrowUp: index - 1,
      ArrowRight: index + 1,
      ArrowDown: index + 1,
      Home: 0,
      End: options.length - 1,
    };
    const chooses = event.key === "Enter" || event.key === " ";
    if (!chooses && !(event.key in targets)) return;
    event.preventDefault();
    // The plot has its own arrow keys, which move between values and not between dots.
    event.stopPropagation();
    if (chooses) onChooseDot(options[index].dot.key);
    else moveFocus(targets[event.key]);
  }

  function click(event: MouseEvent) {
    const own = dotKey(event.target);
    if (own) {
      onChooseDot(own);
      return;
    }
    const box = svg.getBoundingClientRect();
    const scale = choice.width / box.width;
    const x = (event.clientX - box.left) * scale;
    const y = (event.clientY - box.top) * scale;
    const nearest = dots[nearestDotIndex(dots, x, y)];
    if (Math.hypot(nearest.x - x, nearest.y - y) <= CLICK_REACH * scale) onChooseDot(nearest.dot.key);
  }

  const chosenIndex = options.findIndex(({ dot }) => dot.key === chosenDot);
  const tabStop = chosenIndex < 0 ? options.length - 1 : chosenIndex;
  options.forEach(({ element, ...placed }, index) => {
    element.setAttribute("role", "radio");
    element.setAttribute("aria-label", dotDescription(placed));
    element.setAttribute("aria-checked", String(placed.dot.key === chosenDot));
    element.setAttribute("tabindex", index === tabStop ? "0" : "-1");
    element.addEventListener("focus", () => choice.showAt(placed.x));
    element.addEventListener("blur", choice.hide);
    element.addEventListener("keydown", (event) => pressKey(event, index));
  });
  svg.addEventListener("click", click);
  svg.setAttribute("role", "radiogroup");
  svg.setAttribute("aria-label", `${choice.chartName}. Use as setas para percorrer os pontos e Enter para escolher um.`);
  // The plot is itself a named tab stop in other charts. Here the dots are, and two would be read twice.
  plot.tabIndex = -1;
  plot.removeAttribute("role");
  plot.removeAttribute("aria-label");

  const focusedIndex = options.findIndex(({ dot }) => dot.key === focusedKey);
  if (focusedIndex >= 0) moveFocus(focusedIndex);
}
