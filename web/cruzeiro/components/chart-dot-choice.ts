import { nearestDotIndex } from "../domain/chart-line";
import { makeChoosable } from "./chart-choice";
import { pointInDrawing } from "./chart-pointer";
import type { ChooseDot } from "./chart-settings";
import type { PlacedDot } from "./chart-marks";
import { dotDescription } from "./chart-readouts";

/** Farthest a click may land from a dot and still choose it. It gives a small dot the target of a 44 px button. */
const CLICK_REACH = 22;

type DotChoice = {
  /** What the chart shows, for its accessible name. */
  chartName: string;
  /** The width in which the dots are placed. The page may show the drawing narrower. */
  width: number;
  /** Set by the `keepsScale` of the measures. The page then never shows it narrower. */
  keepsScale?: boolean;
  dots: PlacedDot[];
  chosenDot?: string;
  onChooseDot: ChooseDot;
  /** Show and hide the values at a horizontal position. */
  showAt: (x: number) => void;
  hide: () => void;
};

/** Let people choose one of the dots of a drawing. A click beside a dot chooses the nearest one within reach. */
export function makeDotsChoosable(plot: HTMLElement, svg: SVGSVGElement, choice: DotChoice, focusedKey: string | null) {
  const { chartName, dots, chosenDot, onChooseDot, showAt, hide } = choice;
  const elements = new Map([...svg.querySelectorAll<SVGCircleElement>("[data-dot]")].map((circle) => [circle.getAttribute("data-dot"), circle]));
  const options = [...dots]
    .sort((first, second) => first.x - second.x || first.y - second.y)
    .map((placed) => ({ key: placed.dot.key, element: elements.get(placed.dot.key)!, spoken: dotDescription(placed), x: placed.x }));

  function dotNear(event: MouseEvent): string | undefined {
    const { x, y, scale } = pointInDrawing(svg, event, choice);
    const nearest = dots[nearestDotIndex(dots, x, y)];
    return Math.hypot(nearest.x - x, nearest.y - y) <= CLICK_REACH * scale ? nearest.dot.key : undefined;
  }

  const groupName = `${chartName}. Use as setas para percorrer os pontos e Enter para escolher um.`;
  makeChoosable(plot, svg, { options, chosenKey: chosenDot, groupName, optionNear: dotNear, onChoose: onChooseDot, showAt, hide }, focusedKey);
}
