import type { Point } from "./numbers";
import type { CurveDay } from "./rate-curve";

/** The rate that the curve charges from one maturity to the next. */
export type ForwardStep = { key: string; start: string; end: string; rate: number };

/** The steps of a day. Each one starts at the previous maturity that has a forward rate, and the first at the trade date. */
export function forwardSteps({ day, instruments }: CurveDay): ForwardStep[] {
  let start = day;
  return instruments
    .filter(({ forwardRate }) => forwardRate !== null)
    .sort((first, second) => first.maturity.localeCompare(second.maturity))
    .map(({ key, maturity, forwardRate }) => {
      const step = { key, start, end: maturity, rate: forwardRate! };
      start = maturity;
      return step;
    });
}

/** The steps of an earlier day that end at a bond or contract of the chosen day, from the chosen day on. */
export function earlierForwardSteps(chosen: CurveDay, earlier: CurveDay | undefined): ForwardStep[] {
  if (!earlier) return [];
  const chosenKeys = new Set(forwardSteps(chosen).map(({ key }) => key));
  return forwardSteps(earlier)
    .filter(({ key, end }) => chosenKeys.has(key) && end > chosen.day)
    .map((step) => ({ ...step, start: step.start < chosen.day ? chosen.day : step.start }));
}

/** The points of a stepped line through the steps. A stretch that no step covers is a gap, because its rate is not known. */
export function stepPoints(steps: ForwardStep[]): Point[] {
  return steps.flatMap(({ start, end, rate }, index): Point[] => {
    const next = steps[index + 1];
    if (next?.start === end) return [[start, rate]];
    const closing: Point[] = [
      [start, rate],
      [end, rate],
    ];
    return next ? [...closing, [end, NaN]] : closing;
  });
}
