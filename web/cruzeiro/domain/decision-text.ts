import { number } from "./numbers";

/** The Selic moves in steps of a quarter of a point. */
const STEP = 25;

function actionText(change: number): string {
  if (change === 0) return "manter";
  return `${change < 0 ? "cortar" : "subir"} ${number(Math.abs(change) / 100)}`;
}

/** Whether a median fell between two decisions, because the answers are split. */
export function isBetweenDecisions(change: number | null): boolean {
  return change !== null && change % STEP !== 0;
}

/** A change of the Selic in basis points as a decision: "Manter", "Cortar 0,25" or "Entre manter e cortar 0,25". */
export function decisionText(change: number | null): string {
  if (change === null) return "sem dado";
  if (!isBetweenDecisions(change)) {
    const text = actionText(change);
    return text[0].toUpperCase() + text.slice(1);
  }
  const direction = Math.sign(change);
  const steps = Math.abs(change) / STEP;
  return `Entre ${actionText(direction * Math.floor(steps) * STEP)} e ${actionText(direction * Math.ceil(steps) * STEP)}`;
}

const PAST_ACTIONS: [RegExp, string][] = [
  [/^Manter/, "Manteve"],
  [/^Cortar/, "Cortou"],
  [/^Subir/, "Subiu"],
];

/** A decision that was taken: "Manteve" or "Cortou 0,25". */
export function takenDecisionText(change: number | null): string {
  return PAST_ACTIONS.reduce((text, [action, taken]) => text.replace(action, taken), decisionText(change));
}
