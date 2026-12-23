import { z } from "zod";
import type { Mart } from "../../server/snapshot";
import type { DecisionMark } from "../components/chart-settings";
import { basisPointChange, basisPointUnit, dateLabel, formatValue, signedPoints } from "./numbers";

/** Columns read from the open mart of Copom decisions. */
export const COPOM_DECISION_COLUMNS = ["effective_date", "selic_target", "previous_target", "in_force_since"];

const date = z.preprocess((value) => (value instanceof Date ? value.toISOString().slice(0, 10) : value), z.iso.date());
const decisionSchema = z.object({
  effective_date: date,
  selic_target: z.number().finite(),
  previous_target: z.number().finite().nullable(),
  in_force_since: date.nullable(),
});

/** One decision, from the first day it is in force. `in_force_since` is the start of the level, which later meetings may only have kept. */
export type CopomDecision = z.infer<typeof decisionSchema>;

/** The decisions are public only as the open table built from the central bank's Selic target alone. */
export function isCopomDecisionMart(mart: Mart): boolean {
  return mart.name === "mart_copom_decisions" && mart.redistribution === "open" && mart.download === true && mart.inputs?.length === 1 && mart.inputs[0] === "selic_meta";
}

/** Validate the decisions at the boundary, in the order they came into force. */
export function parseCopomDecisions(rows: Record<string, unknown>[]): CopomDecision[] {
  return rows.map((row) => decisionSchema.parse(row)).sort((first, second) => first.effective_date.localeCompare(second.effective_date));
}

/** The Selic target in force on a day. A decision counts from its first day in force, not from the evening of the meeting. */
export function selicTargetSentence(decisions: CopomDecision[], day: string): string {
  const decision = decisions.findLast(({ effective_date }) => effective_date <= day);
  if (!decision) return "Selic meta: sem dado de decisão anterior neste arquivo.";
  const since = decision.in_force_since ? ` desde ${dateLabel(decision.in_force_since)}` : "";
  return `Selic meta: ${formatValue("percent", decision.selic_target)}${since}, objetivo do Copom para a taxa básica.`;
}

/** The decisions that came into force between two days, as a chart marks them. One without the rate before it has no change to show. */
export function decisionMarks(decisions: CopomDecision[], firstDay: string, lastDay: string): DecisionMark[] {
  return decisions.flatMap(({ effective_date, selic_target, previous_target }) => {
    const change = basisPointChange(selic_target, previous_target);
    if (change === null || effective_date < firstDay || effective_date > lastDay) return [];
    return [{ date: effective_date, change, detail: `Copom: Selic meta ${formatValue("percent", selic_target)}, ${signedPoints(change)} ${basisPointUnit(change)}.` }];
  });
}
