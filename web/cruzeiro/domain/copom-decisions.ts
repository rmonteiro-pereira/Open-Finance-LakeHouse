import { z } from "zod";
import type { Mart } from "../../server/snapshot";
import type { DecisionMark } from "../components/chart-settings";
import { basisPointChange, basisPointText, dateLabel, rateText } from "./numbers";
import { isOpenMart, publishedDate } from "./published-table";

/** Columns read from the open mart of Copom decisions. */
export const COPOM_DECISION_COLUMNS = ["effective_date", "selic_target", "previous_target", "in_force_since"];

const decisionSchema = z.object({
  effective_date: publishedDate,
  selic_target: z.number().finite(),
  previous_target: z.number().finite().nullable(),
  in_force_since: publishedDate.nullable(),
});

/** One decision, from the first day it is in force. `in_force_since` is the start of the level, which later meetings may only have kept. */
export type CopomDecision = z.infer<typeof decisionSchema>;

/** The decisions are public only as the open table built from the central bank's Selic target alone. */
export function isCopomDecisionMart(mart: Mart): boolean {
  return isOpenMart(mart, "mart_copom_decisions", ["selic_meta"]);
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
  return `Selic meta: ${rateText(decision.selic_target)}${since}, objetivo do Copom para a taxa básica.`;
}

/** What a chart that starts on a day does not know about the decisions, or an empty text when it knows all of them. */
export function decisionCoverageNote(decisions: CopomDecision[], firstDay: string): string {
  const [first] = decisions;
  if (!first) return "Decisões do Copom: sem dado.";
  return firstDay < first.effective_date ? `Decisões do Copom: sem dado antes de ${dateLabel(first.effective_date)}.` : "";
}

/** The decisions that came into force between two days, as a chart marks them. One without the rate before it has no change to show. */
export function decisionMarks(decisions: CopomDecision[], firstDay: string, lastDay: string): DecisionMark[] {
  return decisions.flatMap(({ effective_date, selic_target, previous_target }) => {
    const change = basisPointChange(selic_target, previous_target);
    if (change === null || effective_date < firstDay || effective_date > lastDay) return [];
    return [{ date: effective_date, change, detail: `Copom: Selic meta ${rateText(selic_target)}, ${basisPointText(change)}.` }];
  });
}
