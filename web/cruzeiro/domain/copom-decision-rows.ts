// The published table of Copom decisions and its checks. Only the server reads it: the checks bring a validation library that the browser must not download.
import { z } from "zod";
import type { Mart } from "../../server/snapshot";
import { isOpenMart, publishedDate } from "./published-table";

/** Columns read from the open mart of Copom decisions. */
export const COPOM_DECISION_COLUMNS = ["meeting", "meeting_date", "effective_date", "selic_target", "previous_target", "in_force_since"];

const decisionSchema = z.object({
  meeting: z.string(),
  meeting_date: publishedDate,
  effective_date: publishedDate,
  selic_target: z.number().finite(),
  previous_target: z.number().finite().nullable(),
  in_force_since: publishedDate.nullable(),
});

/**
 * One decision, from the first day it is in force. `meeting` is its name in the Focus survey, such as "R1/2027".
 * `in_force_since` is the start of the level, which later meetings may only have kept.
 */
export type CopomDecision = z.infer<typeof decisionSchema>;

/** The decisions are public only as the open table built from the central bank's Selic target alone. */
export function isCopomDecisionMart(mart: Mart): boolean {
  return isOpenMart(mart, "mart_copom_decisions", ["selic_meta"]);
}

/** Validate the decisions at the boundary, in the order they came into force. */
export function parseCopomDecisions(rows: Record<string, unknown>[]): CopomDecision[] {
  return rows.map((row) => decisionSchema.parse(row)).sort((first, second) => first.effective_date.localeCompare(second.effective_date));
}
