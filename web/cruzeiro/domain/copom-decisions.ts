import { encodeHistoryDays, decodeHistoryDays } from "./history-days";
import { z } from "zod";
import type { Mart } from "../../server/snapshot";
import type { DecisionMark } from "../components/chart-settings";
import { basisPointChange, basisPointText, dateLabel, rateText } from "./numbers";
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

/** What a page says when the rate of a new decision has not reached the central bank's series yet. */
export const TARGET_NOT_PUBLISHED = "A Selic meta em vigor neste dia ainda não estava publicada.";
const NEWER_DECISION_UNCHECKED = "Não foi possível verificar agora se há uma decisão mais recente.";
const NO_DECISION = "As decisões do Copom não têm dado para este dia.";
export const DECISIONS_UNAVAILABLE = "As decisões do Copom não estão disponíveis agora.";

/**
 * The day of the first meeting already held whose rate is not known, or null. A decision enters its table only with its rate, so the
 * meeting is found among the dates that the calendar had announced. Without any known decision there is nothing to be late.
 */
export function meetingWithoutRate(decisions: CopomDecision[], meetingDates: (string | null)[], lastDay: string): string | null {
  const lastKnown = decisions.at(-1)?.meeting_date;
  if (!lastKnown) return null;
  const held = meetingDates.filter((date) => date !== null && date > lastKnown && date < lastDay);
  return held.sort()[0] ?? null;
}

/** The decision in force on a day, or why it is not known. */
export type SelicInForce = { decision: CopomDecision; missingReason: null } | { decision: null; missingReason: string };

/**
 * The decision in force on a day. After a meeting whose rate is not known, the rate of the one before is not in force any more. On the day of the meeting it still is.
 * Null decisions could not be read, which is not the same as having none.
 */
export function selicInForce(decisions: CopomDecision[] | null, undecidedMeeting: string | null, day: string): SelicInForce {
  if (!decisions) return { decision: null, missingReason: DECISIONS_UNAVAILABLE };
  if (undecidedMeeting !== null && day > undecidedMeeting) return { decision: null, missingReason: TARGET_NOT_PUBLISHED };
  const decision = decisions.findLast(({ effective_date }) => effective_date <= day);
  return decision ? { decision, missingReason: null } : { decision: null, missingReason: NO_DECISION };
}

/** What a release says about the Copom: its decisions, and the days of the meetings that the Focus survey names. Either is null when it could not be read. */
export type CopomDecisions = { decisions: CopomDecision[] | null; meetingDates: string[] | null };

/** The decision in force, and whether a newer one may be missing because the meeting dates could not be read. */
export type CheckedSelic = SelicInForce & { mayBeOutdated: boolean };

/** The decision in force on a day of a page that reads only the decisions and the meeting dates of a release. A decision followed by another known one needs no check. */
export function selicOnDay({ decisions, meetingDates }: CopomDecisions, day: string): CheckedSelic {
  const selic = selicInForce(decisions, meetingWithoutRate(decisions ?? [], meetingDates ?? [], day), day);
  return { ...selic, mayBeOutdated: meetingDates === null && selic.decision !== null && selic.decision === decisions?.at(-1) };
}

/** What a page says of the Selic target in force, in its own words, or why the target is not known. A decision counts from its first day in force, not from the evening of the meeting. */
function selicSentence({ decision, missingReason, mayBeOutdated }: CheckedSelic, describe: (decision: CopomDecision) => string): string {
  if (missingReason === NO_DECISION) return "Selic meta: sem dado de decisão anterior neste arquivo.";
  if (!decision) return `Selic meta: sem dado. ${missingReason}`;
  return mayBeOutdated ? `${describe(decision)} ${NEWER_DECISION_UNCHECKED}` : describe(decision);
}

/** The target and the day on which its level began, which may be some meetings ago. */
export function selicLevelSentence(selic: CheckedSelic): string {
  return selicSentence(selic, ({ selic_target, in_force_since }) => {
    const since = in_force_since ? ` desde ${dateLabel(in_force_since)}` : "";
    return `Selic meta: ${rateText(selic_target)}${since}, objetivo do Copom para a taxa básica.`;
  });
}

/** The target and the meeting that decided it, which may only have kept the level. */
export function selicMeetingSentence(selic: CheckedSelic): string {
  return selicSentence(
    selic,
    ({ selic_target, meeting_date }) => `Selic meta: ${rateText(selic_target)}, decidida em ${dateLabel(meeting_date)} (Banco Central). É o objetivo do Copom para a taxa básica.`,
  );
}

/** What a chart that starts on a day does not know about the decisions, or an empty text when it knows all of them. Null decisions could not be read. */
export function decisionCoverageNote(decisions: CopomDecision[] | null, firstDay: string): string {
  if (!decisions) return DECISIONS_UNAVAILABLE;
  const [first] = decisions;
  if (!first) return "Decisões do Copom: sem dado.";
  return firstDay < first.effective_date ? `Decisões do Copom: sem dado antes de ${dateLabel(first.effective_date)}.` : "";
}

/** The decisions that came into force between two days, as a chart marks them. One without the rate before it has no change to show. Null decisions could not be read, which `decisionCoverageNote` says. */
export function decisionMarks(decisions: CopomDecision[] | null, firstDay: string, lastDay: string): DecisionMark[] {
  return (decisions ?? []).flatMap(({ effective_date, selic_target, previous_target }) => {
    const change = basisPointChange(selic_target, previous_target);
    if (change === null || effective_date < firstDay || effective_date > lastDay) return [];
    return [{ date: effective_date, change, detail: decisionDetail(selic_target, change) }];
  });
}

export type EncodedDecisionMarks = { days: string; changes: number[]; targets: number[] };

/** Send only the dates and numbers needed to recreate the visible decision annotations. */
export function encodeDecisionMarks(decisions: CopomDecision[] | null, firstDay: string, lastDay: string): EncodedDecisionMarks {
  const marks = (decisions ?? []).flatMap((decision) => decisionMarks([decision], firstDay, lastDay).map((mark) => ({ ...mark, target: decision.selic_target })));
  return { days: encodeHistoryDays(marks.map((mark) => mark.date)), changes: marks.map((mark) => mark.change), targets: marks.map((mark) => mark.target) };
}

export function decodeDecisionMarks(encoded: EncodedDecisionMarks): DecisionMark[] {
  return decodeHistoryDays(encoded.days).map((date, index) => ({ date, change: encoded.changes[index], detail: decisionDetail(encoded.targets[index], encoded.changes[index]) }));
}

function decisionDetail(target: number, change: number): string {
  return `Copom: Selic meta ${rateText(target)}, ${basisPointText(change)}.`;
}
