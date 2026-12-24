import type { CopomDecision } from "./copom-decisions";
import type { EveChance, SurveyRow } from "./copom-rows";
import { chanceReason, OPTIONS_UNAVAILABLE } from "./missing-expectations";
import { basisPointChange, shortDateLabel } from "./numbers";

/** The page lists this many decisions. */
export const SHOWN_DECISIONS = 8;

/** A decision beside what was expected of it on its eve. */
export type DecisionEve = {
  meeting: string;
  date: string;
  target: number;
  /** In basis points, or null for the first known decision. */
  change: number | null;
  /** The median of the last survey published before the day of the meeting. */
  median: number | null;
  chance: number | null;
  chanceMissing: string | null;
};

/** The median for a meeting in the last survey that was public before its day. */
function medianBefore(surveys: SurveyRow[], { meeting, meeting_date }: CopomDecision): number | null {
  const published = surveys.filter((survey) => survey.meeting === meeting && survey.publishedDay < meeting_date);
  const last = published.reduce<SurveyRow | null>((latest, survey) => (latest && latest.surveyDay > survey.surveyDay ? latest : survey), null);
  return last?.median ?? null;
}

/** Every decision taken after the first day of the page, in order. */
export function decisionEves(decisions: CopomDecision[], surveys: SurveyRow[], chances: EveChance[], firstDay: string): DecisionEve[] {
  return decisions
    .filter(({ meeting_date }) => meeting_date > firstDay)
    .map((decision) => {
      const eve = chances.find(({ meeting }) => meeting === decision.meeting);
      return {
        meeting: decision.meeting,
        date: decision.meeting_date,
        target: decision.selic_target,
        change: basisPointChange(decision.selic_target, decision.previous_target),
        median: medianBefore(surveys, decision),
        chance: eve?.chance ?? null,
        chanceMissing: eve ? eve.chanceMissing : "not_available",
      };
    });
}

/** The last decisions taken before a day, the newest first. */
export function evesBefore(eves: DecisionEve[], day: string): DecisionEve[] {
  return eves
    .filter(({ date }) => date < day)
    .slice(-SHOWN_DECISIONS)
    .reverse();
}

/** Whether the survey expected another rate. A decision without a survey is neither right nor wrong. */
export function missedDecision({ target, median }: DecisionEve): boolean {
  return median !== null && basisPointChange(target, median) !== 0;
}

/** How often the survey was right, in words. `unavailable` is the sentence of a source that could not be read: without it nothing is known of the decisions or of the survey. */
export function evesSummary(eves: DecisionEve[], unavailable: string | null): string {
  if (unavailable) return unavailable;
  if (!eves.length) return "Sem dado: as decisões com véspera disponível começam depois deste dia.";
  const known = eves.filter(({ median }) => median !== null);
  if (!known.length) return "Sem dado do Focus antes destas decisões.";
  const matches = known.filter((eve) => !missedDecision(eve)).length;
  if (known.length === 1) return `A mediana do Focus ${matches ? "coincidiu" : "não coincidiu"} com a Selic decidida na única reunião disponível até o dia escolhido.`;
  return `A mediana do Focus coincidiu com a Selic decidida em ${matches} das ${known.length} reuniões disponíveis até o dia escolhido.`;
}

/** Which day the two forecasts are from, and why a chance is missing. */
export function evesNote(eves: DecisionEve[], hasOptionsRelease: boolean): string {
  const source = "Focus e opções: último dia com dado antes de cada decisão.";
  if (!hasOptionsRelease) return `${source} ${OPTIONS_UNAVAILABLE}`;
  const missing = eves.filter(({ chance }) => chance === null).map(({ date, chanceMissing }) => `${shortDateLabel(date)}: ${chanceReason(chanceMissing)}`);
  return [source, ...missing].join(" ");
}
