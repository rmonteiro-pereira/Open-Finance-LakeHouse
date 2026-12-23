// The Copom decisions that the rate pages mark and name, cached once per release.
import { cacheLife } from "next/cache";
import type { CopomDecisions } from "../cruzeiro/domain/copom-decisions";
import { SURVEY_TABLE } from "../cruzeiro/domain/copom-rows";
import { FAILED_READ_LIFE, readOrNull } from "./failed-read";
import { readCopomDecisions, readPublishedTable } from "./snapshot";

/**
 * The decisions of one release in the order they came into force, and the dates of the meetings, which tell when the rate of the last one is late.
 * A release from before their tables has none. A table that cannot be read is logged and tried again soon, and the pages go on without it.
 */
export async function getCopomDecisionsAt(manifestPath: string): Promise<CopomDecisions> {
  "use cache";
  cacheLife("max");
  const about = (table: string) => ({ event: "copom_table_unavailable", manifestPath, part: "decisions", table });
  // One after the other, because this is read behind the visitors when a release is prepared.
  const decisions = await readOrNull(() => readCopomDecisions(manifestPath), about("decisions"));
  const surveys = await readOrNull(() => readPublishedTable(manifestPath, SURVEY_TABLE), about("survey"));
  if (!decisions || !surveys) cacheLife(FAILED_READ_LIFE);
  const meetingDates = new Set((surveys ?? []).flatMap(({ date }) => date ?? []));
  return { decisions, meetingDates: [...meetingDates] };
}
