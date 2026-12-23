// Which release the Copom page shows. A new one is read for its first visitors before it takes the place of the previous one.
import { cacheLife } from "next/cache";
import { copomSources, meetingsAhead, surveyPublishedBy, yearEndMeeting, type CopomDay } from "../cruzeiro/domain/copom-day";
import { chosenChanceMeeting, chosenMeeting, openingDays } from "../cruzeiro/domain/copom-query";
import { chanceMeetings } from "../cruzeiro/domain/decision-chances";
import { getCopomDayAt, getCopomReleaseAt, getEffectiveSelicAt, getMeetingRecordAt, type CopomRelease } from "./copom-expectations";
import { preparedOrLatestPath, preparedReleasePath } from "./release-path";

async function currentCopomPath(): Promise<string> {
  "use cache";
  cacheLife("snapshot");
  return preparedReleasePath(prepareCopomPage);
}

/** The current release. The warm-up visits the page when the server starts, and then at intervals, so that a new release is noticed and read without a visitor. */
export async function getCopomReleasePath(): Promise<string> {
  return preparedOrLatestPath(currentCopomPath);
}

/** The meetings whose histories the page of a day opens with. */
function openingMeetings(shown: CopomDay): string[] {
  const meetings = meetingsAhead(shown);
  const opening = [chosenChanceMeeting({}, chanceMeetings(shown, meetings)), chosenMeeting({}, meetings, yearEndMeeting(shown.day))];
  return [...new Set(opening.flatMap((meeting) => meeting?.key ?? []))];
}

/** Read the last day, the days of every comparison and the two histories, and say whether all of them could be read. A read that failed does not stop the others. */
async function readOpening(manifestPath: string, release: CopomRelease): Promise<boolean> {
  const sources = copomSources(release);
  const read: CopomDay[] = [];
  for (const day of openingDays(release.days)) read.push(await getCopomDayAt(manifestPath, day, surveyPublishedBy(release.surveys, day)?.day ?? null, sources));
  let isComplete = read.every(({ hasFailed }) => !hasFailed);
  for (const meeting of openingMeetings(read[0])) {
    const { unavailable } = await getMeetingRecordAt(manifestPath, meeting, sources);
    if ((sources.focus && unavailable.focus) || (sources.b3 && unavailable.b3)) isComplete = false;
  }
  return isComplete;
}

/**
 * Read what the page opens with, and say whether the release can take the place of the previous one: every table on the opening page has to be readable.
 * There is one read at a time, because visitors share the turns of the requests to the store and must not find several of these before theirs.
 * A table that the release does not carry costs nothing, and a release without any is still a good one.
 */
async function prepareCopomPage(manifestPath: string): Promise<boolean> {
  const release = await getCopomReleaseAt(manifestPath);
  if (!release.days.length) return !release.hasFailed;
  // Only a note names the effective Selic, beside the estimates from B3's futures, so its failure does not hold the release back.
  if (release.tradeDays.length) await getEffectiveSelicAt(manifestPath, release.days[0]);
  const isComplete = await readOpening(manifestPath, release);
  return isComplete && !release.hasFailed;
}
