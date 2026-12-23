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

/** Whether the source that gives the days of the page could be read on this one: B3's estimates when the release carries them, otherwise Focus. */
function hasOpeningSource({ outlooks, forecasts }: CopomDay, isFromB3: boolean): boolean {
  return (isFromB3 ? outlooks : forecasts).length > 0;
}

/** Read the last day, the days of every comparison and the two histories, and say whether the page can open on the last day. A read that failed does not stop the others. */
async function readOpening(manifestPath: string, release: CopomRelease): Promise<boolean> {
  const sources = copomSources(release);
  const read: CopomDay[] = [];
  for (const day of openingDays(release.days)) read.push(await getCopomDayAt(manifestPath, day, surveyPublishedBy(release.surveys, day)?.day ?? null, sources));
  const [lastDay] = read;
  for (const meeting of openingMeetings(lastDay)) await getMeetingRecordAt(manifestPath, meeting, sources);
  return hasOpeningSource(lastDay, sources.b3);
}

/**
 * Read what the page opens with, and say whether the release can take the place of the previous one. Newer rates matter more than a complete page,
 * so only what the page cannot open without holds a release back. Any other part that could not be read is logged, and the page says that it is not available.
 * There is one read at a time, because visitors share the turns of the requests to the store and must not find several of these before theirs.
 * A table that the release does not carry costs nothing, and a release without any is still a good one.
 */
async function prepareCopomPage(manifestPath: string): Promise<boolean> {
  const release = await getCopomReleaseAt(manifestPath);
  if (!release.days.length) return !release.hasFailed;
  // Only a note names the effective Selic, beside the estimates from B3's futures.
  if (release.tradeDays.length) await getEffectiveSelicAt(manifestPath, release.days[0]);
  const hasLastDay = await readOpening(manifestPath, release);
  return release.canOpen && hasLastDay;
}
