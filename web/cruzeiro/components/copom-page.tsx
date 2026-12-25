import { encodeHistory } from "../domain/history-days";
import type { ReactNode } from "react";
import { getCopomDayAt, getCopomReleaseAt, getEffectiveSelicAt, getMeetingRecordAt, type CopomRelease } from "../../server/copom-expectations";
import { copomSources, meetingName, meetingsAhead, surveyPublishedBy, yearEndMeeting, type CopomDay, type CopomMeeting } from "../domain/copom-day";
import { decisionCoverageNote, encodeDecisionMarks, DECISIONS_UNAVAILABLE, selicInForce } from "../domain/copom-decisions";
import { copomFigures, type FigureDay } from "../domain/copom-figures";
import { copomNotes, targetGap } from "../domain/copom-notes";
import { chosenChanceMeeting, chosenMeeting, COPOM_DISTANCES, copomPageDays, copomPageQuery, distanceName, FIGURE_DISTANCES, readCopomChoices, type CopomChoices } from "../domain/copom-query";
import { copomOpeningSentence } from "../domain/copom-reading";
import { chanceCards, chanceMeetings } from "../domain/decision-chances";
import { evesBefore } from "../domain/decision-eves";
import { chanceHistory, meetingHistory, meetingHistoryNote, meetingSummary, type MeetingRecord } from "../domain/meeting-history";
import { comparedMeetingRows, dayMeetingRows, hasSplitMedian, missingDiNotes } from "../domain/meetings-table";
import { dayWithoutChances, dayWithoutFocus, FOCUS_UNAVAILABLE, OPTIONS_UNAVAILABLE } from "../domain/missing-expectations";
import { dateLabel } from "../domain/numbers";
import type { Query } from "../domain/query";
import { parsePinnedDays, publishedDayBefore, selectDay, type DaySelection } from "../domain/rate-page-query";
import { comparedMeetings, dayPath, manyPaths } from "../domain/selic-path";
import { CalculationNotes } from "./calculation-notes";
import { ChanceHistoryCard } from "./chance-history-card";
import { ChancesCard } from "./chances-card";
import { CopomControls } from "./copom-controls";
import { CopomMain, MeetingsCard, DecisionEvesCard } from "./copom-main";
import { DayNotice, DayState, EmptyDay } from "./day-control";
import { HistorySummary } from "./history-summary";
import { MeetingChoice } from "./meeting-choice";
import { MeetingHistoryCard } from "./meeting-history-card";
import { RateNumbers } from "./rate-numbers";
import { RateScreen } from "./rate-screen";
import { RateText } from "./rate-text";
import type { SelicPathProps } from "./selic-path-card";
import { UrlState } from "./url-controls";

const UNITS_NOTE = "Copom: comitê do Banco Central que decide a Selic, a taxa básica. Taxas em % ao ano; 1 ponto-base é 0,01 ponto percentual.";

/** The chosen day with everything that its results are made of. */
type CopomResults = {
  release: CopomRelease;
  choices: CopomChoices;
  shown: CopomDay;
  /** The days compared on the chart, the chosen one first. */
  compared: CopomDay[];
  pinned: string[];
  /** The day that the chances are compared with, or nothing before the first one. */
  chanceDay?: CopomDay;
  /** The last meeting of the next year, whose rate the headlines name. */
  yearEnd: string;
  selic: number | null;
  meetings: CopomMeeting[];
  /** The meetings that the chart and the table list, which are fewer when only the DI is compared. */
  listed: CopomMeeting[];
  chosen: CopomMeeting;
  chosenRecord: MeetingRecord;
  /** The meeting whose chances are followed day by day. Absent on a day without options. */
  chances?: { meeting: CopomMeeting; record: MeetingRecord };
};

/** Why another day is on screen, or an empty text. Without B3's data the days are those on which a survey came out. */
function closedDayText(selection: DaySelection, { tradeDays }: CopomRelease): string {
  if (!selection.hasData || selection.day === selection.requested) return "";
  if (!tradeDays.length) return `Sem pesquisa publicada em ${dateLabel(selection.requested)}. Mostramos a publicação anterior: ${dateLabel(selection.day)}.`;
  return `Sem pregão em ${dateLabel(selection.requested)}. Mostramos o último dia disponível: ${dateLabel(selection.day)}.`;
}

/** Which day each source is from. */
function closingText(shown: CopomDay): string {
  const { day, surveyDay, outlooks } = shown;
  const published = surveyDay ? `Focus de ${dateLabel(surveyDay)}: pesquisa do Banco Central com o mercado.` : "Focus: sem pesquisa publicada até este dia.";
  const survey = dayWithoutFocus(shown) ?? published;
  return outlooks.length ? `${survey} DI futuro e opções da B3 de ${dateLabel(day)}.` : survey;
}

function emptyReason({ requested }: DaySelection, { days, surveys, tradeDays }: CopomRelease): string {
  const reason = `Sem dado em ${dateLabel(requested)}.`;
  if (!tradeDays.length) return `${reason} A primeira pesquisa do Focus saiu em ${dateLabel(days[0])}.`;
  const firstSurvey = surveys.length ? `Focus começa em ${dateLabel(surveys[0].day)}; ` : "";
  return `${reason} ${firstSurvey}DI e opções começam em ${dateLabel(tradeDays[0])}.`;
}

/** The chart of the path, for one day or for several. */
function pathProps({ release, choices, shown, compared, pinned, selic, listed, chosen }: CopomResults): SelicPathProps {
  if (choices.view === "one") return { view: "one", path: dayPath(shown, listed, release.decisions, selic), chosenMeeting: chosen.key };
  const distances = COPOM_DISTANCES.map(([distance]) => ({
    distance,
    day: publishedDayBefore(shown.day, Number(distance), release.days),
    isOn: choices.distances.includes(distance),
  }));
  return {
    view: "many",
    kind: choices.kind,
    paths: manyPaths(choices.kind, compared, listed),
    compared: { days: compared.map(({ day }) => day), distances, pinned },
    chosenMeeting: chosen.key,
  };
}

function Meetings({ choices, shown, compared, selic, listed, chosen }: CopomResults) {
  const table =
    choices.view === "one"
      ? { view: "one" as const, rows: dayMeetingRows(shown, listed, selic) }
      : { view: "many" as const, days: compared.map(({ day }) => day), rows: comparedMeetingRows(choices.kind, compared, listed, selic) };
  return <MeetingsCard table={table} chosen={chosen.key} hasSplitMedian={hasSplitMedian(shown, listed, selic)} notes={missingDiNotes(shown, listed)} />;
}

/** The chances of the next meetings, and how those of one of them moved. */
function Chances({ shown, chanceDay, meetings, chances }: CopomResults) {
  const missingReason = dayWithoutChances(shown);
  const priced = chanceMeetings(shown, meetings);
  return (
    <>
      <ChancesCard missingReason={missingReason} meetings={priced} cards={missingReason ? [] : chanceCards(shown, chanceDay, priced)} day={shown.day} earlierDay={chanceDay?.day} />
      {chances && (
        <ChanceHistoryCard
          chosen={chances.meeting}
          meetings={missingReason ? [] : priced}
          history={encodeHistory(chanceHistory(chances.record, shown.day))}
          missingReason={chances.record.unavailable.b3 ? OPTIONS_UNAVAILABLE : null}
        />
      )}
    </>
  );
}

/** Why the table of past decisions has no decision or no survey, or null when the release has both. */
function evesUnavailable(release: CopomRelease): string | null {
  if (!release.decisions) return DECISIONS_UNAVAILABLE;
  return copomSources(release).focus ? null : FOCUS_UNAVAILABLE;
}

/** The history of one meeting beside the last decisions. */
function MeetingHistories({ release, choices, shown, listed, chosen, chosenRecord }: CopomResults) {
  const { day } = shown;
  const history = meetingHistory(chosenRecord, release.tradeDays, day, choices.period);
  const firstDay = history.days[0] ?? day;
  const header = (
    <>
      <MeetingChoice chosen={chosen} meetings={listed} period={choices.period} />
      <HistorySummary id="meeting-summary" items={meetingSummary(history)} emptyText="Focus: sem dado desta reunião no período." />
    </>
  );
  return (
    <div className="copom-more">
      <MeetingHistoryCard
        header={header}
        history={encodeHistory(history)}
        note={meetingHistoryNote(chosen, meetingName(chosen), chosenRecord.unavailable)}
        decisions={encodeDecisionMarks(release.decisions, firstDay, day)}
        decisionNote={decisionCoverageNote(release.decisions, firstDay)}
      />
      <DecisionEvesCard eves={evesBefore(release.eves, day)} unavailable={evesUnavailable(release)} hasOptionsRelease={copomSources(release).b3} />
    </div>
  );
}

/** Whether the page has anything of B3 to show, which its footer then credits. The chances on the eve of past decisions can be there without the days of B3. */
function creditedSource({ tradeDays, eves }: CopomRelease): "b3" | "focus" {
  return tradeDays.length || eves.some(({ chance }) => chance !== null) ? "b3" : "focus";
}

/** The page of a release without Focus and without B3's data, or of one that could not be read. The tabs lead to the other rate pages. */
function NoExpectations({ hasFailed }: { hasFailed: boolean }) {
  const closing = hasFailed ? "Focus, DI futuro e opções: não foi possível ler as previsões agora." : "Focus, DI futuro e opções: sem dado nesta publicação.";
  const reading = hasFailed ? "Tente de novo em alguns minutos." : "As previsões para o Copom não vieram nesta publicação.";
  return (
    <RateScreen current="copom" source="focus" closing={closing} reading={reading}>
      {null}
    </RateScreen>
  );
}

/** Read each day once, all of them at the same time, with the survey that was public on it. */
async function readCopomDays(releasePath: string, release: CopomRelease, days: string[]): Promise<Map<string, CopomDay>> {
  const sources = copomSources(release);
  const read = await Promise.all(days.map((day) => getCopomDayAt(releasePath, day, surveyPublishedBy(release.surveys, day)?.day ?? null, sources)));
  return new Map(read.map((day) => [day.day, day]));
}

type WithoutResultsProps = {
  release: CopomRelease;
  selection: DaySelection;
  choices: CopomChoices;
  pinned: string[];
  closing: string;
  reading: string;
  /** Takes the place of the results on a day without data. A day that could not be read has none. */
  empty?: ReactNode;
};

/** A day that has nothing to show. The controls stay where they are on every other day, so the reader can choose another one and keeps the keyboard focus. */
function WithoutResults({ release, selection, choices, pinned, closing, reading, empty }: WithoutResultsProps) {
  // Only the day without data has an approved screen, and that one keeps no words whole.
  const isEmptyDay = empty !== undefined;
  return (
    <UrlState query={copomPageQuery(selection, pinned, choices)}>
      <DayState selection={selection} notice="">
        <RateScreen current="copom" source={creditedSource(release)} closing={closing} reading={reading} wordsMayBreak={isEmptyDay}>
          {null}
          <Units wordsMayBreak={isEmptyDay} />
          <div>
            <CopomMain controls={<Controls choices={choices} />} empty={empty} />
          </div>
        </RateScreen>
      </DayState>
    </UrlState>
  );
}

function Units({ wordsMayBreak }: { wordsMayBreak?: boolean }) {
  return (
    <p className="meta units">
      <RateText wordsMayBreak={wordsMayBreak}>{UNITS_NOTE}</RateText>
    </p>
  );
}

function Controls({ choices }: { choices: CopomChoices }) {
  return (
    <>
      <CopomControls view={choices.view} chanceDistance={choices.chanceDistance} />
      <DayNotice />
    </>
  );
}

/** The five numbers, with how each moved since a week and a month before. */
function Figures({ days, results }: { days: Map<string, CopomDay>; results: CopomResults }) {
  const { release, shown, yearEnd, meetings } = results;
  function selicOn(day: string) {
    const { decision, missingReason } = selicInForce(release.decisions, release.undecidedMeeting, day);
    return decision ? { selic: { rate: decision.selic_target, meetingDate: decision.meeting_date } } : { selic: null, selicMissing: missingReason };
  }
  function dayBefore(calendarDays: number): FigureDay {
    const copom = days.get(publishedDayBefore(shown.day, calendarDays, release.days) ?? "");
    return copom ? { copom, ...selicOn(copom.day) } : {};
  }
  const figures = copomFigures({
    shown: { copom: shown, ...selicOn(shown.day) },
    weekBefore: dayBefore(FIGURE_DISTANCES.week),
    monthBefore: dayBefore(FIGURE_DISTANCES.month),
    next: meetings[0],
    yearEnd,
  });
  return <RateNumbers figures={figures} />;
}

function openingSentence({ yearEnd, choices, shown, chanceDay, meetings, selic }: CopomResults): string {
  return copomOpeningSentence({ shown, selic, meetings, yearEnd, earlier: chanceDay, distance: distanceName(choices.chanceDistance) });
}

type CopomDayPageProps = {
  releasePath: string;
  release: CopomRelease;
  query: Query;
  choices: CopomChoices;
  pinned: string[];
  selection: DaySelection & { hasData: true };
};

/** The history of the chosen meeting, and that of the meeting whose chances are followed. */
async function readRecords(releasePath: string, release: CopomRelease, chosen: CopomMeeting, chanceMeeting?: CopomMeeting): Promise<Pick<CopomResults, "chosenRecord" | "chances">> {
  const sources = copomSources(release);
  const [chanceRecord, chosenRecord] = await Promise.all([chanceMeeting && getMeetingRecordAt(releasePath, chanceMeeting.key, sources), getMeetingRecordAt(releasePath, chosen.key, sources)]);
  return { chosenRecord, chances: chanceMeeting && chanceRecord && { meeting: chanceMeeting, record: chanceRecord } };
}

/** Everything that the results of a published day are made of, or null when nothing of the day could be read. */
async function readResults({ releasePath, release, query, choices, pinned, selection }: CopomDayPageProps): Promise<{ results: CopomResults; days: Map<string, CopomDay> } | null> {
  const wanted = copomPageDays(choices, selection.day, pinned, release.days);
  const days = await readCopomDays(releasePath, release, wanted.all);
  const shown = days.get(selection.day)!;
  // A published day has a survey or B3's data, so a day without both is one whose tables all failed.
  if (!shown.forecasts.length && !shown.outlooks.length) return null;
  const compared = wanted.compared.map((day) => days.get(day)!);
  const meetings = meetingsAhead(shown);
  const withRates = choices.view === "many" ? comparedMeetings(choices.kind, compared, meetings) : meetings;
  // When no day has an estimate from the DI the table still lists the meetings, each without data.
  const listed = withRates.length ? withRates : meetings;
  const yearEnd = yearEndMeeting(selection.day);
  // Every day lists meetings up to the second year after it, so there is always one to choose.
  const chosen = chosenMeeting(query, listed, yearEnd)!;
  const records = await readRecords(releasePath, release, chosen, chosenChanceMeeting(query, chanceMeetings(shown, meetings)));
  const results: CopomResults = {
    release,
    choices,
    shown,
    compared,
    pinned,
    chanceDay: days.get(publishedDayBefore(selection.day, Number(choices.chanceDistance), release.days) ?? ""),
    yearEnd,
    selic: selicInForce(release.decisions, release.undecidedMeeting, selection.day).decision?.selic_target ?? null,
    meetings,
    listed,
    chosen,
    ...records,
  };
  return { results, days };
}

/** The gap between the target and the effective Selic, which only the note about the estimate from the DI names. */
async function readTargetGap(releasePath: string, { days, decisions, undecidedMeeting, tradeDays }: CopomRelease, day: string): Promise<number | null> {
  // While the new target is not published, the gap would compare the effective rate with the old one.
  if (!tradeDays.length || !decisions || !selicInForce(decisions, undecidedMeeting, day).decision) return null;
  return targetGap(decisions, await getEffectiveSelicAt(releasePath, days[0]), day);
}

/** The page of a published day. */
async function CopomDayPage(props: CopomDayPageProps) {
  const { releasePath, release, choices, pinned, selection } = props;
  const [read, gap] = await Promise.all([readResults(props), readTargetGap(releasePath, release, selection.day)]);
  if (!read) {
    const closing = `Não foi possível ler agora as previsões de ${dateLabel(selection.day)}.`;
    return <WithoutResults release={release} selection={selection} choices={choices} pinned={pinned} closing={closing} reading="Tente de novo em alguns minutos ou escolha outro dia." />;
  }
  const { results, days } = read;
  const { shown, chosen, chances } = results;
  return (
    <UrlState query={copomPageQuery(selection, pinned, choices, { meeting: chosen, chance: chances?.meeting })}>
      <DayState selection={selection} notice={closedDayText(selection, release)}>
        <RateScreen current="copom" source={creditedSource(release)} closing={closingText(shown)} reading={openingSentence(results)}>
          <Figures days={days} results={results} />
          <Units />
          <div id="copom-results">
            <CopomMain controls={<Controls choices={choices} />} path={pathProps(results)} meetingsCard={<Meetings {...results} />} />
            <Chances {...results} />
            <MeetingHistories {...results} />
            <CalculationNotes notes={copomNotes({ shown, gap, surveys: release.surveys, tradeDays: release.tradeDays })} />
          </div>
        </RateScreen>
      </DayState>
    </UrlState>
  );
}

/** What the Copom is expected to do at each meeting ahead. The server reads the days and the histories on screen, and sends only what the page shows. */
export async function CopomPage({ releasePath, query }: { releasePath: string; query: Query }) {
  const release = await getCopomReleaseAt(releasePath);
  const choices = readCopomChoices(query);
  const selection = selectDay(query, release.days);
  if (!selection) return <NoExpectations hasFailed={release.hasFailed} />;
  const pinned = parsePinnedDays(query, release.days);
  if (!selection.hasData) {
    const closing = `Sem dado em ${dateLabel(selection.requested)}.`;
    const empty = <EmptyDay reason={emptyReason(selection, release)} />;
    return <WithoutResults release={release} selection={selection} choices={choices} pinned={pinned} closing={closing} reading="Escolha um dia com dados publicados." empty={empty} />;
  }
  return <CopomDayPage releasePath={releasePath} release={release} query={query} choices={choices} pinned={pinned} selection={selection} />;
}
