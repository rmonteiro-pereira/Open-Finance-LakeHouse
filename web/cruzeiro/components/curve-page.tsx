import type { ReactNode } from "react";
import { getCopomDecisionsAt } from "../../server/copom-decisions";
import { getCurveDayAt, getCurveHistoryAt, getCurveReleasesAt, type CurveRelease, type CurveSourceRelease } from "../../server/rate-curve";
import { decisionCoverageNote, decisionMarks, selicTargetSentence, type CopomDecision } from "../domain/copom-decisions";
import { curveFigures, type CurveFigure } from "../domain/curve-figures";
import { curveSummary, maturityHistory, PERIODS_BY_SOURCE, slopeHistory, type InstrumentDay } from "../domain/curve-history";
import { calculationNotes } from "../domain/curve-notes";
import { chosenPoint, curvePageQuery, pointsOfEveryDay, readCurveChoices, type CurveChoices } from "../domain/curve-query";
import { curveOpeningSentence } from "../domain/curve-reading";
import { MISSING_REAL_REASON, SOURCE_TEXTS } from "../domain/curve-source-texts";
import { earlierForwardSteps, forwardSteps } from "../domain/forward-steps";
import { contractColumns } from "../domain/futures-contracts";
import { dateLabel, shortDateLabel, shortMonthLabel } from "../domain/numbers";
import type { Query } from "../domain/query";
import { curvePoints, lacksRealContracts, type CurveDay, type CurveName, type CurvePoint, type CurveSource } from "../domain/rate-curve";
import {
  closedDayNotice,
  comparedDays,
  COMPARISON_DISTANCES,
  parsePinnedDays,
  publishedDayBefore,
  selectDay,
  type ComparisonDistance,
  type DaySelection,
} from "../domain/rate-page-query";
import { CalculationNotes } from "./calculation-notes";
import { CurveControls } from "./curve-controls";
import type { DayPoints } from "./curve-days-table";
import { CurveMarket, type MarketView } from "./curve-market";
import { CurveNumbers } from "./curve-numbers";
import { CurveTermsTable } from "./curve-terms-table";
import { DayNotice, DayState, EmptyDay } from "./day-control";
import { FuturesContracts } from "./futures-contracts";
import { HistoriesRow } from "./histories-row";
import { HistorySummary } from "./history-summary";
import { MaturityChoice } from "./maturity-choice";
import { RateScreen } from "./rate-screen";
import { RateText } from "./rate-text";
import { SlopeRow } from "./slope-row";
import { SlopesCard } from "./slopes-card";
import { UrlState } from "./url-controls";

/** The comparison that the opening sentence and the forward rates use when the reader turned every one off. */
const FALLBACK_DISTANCE: ComparisonDistance = "30";

const NO_HISTORY = "Sem dado neste intervalo.";

/** The chosen day with everything that its results are made of. */
type CurveResults = {
  release: CurveRelease;
  choices: CurveChoices;
  day: CurveDay;
  /** The day a number of calendar days before the chosen one, or nothing before the first of the source. */
  dayBefore: (calendarDays: number) => CurveDay | undefined;
  /** The bonds or contracts that the main chart draws on the chosen curve, whose history can be shown. */
  points: CurvePoint[];
  chosen?: CurvePoint;
  /** The history of the chosen bond or contract. */
  quotes: InstrumentDay[];
  /** Why the day has no real rate at all, when that is known. */
  missingRealReason: string | null;
};

type CurveFrameProps = {
  /** Null when the source has no published day. */
  selection: DaySelection | null;
  choices: CurveChoices;
  pinned: string[];
  chosenKey: string;
  /** Why another day is on screen, or an empty text. */
  notice: string;
  /** The line under the title. */
  closing: string;
  /** The opening sentence. */
  reading: string;
  figures: CurveFigure[] | null;
  shown: MarketView;
  /** The results under the main chart. */
  children?: ReactNode;
};

/** The frame of the page in every state. Its parts keep their order, so the control that changed the state is still there afterwards, with the keyboard focus. */
function CurveFrame({ selection, choices, pinned, chosenKey, notice, closing, reading, figures, shown, children }: CurveFrameProps) {
  const controls = { source: choices.source, view: choices.view, hasDays: selection !== null };
  return (
    <UrlState query={curvePageQuery(selection, pinned, choices, chosenKey)}>
      <DayState selection={selection} notice={notice}>
        <RateScreen current="curva" source={choices.source} closing={closing} reading={reading}>
          {figures && <CurveNumbers figures={figures} />}
          <CurveControls {...controls} place="wide" />
          {selection && <DayNotice />}
          <div id={shown.view === "none" ? undefined : "results"}>
            <CurveMarket shown={shown} narrowControls={<CurveControls {...controls} place="narrow" />} />
            {children}
          </div>
        </RateScreen>
      </DayState>
    </UrlState>
  );
}

type MissingSourceProps = {
  choices: CurveChoices;
  hasFailed: boolean;
  /** The published day whose data could not be read. With it the day and the view can still be changed. */
  selection?: DaySelection;
};

/** The page of a source that the release does not carry, or that could not be read, whole or on the days on screen. Its controls lead to what can still be read. */
function MissingSource({ choices, hasFailed, selection }: MissingSourceProps) {
  const { name } = SOURCE_TEXTS[choices.source];
  const closing = hasFailed ? `${name}: não foi possível ler as taxas agora.` : `${name}: sem dado nesta publicação.`;
  const retry = selection ? "Tente de novo em alguns minutos, ou escolha outro dia ou outra fonte." : "Tente de novo em alguns minutos ou escolha outra fonte.";
  const reading = hasFailed ? retry : "As taxas desta fonte não vieram nesta publicação. Escolha outra fonte.";
  return (
    <CurveFrame selection={selection ?? null} choices={choices} pinned={[]} chosenKey="" notice="" closing={closing} reading={reading} figures={null} shown={{ view: "none" }} />
  );
}

/** A day before the first one of the source: the controls stay, the numbers say so, and the results give place to the reason. */
function CurveBeforeFirstDay({ selection, choices, pinned }: { selection: DaySelection; choices: CurveChoices; pinned: string[] }) {
  const requested = dateLabel(selection.requested);
  const { name } = SOURCE_TEXTS[choices.source];
  const reason = <EmptyDay reason={`Sem dado de ${name} em ${requested}. Os dados desta fonte começam em ${dateLabel(selection.first)}.`} />;
  return (
    <CurveFrame
      selection={selection}
      choices={choices}
      pinned={pinned}
      chosenKey={choices.requestedKey}
      notice=""
      closing={`${name}: sem taxas publicadas em ${requested}.`}
      reading="Escolha um dia com taxas publicadas."
      figures={curveFigures({}, null)}
      shown={{ view: "none", reason }}
    />
  );
}

/** The table of slopes beside the history of the chosen one. */
function Slopes({ release, choices, day, dayBefore, decisions }: CurveResults & { decisions: CopomDecision[] }) {
  const history = slopeHistory(release.days, release.slopes[choices.slope], day.day);
  const columns = [
    { title: dateLabel(day.day), day },
    { title: "Há 1 dia", day: dayBefore(1) },
    { title: "Há 1 mês", day: dayBefore(30) },
    { title: "Há 1 ano", day: dayBefore(365) },
  ];
  return (
    <SlopeRow
      slopesCard={<SlopesCard chosen={choices.slope} day={day.day} columns={columns} firstDay={release.days[0]} />}
      summary={<HistorySummary items={curveSummary(history, "slope")} emptyText={NO_HISTORY} />}
      history={history}
      isLongHistory={choices.source === "tesouro"}
      decisions={decisionMarks(decisions, history.days[0], day.day)}
      decisionNote={decisionCoverageNote(decisions, history.days[0])}
      emptyReason={null}
    />
  );
}

/** The history of one bond beside the forward rates of the day. */
function Histories({ release, choices, day, dayBefore, points, chosen, quotes, missingRealReason, decisions }: CurveResults & { decisions: CopomDecision[] }) {
  const { source, curve, period } = choices;
  const history = maturityHistory(quotes, curve, release.days, day.day, period);
  const earlier = dayBefore(Number(choices.distances[0] ?? FALLBACK_DISTANCE));
  const selicTarget = decisions.findLast(({ effective_date }) => effective_date <= day.day)?.selic_target ?? null;
  const historyHeader = (
    <>
      <MaturityChoice curve={curve} points={points} chosen={chosen} period={period} periods={PERIODS_BY_SOURCE[source]} />
      <HistorySummary items={curveSummary(history, "rate")} emptyText={NO_HISTORY} />
    </>
  );
  return (
    <HistoriesRow
      historyHeader={historyHeader}
      history={{ ...history, name: chosen ? shortMonthLabel(chosen.maturity) : "", curve }}
      emptyReason={curve === "nominal" ? null : missingRealReason}
      forwardCaption={`O juro embutido de um vencimento ao seguinte, em % ao ano.${SOURCE_TEXTS[source].forwardNote}`}
      forwards={{ day: day.day, steps: forwardSteps(day), earlierDay: earlier?.day, earlierSteps: earlierForwardSteps(day, earlier), selicTarget }}
      selicNote={<RateText>{selicTargetSentence(decisions, day.day)}</RateText>}
    />
  );
}

/** The chosen curve on each of the days, for the bonds or contracts of the first one. */
function curveOnDays([day, ...earlier]: CurveDay[], curve: CurveName): DayPoints[] {
  return [day, ...earlier].map((other) => ({ day: other.day, points: curvePoints(day, other)[curve] }));
}

/** The days compared whose files came without the contracts of the real curve, which the other two curves need. */
function daysWithoutCurve(compared: CurveDay[], curve: CurveName): string[] {
  return curve === "nominal" ? [] : compared.filter(lacksRealContracts).map(({ day }) => day);
}

/** The three curves of the day, with the table of its fixed terms. */
function threeCurvesView({ choices, day, dayBefore, chosen, missingRealReason }: CurveResults): MarketView {
  const missingReason = missingRealReason ? `Sem dado: ${shortDateLabel(day.day)}. ${missingRealReason}` : SOURCE_TEXTS[choices.source].missingTerm;
  return {
    view: "three",
    curves: { day: day.day, points: curvePoints(day), chosen: { curve: choices.curve, key: chosen?.key ?? "" }, missingRealReason },
    table: <CurveTermsTable shown={day} dayBefore={dayBefore(1)} missingReason={missingReason} />,
  };
}

/** One curve on the days compared, with what is missing on them. */
function curveOnDaysView({ choices, release, day, chosen, missingRealReason }: CurveResults, compared: CurveDay[], pinned: string[]): MarketView {
  const { curve, distances, source } = choices;
  const lines = curveOnDays(compared, curve);
  const absentDays = daysWithoutCurve(compared, curve);
  const hasMissingQuotes = lines.some(({ points }) => points.length < lines[0].points.length);
  const missingQuoteNote = hasMissingQuotes ? SOURCE_TEXTS[source].missingQuote : "";
  return {
    view: "many",
    onDays: {
      curve,
      chosenKey: chosen?.key ?? "",
      lines,
      distances: COMPARISON_DISTANCES.map(([distance]) => ({ distance, day: publishedDayBefore(day.day, Number(distance), release.days), isOn: distances.includes(distance) })),
      pinned,
      missing: absentDays.length ? `${absentDays.map(dateLabel).join(", ")}: ${MISSING_REAL_REASON} As outras datas com dado continuam no gráfico.` : "",
      emptyReason: curve === "nominal" ? null : missingRealReason,
      tableNote: absentDays.length ? `Sem dado: ${absentDays.map(shortDateLabel).join(", ")}. ${MISSING_REAL_REASON}` : missingQuoteNote,
    },
  };
}

/** Read each day once, all of them at the same time. Null when one of them could not be read. */
async function readDays(releasePath: string, choices: CurveChoices, days: string[]): Promise<Map<string, CurveDay> | null> {
  const read = await Promise.all([...new Set(days)].map((day) => getCurveDayAt(releasePath, choices.source, day)));
  const readable = read.filter((day) => day !== null);
  return readable.length < read.length ? null : new Map(readable.map((day) => [day.day, day]));
}

type CurveDayPageProps = {
  releasePath: string;
  releases: Record<CurveSource, CurveSourceRelease>;
  choices: CurveChoices;
  pinned: string[];
  selection: DaySelection & { hasData: true };
};

/** The page of a published day. */
async function CurveDayPage({ releasePath, releases, choices, pinned, selection }: CurveDayPageProps) {
  const release = releases[choices.source];
  const publishedBefore = (calendarDays: number) => publishedDayBefore(selection.day, calendarDays, release.days);
  const firstDistance = choices.distances[0] ?? FALLBACK_DISTANCE;
  const comparedNames = choices.view === "many" ? comparedDays(selection.day, choices.distances.map(Number), pinned, release.days) : [selection.day];
  const earlierDays = [1, 30, 365, Number(firstDistance)].flatMap((distance) => publishedBefore(distance) ?? []);
  const [days, decisions] = await Promise.all([readDays(releasePath, choices, [...comparedNames, ...earlierDays]), getCopomDecisionsAt(releasePath)]);
  if (!days) return <MissingSource choices={choices} hasFailed selection={selection} />;
  const day = days.get(selection.day)!;
  const dayBefore = (calendarDays: number) => days.get(publishedBefore(calendarDays) ?? "");
  const compared = comparedNames.flatMap((name) => days.get(name) ?? []);
  // A bond or contract of any line can be chosen, even when the chosen day has no curve of its own.
  const points = pointsOfEveryDay(curveOnDays(compared, choices.curve).map((line) => line.points));
  const chosen = chosenPoint(points, choices.requestedKey);
  const quotes = chosen ? await getCurveHistoryAt(releasePath, choices.source, choices.curve, chosen.key) : [];
  if (!quotes) return <MissingSource choices={choices} hasFailed selection={selection} />;
  const missingRealReason = lacksRealContracts(day) ? MISSING_REAL_REASON : null;
  const results: CurveResults = { release, choices, day, dayBefore, points, chosen, quotes, missingRealReason };
  return (
    <CurveFrame
      selection={selection}
      choices={choices}
      pinned={pinned}
      chosenKey={chosen?.key ?? ""}
      notice={closedDayNotice(selection)}
      closing={SOURCE_TEXTS[choices.source].closing(day.day)}
      reading={curveOpeningSentence(day, dayBefore(Number(firstDistance)), firstDistance)}
      figures={curveFigures({ shown: day, dayBefore: dayBefore(1), monthBefore: dayBefore(30) }, missingRealReason)}
      shown={choices.view === "three" ? threeCurvesView(results) : curveOnDaysView(results, compared, pinned)}
    >
      <Slopes {...results} decisions={decisions} />
      <Histories {...results} decisions={decisions} />
      {choices.source === "di" && <FuturesContracts columns={contractColumns(day, dayBefore(1))} />}
      <CalculationNotes notes={calculationNotes(releases.di, releases.tesouro.days)} />
    </CurveFrame>
  );
}

/** The interest rate curves of one day. The server reads the days and the histories on screen, and sends only what the page shows. */
export async function CurvePage({ releasePath, query }: { releasePath: string; query: Query }) {
  const releases = await getCurveReleasesAt(releasePath);
  // B3's futures come first when the release carries them. Until then the page opens on the curves of the Tesouro.
  const choices = readCurveChoices(query, releases.di.days.length ? "di" : "tesouro");
  const release = releases[choices.source];
  const selection = selectDay(query, release.days);
  if (!selection) return <MissingSource choices={choices} hasFailed={release.hasFailed} />;
  const pinned = parsePinnedDays(query, release.days);
  if (!selection.hasData) return <CurveBeforeFirstDay selection={selection} choices={choices} pinned={pinned} />;
  return <CurveDayPage releasePath={releasePath} releases={releases} choices={choices} pinned={pinned} selection={selection} />;
}
