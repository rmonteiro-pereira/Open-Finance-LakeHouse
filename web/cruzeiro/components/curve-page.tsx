import { getCopomDecisionsAt } from "../../server/copom-decisions";
import { getCurveDayAt, getCurveHistoryAt, getCurveReleaseAt, type CurveRelease } from "../../server/rate-curve";
import { decisionCoverageNote, decisionMarks, selicTargetSentence, type CopomDecision } from "../domain/copom-decisions";
import { curveFigures } from "../domain/curve-figures";
import { curveSummary, CURVE_PERIODS, maturityHistory, slopeHistory, type CurvePeriod } from "../domain/curve-history";
import { calculationNotes } from "../domain/curve-notes";
import { chosenPoint, curvePageQuery, readCurveChoices, type CurveChoices } from "../domain/curve-query";
import { curveOpeningSentence } from "../domain/curve-reading";
import { SOURCE_TEXTS } from "../domain/curve-source-texts";
import { earlierForwardSteps, forwardSteps } from "../domain/forward-steps";
import { dateLabel, shortMonthLabel } from "../domain/numbers";
import type { Query } from "../domain/query";
import { curvePoints, type CurveDay, type CurvePoint } from "../domain/rate-curve";
import { closedDayNotice, comparedDays, parsePinnedDays, publishedDayBefore, selectDay, type DaySelection } from "../domain/rate-page-query";
import { COMPARISON_DISTANCES, type ComparisonDistance } from "../domain/treasury-changes";
import { CalculationNotes } from "./calculation-notes";
import { CurveControls } from "./curve-controls";
import { CurveDays } from "./curve-days";
import { CurveNumbers } from "./curve-numbers";
import { CurveSummary } from "./curve-summary";
import { CurveTermsTable } from "./curve-terms-table";
import { DayNotice, DayState, EmptyDay } from "./day-control";
import { HistoriesRow } from "./histories-row";
import { MaturityChoice } from "./maturity-choice";
import { RateScreen } from "./rate-screen";
import { RateText } from "./rate-text";
import { SlopeRow } from "./slope-row";
import { SlopesCard } from "./slopes-card";
import { ThreeCurves } from "./three-curves";
import { UrlState } from "./url-controls";

const PERIODS = Object.keys(CURVE_PERIODS) as CurvePeriod[];
/** The comparison that the opening sentence and the forward rates use when the reader turned every one off. */
const FALLBACK_DISTANCE: ComparisonDistance = "30";

/** The chosen day with everything that its results are made of. */
type CurveResults = {
  releasePath: string;
  release: CurveRelease;
  choices: CurveChoices;
  day: CurveDay;
  /** The day a number of calendar days before the chosen one, or nothing before the first of the source. */
  dayBefore: (calendarDays: number) => CurveDay | undefined;
  chosen?: CurvePoint;
};

/** The page of a release that carries no curve of the source. */
function NoCurve({ choices }: { choices: CurveChoices }) {
  return (
    <RateScreen current="curva" closing={`${SOURCE_TEXTS[choices.source].name}: sem dado nesta publicação.`} reading="As taxas desta fonte não vieram nesta publicação.">
      {null}
    </RateScreen>
  );
}

/** A day before the first one of the source: the controls stay, the numbers say so, and the results give place to the reason. */
function CurveBeforeFirstDay({ selection, choices }: { selection: DaySelection; choices: CurveChoices }) {
  const requested = dateLabel(selection.requested);
  const { name } = SOURCE_TEXTS[choices.source];
  return (
    <RateScreen current="curva" closing={`${name}: sem taxas publicadas em ${requested}.`} reading="Escolha um dia com taxas publicadas.">
      <CurveNumbers figures={curveFigures({}, null)} />
      <CurveControls view={choices.view} place="both" />
      <DayNotice />
      <EmptyDay reason={`Sem dado de ${name} em ${requested}. Os dados desta fonte começam em ${dateLabel(selection.first)}.`} />
    </RateScreen>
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
      summary={<CurveSummary items={curveSummary(history, "slope")} />}
      history={history}
      isLongHistory
      decisions={decisionMarks(decisions, history.days[0], day.day)}
      decisionNote={decisionCoverageNote(decisions, history.days[0])}
      emptyReason={null}
    />
  );
}

/** The history of one bond beside the forward rates of the day. */
async function Histories({ releasePath, release, choices, day, dayBefore, chosen, decisions }: CurveResults & { decisions: CopomDecision[] }) {
  const { source, curve, period } = choices;
  const quotes = chosen ? await getCurveHistoryAt(releasePath, source, curve, chosen.key) : [];
  const history = maturityHistory(quotes, curve, release.days, day.day, period);
  const earlier = dayBefore(Number(choices.distances[0] ?? FALLBACK_DISTANCE));
  const selicTarget = decisions.findLast(({ effective_date }) => effective_date <= day.day)?.selic_target ?? null;
  const historyHeader = (
    <>
      <MaturityChoice curve={curve} points={curvePoints(day)[curve]} chosen={chosen} period={period} periods={PERIODS} />
      <CurveSummary items={curveSummary(history, "rate")} />
    </>
  );
  return (
    <HistoriesRow
      historyHeader={historyHeader}
      history={{ ...history, name: chosen ? shortMonthLabel(chosen.maturity) : "", curve }}
      emptyReason={null}
      forwardCaption={`O juro embutido de um vencimento ao seguinte, em % ao ano.${SOURCE_TEXTS[source].forwardNote}`}
      forwards={{ day: day.day, steps: forwardSteps(day), earlierDay: earlier?.day, earlierSteps: earlierForwardSteps(day, earlier), selicTarget }}
      selicNote={<RateText>{selicTargetSentence(decisions, day.day)}</RateText>}
    />
  );
}

type MarketProps = CurveResults & { pinned: string[]; compared: CurveDay[] };

/** The main chart with its table, for one day or for several. */
function CurveMarket({ choices, release, day, dayBefore, chosen, pinned, compared }: MarketProps) {
  const { curve, view, distances } = choices;
  const texts = SOURCE_TEXTS[choices.source];
  const chosenKey = chosen?.key ?? "";
  const narrowControls = <CurveControls view={view} place="narrow" />;
  if (view === "three") {
    return (
      <div className="curve-main">
        <ThreeCurves day={day.day} points={curvePoints(day)} chosen={{ curve, key: chosenKey }} missingRealReason={null} narrowControls={narrowControls} />
        <CurveTermsTable shown={day} dayBefore={dayBefore(1)} missingReason={texts.missingTerm} />
      </div>
    );
  }
  const lines = compared.map((other) => ({ day: other.day, points: curvePoints(day, other)[curve] }));
  const hasMissingQuotes = lines.some(({ points }) => points.length < lines[0].points.length);
  return (
    <CurveDays
      curve={curve}
      chosenKey={chosenKey}
      lines={lines}
      distances={COMPARISON_DISTANCES.map(([distance]) => ({ distance, day: publishedDayBefore(day.day, Number(distance), release.days), isOn: distances.includes(distance) }))}
      pinned={pinned}
      missing=""
      emptyReason={null}
      tableNote={hasMissingQuotes ? texts.missingQuote : ""}
      narrowControls={narrowControls}
    />
  );
}

/** Read each day once, all of them at the same time. */
async function readDays(releasePath: string, choices: CurveChoices, days: string[]): Promise<Map<string, CurveDay>> {
  const read = await Promise.all([...new Set(days)].map((day) => getCurveDayAt(releasePath, choices.source, day)));
  return new Map(read.map((day) => [day.day, day]));
}

/** The interest rate curves of one day. The server reads the days and the histories on screen, and sends only what the page shows. */
export async function CurvePage({ releasePath, query }: { releasePath: string; query: Query }) {
  const choices = readCurveChoices(query);
  const release = await getCurveReleaseAt(releasePath, choices.source);
  const selection = selectDay(query, release.days);
  if (!selection) return <NoCurve choices={choices} />;
  const pinned = parsePinnedDays(query, release.days);
  if (!selection.hasData) {
    return (
      <UrlState query={curvePageQuery(selection, pinned, choices, choices.requestedKey)}>
        <DayState selection={selection} notice="">
          <CurveBeforeFirstDay selection={selection} choices={choices} />
        </DayState>
      </UrlState>
    );
  }

  const publishedBefore = (calendarDays: number) => publishedDayBefore(selection.day, calendarDays, release.days);
  const firstDistance = choices.distances[0] ?? FALLBACK_DISTANCE;
  const compared = comparedDays(selection.day, choices.distances.map(Number), pinned, release.days);
  const earlierDays = [1, 30, 365, Number(firstDistance)].flatMap((distance) => publishedBefore(distance) ?? []);
  const [days, decisions] = await Promise.all([
    readDays(releasePath, choices, [selection.day, ...earlierDays, ...(choices.view === "many" ? compared : [])]),
    getCopomDecisionsAt(releasePath),
  ]);
  const day = days.get(selection.day)!;
  const dayBefore = (calendarDays: number) => days.get(publishedBefore(calendarDays) ?? "");
  const chosen = chosenPoint(curvePoints(day)[choices.curve], choices.requestedKey);
  const results: CurveResults = { releasePath, release, choices, day, dayBefore, chosen };
  return (
    <UrlState query={curvePageQuery(selection, pinned, choices, chosen?.key ?? "")}>
      <DayState selection={selection} notice={closedDayNotice(selection)}>
        <RateScreen current="curva" closing={SOURCE_TEXTS[choices.source].closing(day.day)} reading={curveOpeningSentence(day, dayBefore(Number(firstDistance)), firstDistance)}>
          <CurveNumbers figures={curveFigures({ shown: day, dayBefore: dayBefore(1), monthBefore: dayBefore(30) }, null)} />
          <CurveControls view={choices.view} place="wide" />
          <DayNotice />
          <div id="results">
            <CurveMarket {...results} pinned={pinned} compared={compared.flatMap((other) => days.get(other) ?? [])} />
            <Slopes {...results} decisions={decisions} />
            <Histories {...results} decisions={decisions} />
            <CalculationNotes notes={calculationNotes(release.days)} />
          </div>
        </RateScreen>
      </DayState>
    </UrlState>
  );
}
