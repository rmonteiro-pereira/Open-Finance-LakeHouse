import { getCopomDecisionsAt } from "../../server/copom-decisions";
import { getCurveDayAt, getCurveHistoryAt, getCurveReleaseAt, type CurveRelease } from "../../server/rate-curve";
import { decisionCoverageNote, decisionMarks, selicTargetSentence, type CopomDecision } from "../domain/copom-decisions";
import { curveFigures } from "../domain/curve-figures";
import { curveSummary, maturityHistory, PERIODS_BY_SOURCE, slopeHistory } from "../domain/curve-history";
import { calculationNotes } from "../domain/curve-notes";
import { chosenPoint, curvePageQuery, readCurveChoices, type CurveChoices } from "../domain/curve-query";
import { curveOpeningSentence } from "../domain/curve-reading";
import { MISSING_REAL_REASON, SOURCE_TEXTS } from "../domain/curve-source-texts";
import { earlierForwardSteps, forwardSteps } from "../domain/forward-steps";
import { contractColumns } from "../domain/futures-contracts";
import { dateLabel, shortDateLabel, shortMonthLabel } from "../domain/numbers";
import type { Query } from "../domain/query";
import { curvePoints, lacksRealContracts, type CurveDay, type CurvePoint } from "../domain/rate-curve";
import { closedDayNotice, comparedDays, parsePinnedDays, publishedDayBefore, selectDay, type DaySelection } from "../domain/rate-page-query";
import { COMPARISON_DISTANCES, type ComparisonDistance } from "../domain/treasury-changes";
import { CalculationNotes } from "./calculation-notes";
import { CurveControls } from "./curve-controls";
import { CurveDays } from "./curve-days";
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
import { ThreeCurves } from "./three-curves";
import { UrlState } from "./url-controls";

/** The comparison that the opening sentence and the forward rates use when the reader turned every one off. */
const FALLBACK_DISTANCE: ComparisonDistance = "30";

const NO_HISTORY = "Sem dado neste intervalo.";

/** The chosen day with everything that its results are made of. */
type CurveResults = {
  releasePath: string;
  release: CurveRelease;
  choices: CurveChoices;
  day: CurveDay;
  /** The day a number of calendar days before the chosen one, or nothing before the first of the source. */
  dayBefore: (calendarDays: number) => CurveDay | undefined;
  chosen?: CurvePoint;
  /** Why the day has no real rate at all, when that is known. */
  missingRealReason: string | null;
};

/** The page of a release that carries no curve of the source. */
function NoCurve({ choices }: { choices: CurveChoices }) {
  return (
    <RateScreen current="curva" source={choices.source} closing={`${SOURCE_TEXTS[choices.source].name}: sem dado nesta publicação.`} reading="As taxas desta fonte não vieram nesta publicação.">
      {null}
    </RateScreen>
  );
}

/** A day before the first one of the source: the controls stay, the numbers say so, and the results give place to the reason. */
function CurveBeforeFirstDay({ selection, choices }: { selection: DaySelection; choices: CurveChoices }) {
  const requested = dateLabel(selection.requested);
  const { name } = SOURCE_TEXTS[choices.source];
  return (
    <RateScreen current="curva" source={choices.source} closing={`${name}: sem taxas publicadas em ${requested}.`} reading="Escolha um dia com taxas publicadas.">
      <CurveNumbers figures={curveFigures({}, null)} />
      <CurveControls source={choices.source} view={choices.view} place="both" />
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
async function Histories({ releasePath, release, choices, day, dayBefore, chosen, missingRealReason, decisions }: CurveResults & { decisions: CopomDecision[] }) {
  const { source, curve, period } = choices;
  const quotes = chosen ? await getCurveHistoryAt(releasePath, source, curve, chosen.key) : [];
  const history = maturityHistory(quotes, curve, release.days, day.day, period);
  const earlier = dayBefore(Number(choices.distances[0] ?? FALLBACK_DISTANCE));
  const selicTarget = decisions.findLast(({ effective_date }) => effective_date <= day.day)?.selic_target ?? null;
  const historyHeader = (
    <>
      <MaturityChoice curve={curve} points={curvePoints(day)[curve]} chosen={chosen} period={period} periods={PERIODS_BY_SOURCE[source]} />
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

type MarketProps = CurveResults & { pinned: string[]; compared: CurveDay[] };

/** The days compared whose files came without the contracts of the real curve, which the other two curves need. */
function daysWithoutCurve(compared: CurveDay[], { curve }: CurveChoices): string[] {
  return curve === "nominal" ? [] : compared.filter(lacksRealContracts).map(({ day }) => day);
}

/** The main chart with its table, for one day or for several. */
function CurveMarket({ choices, release, day, dayBefore, chosen, missingRealReason, pinned, compared }: MarketProps) {
  const { curve, view, distances } = choices;
  const texts = SOURCE_TEXTS[choices.source];
  const chosenKey = chosen?.key ?? "";
  const narrowControls = <CurveControls source={choices.source} view={view} place="narrow" />;
  if (view === "three") {
    return (
      <div className="curve-main">
        <ThreeCurves day={day.day} points={curvePoints(day)} chosen={{ curve, key: chosenKey }} missingRealReason={missingRealReason} narrowControls={narrowControls} />
        <CurveTermsTable shown={day} dayBefore={dayBefore(1)} missingReason={missingRealReason ? `Sem dado: ${shortDateLabel(day.day)}. ${missingRealReason}` : texts.missingTerm} />
      </div>
    );
  }
  const lines = compared.map((other) => ({ day: other.day, points: curvePoints(day, other)[curve] }));
  const absentDays = daysWithoutCurve(compared, choices);
  const hasMissingQuotes = lines.some(({ points }) => points.length < lines[0].points.length);
  const missingQuoteNote = hasMissingQuotes ? texts.missingQuote : "";
  return (
    <CurveDays
      curve={curve}
      chosenKey={chosenKey}
      lines={lines}
      distances={COMPARISON_DISTANCES.map(([distance]) => ({ distance, day: publishedDayBefore(day.day, Number(distance), release.days), isOn: distances.includes(distance) }))}
      pinned={pinned}
      missing={absentDays.length ? `${absentDays.map(dateLabel).join(", ")}: ${MISSING_REAL_REASON} As outras datas com dado continuam no gráfico.` : ""}
      emptyReason={curve === "nominal" ? null : missingRealReason}
      tableNote={absentDays.length ? `Sem dado: ${absentDays.map(shortDateLabel).join(", ")}. ${MISSING_REAL_REASON}` : missingQuoteNote}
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
  const [futures, treasury] = await Promise.all([getCurveReleaseAt(releasePath, "di"), getCurveReleaseAt(releasePath, "tesouro")]);
  // A release from before the slices of B3 still opens, on the curves of the Tesouro.
  const choices = readCurveChoices(query, futures.days.length ? "di" : "tesouro");
  const release = choices.source === "di" ? futures : treasury;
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
  const reading = curveOpeningSentence(day, dayBefore(Number(firstDistance)), firstDistance);
  const missingRealReason = lacksRealContracts(day) ? MISSING_REAL_REASON : null;
  const results: CurveResults = { releasePath, release, choices, day, dayBefore, chosen, missingRealReason };
  return (
    <UrlState query={curvePageQuery(selection, pinned, choices, chosen?.key ?? "")}>
      <DayState selection={selection} notice={closedDayNotice(selection)}>
        <RateScreen current="curva" source={choices.source} closing={SOURCE_TEXTS[choices.source].closing(day.day)} reading={reading}>
          <CurveNumbers figures={curveFigures({ shown: day, dayBefore: dayBefore(1), monthBefore: dayBefore(30) }, missingRealReason)} />
          <CurveControls source={choices.source} view={choices.view} place="wide" />
          <DayNotice />
          <div id="results">
            <CurveMarket {...results} pinned={pinned} compared={compared.flatMap((other) => days.get(other) ?? [])} />
            <Slopes {...results} decisions={decisions} />
            <Histories {...results} decisions={decisions} />
            {choices.source === "di" && <FuturesContracts columns={contractColumns(day, dayBefore(1))} />}
            <CalculationNotes notes={calculationNotes(futures, treasury.days)} />
          </div>
        </RateScreen>
      </DayState>
    </UrlState>
  );
}
