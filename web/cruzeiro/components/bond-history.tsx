import { encodeBondHistory } from "../domain/treasury-bond-history";
import { getBondHistoryOrNull } from "../../server/treasury-prices";
import { encodeDecisionMarks, decisionCoverageNote, type CopomDecision } from "../domain/copom-decisions";
import { bondDisplayName, type TreasuryBond } from "../domain/treasury-bonds";
import { BOND_PERIODS, comparedBondSummary, historyStartNote, historySummary, historyWindow, periodFirstDay, priceNote, quotesBetween } from "../domain/treasury-bond-history";
import type { DayBond } from "../domain/treasury-day";
import { PERIOD_NAMES, type HistoryPeriod } from "../domain/rate-history";
import type { ComparedBond } from "./bond-comparison";
import { BondHistoryCharts, ComparedBonds, HistorySummary } from "./bond-history-charts";
import { BondPicker } from "./bond-picker";
import { RateOptions } from "./rate-options";
import { RateText } from "./rate-text";

const PERIOD_OPTIONS = (Object.keys(BOND_PERIODS) as HistoryPeriod[]).map((period) => [period, period, PERIOD_NAMES[period]] as const);

const NO_QUOTES = "sem dado: título sem cotação no período.";
/** One for each chart, because either card can be read alone. */
const UNREADABLE_RATE = "Não foi possível ler agora a história da taxa deste título. Tente de novo em alguns minutos.";
const UNREADABLE_PRICE = "Não foi possível ler agora a história do preço deste título. Tente de novo em alguns minutos.";

type BondHistoryProps = {
  releasePath: string;
  day: string;
  quoteDays: string[];
  period: HistoryPeriod;
  chosen: DayBond;
  others: TreasuryBond[];
  sameTypeBonds: DayBond[];
  /** Null when they could not be read. */
  decisions: CopomDecision[] | null;
};

/** The two cards when the history of the chosen bond could not be read. The bonds compared with it can still be taken out. */
function UnreadableCharts({ compared }: { compared: ComparedBond[] }) {
  return (
    <div className="title-histories">
      <section className="card">
        <h2>História da taxa</h2>
        <ComparedBonds bonds={compared} />
        <div className="plot">{UNREADABLE_RATE}</div>
      </section>
      <section className="card">
        <h2>História do preço</h2>
        <div className="plot">{UNREADABLE_PRICE}</div>
      </section>
    </div>
  );
}

/** The period and the other bonds. They stand before the charts in every state, so that the one in use keeps the keyboard focus. */
function HistoryControls({ period, sameTypeBonds, comparedKeys }: { period: HistoryPeriod; sameTypeBonds: DayBond[]; comparedKeys: string[] }) {
  const choices = sameTypeBonds.filter((bond) => bond.isQuoted && !comparedKeys.includes(bond.key)).map(({ key, name }): [string, string] => [key, name]);
  return (
    <div className="controls" id="history-controls">
      <div className="control">
        <span>Período</span>
        <RateOptions id="periods" field="period" label="Período" value={period} options={PERIOD_OPTIONS} />
      </div>
      {sameTypeBonds.length > 1 && <BondPicker choices={choices} comparedCount={comparedKeys.length} />}
    </div>
  );
}

/** How the rate and the price of the chosen bond moved, alone or beside up to three others of its type. */
export async function BondHistory({ releasePath, day, quoteDays, period, chosen, others, sameTypeBonds, decisions }: BondHistoryProps) {
  const firstDay = periodFirstDay(day, period);
  const names = [chosen.name, ...others.map((bond) => bondDisplayName(bond.name, bond.maturity))];
  const keys = [chosen.key, ...others.map((bond) => bond.key)];
  const read = await Promise.all(keys.map((key) => getBondHistoryOrNull(releasePath, key)));
  const everyQuote = read.map((rows) => rows && rows.quotes);
  const history = historyWindow(everyQuote, quoteDays, firstDay, day);
  // The source is older than the page. The numbers count only the quotes that the charts draw.
  const firstDrawnDay = history.days[0];
  const histories = everyQuote.map((quotes) => quotes && quotesBetween(quotes, firstDrawnDay, day));
  const compared: ComparedBond[] = keys.map((key, index) => ({ key, name: names[index], ...comparedBondSummary(histories[index]) }));
  const controls = <HistoryControls period={period} sameTypeBonds={sameTypeBonds} comparedKeys={keys} />;
  const [chosenQuotes] = histories;
  if (!chosenQuotes) {
    return (
      <>
        {controls}
        <UnreadableCharts compared={compared} />
      </>
    );
  }
  const rateHeader = (
    <>
      <h2>História da taxa</h2>
      <ComparedBonds bonds={compared} />
      <HistorySummary id="rate-summary" items={historySummary(chosenQuotes, "rate", firstDay)} emptyText={NO_QUOTES} />
      <p id="history-reason" className="meta">
        <RateText>{historyStartNote(chosen, firstDay, quoteDays[0])}</RateText>
      </p>
    </>
  );
  const priceHeader = (
    <>
      <h2>História do preço</h2>
      <HistorySummary id="price-summary" items={historySummary(chosenQuotes, "price", firstDay)} emptyText={NO_QUOTES} />
      <p className="meta" id="price-reason">
        Preço de venda de uma unidade do título principal, em reais.
      </p>
    </>
  );
  return (
    <>
      {controls}
      <BondHistoryCharts
        names={names}
        history={encodeBondHistory(history)}
        decisions={encodeDecisionMarks(decisions, firstDrawnDay, day)}
        decisionNote={decisionCoverageNote(decisions, firstDrawnDay)}
        rateHeader={rateHeader}
        priceHeader={priceHeader}
        priceNote={priceNote(chosen)}
      />
    </>
  );
}
