import { getTreasuryHistoryAt, treasuryHistory } from "../../server/treasury-prices";
import { decisionCoverageNote, decisionMarks, type CopomDecision } from "../domain/copom-decisions";
import { bondDisplayName, type TreasuryBond } from "../domain/treasury-bonds";
import {
  BOND_PERIODS,
  comparedBondSummary,
  historyStartNote,
  historySummary,
  historyWindow,
  periodFirstDay,
  priceNote,
  quotesBetween,
  type BondPeriod,
  type SummaryItem,
} from "../domain/treasury-bond-history";
import type { DayBond } from "../domain/treasury-day";
import { ComparedBonds, type ComparedBond } from "./bond-comparison";
import { BondHistoryCharts } from "./bond-history-charts";
import { BondPicker } from "./bond-picker";
import { RateOptions } from "./rate-options";
import { RateText } from "./rate-text";

const PERIOD_NAMES: Record<BondPeriod, string> = { "1M": "1 mês", "3M": "3 meses", "6M": "6 meses", "1A": "1 ano", "2A": "2 anos", "5A": "5 anos" };
const PERIOD_OPTIONS = (Object.keys(BOND_PERIODS) as BondPeriod[]).map((period) => [period, period, PERIOD_NAMES[period]] as const);

type BondHistoryProps = {
  releasePath: string;
  day: string;
  quoteDays: string[];
  period: BondPeriod;
  chosen: DayBond;
  others: TreasuryBond[];
  sameTypeBonds: DayBond[];
  decisions: CopomDecision[];
};

/** The numbers above a chart, or why there are none. */
function HistorySummary({ id, items }: { id: string; items: SummaryItem[] }) {
  return (
    <div id={id} className="history-now">
      {items.length
        ? items.map(({ label, value }) => (
            <span key={label}>
              <RateText>{label}</RateText>{" "}
              <b>
                <RateText>{value}</RateText>
              </b>
            </span>
          ))
        : "sem dado: título sem cotação no período."}
    </div>
  );
}

async function readQuotes(releasePath: string, key: string) {
  return treasuryHistory(await getTreasuryHistoryAt(releasePath, key), key).quotes;
}

/** How the rate and the price of the chosen bond moved, alone or beside up to three others of its type. */
export async function BondHistory({ releasePath, day, quoteDays, period, chosen, others, sameTypeBonds, decisions }: BondHistoryProps) {
  const firstDay = periodFirstDay(day, period);
  const names = [chosen.name, ...others.map((bond) => bondDisplayName(bond.name, bond.maturity))];
  const keys = [chosen.key, ...others.map((bond) => bond.key)];
  const everyQuote = await Promise.all(keys.map((key) => readQuotes(releasePath, key)));
  const history = historyWindow(everyQuote, quoteDays, firstDay, day);
  // The source is older than the page. The numbers count only the quotes that the charts draw.
  const firstDrawnDay = history.days[0];
  const histories = everyQuote.map((quotes) => quotesBetween(quotes, firstDrawnDay, day));
  const compared: ComparedBond[] = keys.map((key, index) => ({ key, name: names[index], ...comparedBondSummary(histories[index]) }));
  const choices = sameTypeBonds.filter((bond) => bond.isQuoted && !keys.includes(bond.key)).map(({ key, name }): [string, string] => [key, name]);
  const rateHeader = (
    <>
      <h2>História da taxa</h2>
      <ComparedBonds bonds={compared} />
      <HistorySummary id="rate-summary" items={historySummary(histories[0], "rate", firstDay)} />
      <p id="history-reason" className="meta">
        <RateText>{historyStartNote(chosen, firstDay, quoteDays[0])}</RateText>
      </p>
    </>
  );
  const priceHeader = (
    <>
      <h2>História do preço</h2>
      <HistorySummary id="price-summary" items={historySummary(histories[0], "price", firstDay)} />
      <p className="meta" id="price-reason">
        Preço de venda de uma unidade do título principal, em reais.
      </p>
    </>
  );
  return (
    <>
      <div className="controls" id="history-controls">
        <div className="control">
          <span>Período</span>
          <RateOptions id="periods" field="period" label="Período" value={period} options={PERIOD_OPTIONS} />
        </div>
        {sameTypeBonds.length > 1 && <BondPicker choices={choices} comparedCount={keys.length} />}
      </div>
      <BondHistoryCharts
        names={names}
        history={history}
        decisions={decisionMarks(decisions, firstDrawnDay, day)}
        decisionNote={decisionCoverageNote(decisions, firstDrawnDay)}
        rateHeader={rateHeader}
        priceHeader={priceHeader}
        priceNote={priceNote(chosen)}
      />
    </>
  );
}
