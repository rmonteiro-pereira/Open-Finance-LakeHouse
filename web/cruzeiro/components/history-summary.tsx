import type { SummaryItem } from "../domain/rate-history";
import { RateText } from "./rate-text";

type HistorySummaryProps = {
  id?: string;
  items: SummaryItem[];
  /** What stands in place of the numbers when the period has none. */
  emptyText: string;
};

/** The numbers above a history chart, or why there are none. */
export function HistorySummary({ id, items, emptyText }: HistorySummaryProps) {
  return (
    <div id={id} className="history-now">
      {items.length
        ? items.map(({ label, value, unit, date }) => (
            <span key={label}>
              <RateText>{`${label} `}</RateText>
              <b>
                <RateText>{value}</RateText>
              </b>
              {unit && <RateText>{` ${unit}`}</RateText>}
              {date && <RateText>{` · ${date}`}</RateText>}
            </span>
          ))
        : emptyText}
    </div>
  );
}
