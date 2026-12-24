import type { SummaryItem } from "../domain/rate-history";
import { RateText, type TextWriter } from "./rate-text";

type HistorySummaryProps = {
  id?: string;
  items: SummaryItem[];
  /** What stands in place of the numbers when the period has none. */
  emptyText: string;
  Text?: TextWriter;
};

/** The numbers above a history chart, or why there are none. */
export function HistorySummary({ id, items, emptyText, Text = RateText }: HistorySummaryProps) {
  return (
    <div id={id} className="history-now">
      {items.length
        ? items.map(({ label, value, unit, date }) => (
            <span key={label}>
              <Text>{`${label} `}</Text>
              <b>
                <Text>{value}</Text>
              </b>
              {unit && <Text>{` ${unit}`}</Text>}
              {date && <Text>{` · ${date}`}</Text>}
            </span>
          ))
        : emptyText}
    </div>
  );
}
