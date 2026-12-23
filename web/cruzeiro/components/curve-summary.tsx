import type { CurveSummaryItem } from "../domain/curve-history";
import { RateText } from "./rate-text";

/** The numbers above a history chart, or that there are none. */
export function CurveSummary({ items }: { items: CurveSummaryItem[] }) {
  return (
    <div className="history-now">
      {items.length
        ? items.map(({ label, value, date }) => (
            <span key={label}>
              {label}{" "}
              <b>
                <RateText>{value}</RateText>
              </b>
              {date && <RateText>{` · ${date}`}</RateText>}
            </span>
          ))
        : "Sem dado neste intervalo."}
    </div>
  );
}
