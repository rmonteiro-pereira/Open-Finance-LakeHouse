import type { ReactNode } from "react";
import { RateText } from "./rate-text";

type CurveCardProps = {
  title: string;
  /** What turns the lines on and off. */
  toolbar: ReactNode;
  /** The days compared, above the chart on a wide screen. */
  dateControls?: ReactNode;
  /** Why some rates are missing on the chart, or an empty text. */
  missing: string;
  chart: ReactNode;
  /** The controls of the page and of the days, which stand under the chart on a narrow screen. */
  narrowControls: ReactNode;
  /** What stands under the chart. */
  children?: ReactNode;
  explanation: string;
};

/** The card of the main chart, the same for one day and for several. */
export function CurveCard({ title, toolbar, dateControls, missing, chart, narrowControls, children, explanation }: CurveCardProps) {
  return (
    <section className="card" id="curve-card">
      <h2>
        <RateText>{title}</RateText>
      </h2>
      <div id="curve-toolbar">{toolbar}</div>
      {dateControls && (
        <div id="date-tags" className="curve-tags wide-controls">
          {dateControls}
        </div>
      )}
      {missing && (
        <p className="meta" role="status">
          <RateText>{missing}</RateText>
        </p>
      )}
      {chart}
      {narrowControls}
      {children}
      <p className="meta">{explanation}</p>
      <p className="meta">Clique em um ponto para ver a história do vencimento. No teclado, use as setas e Enter.</p>
    </section>
  );
}
