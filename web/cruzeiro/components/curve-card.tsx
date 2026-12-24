import type { ReactNode } from "react";
import { CurveText } from "./rate-text";

type CurveCardProps = {
  /** The title, the chart and what turns its lines on and off. Without it there is no card, only the controls and what is under them. */
  chart?: ReactNode;
  /** The controls of the page, which stand under the chart on a narrow screen. */
  narrowControls: ReactNode;
  /** What stands under the controls. */
  children?: ReactNode;
};

/**
 * The card of the main chart. It is the same element for one day, for several and for a day without data, and its three parts keep their order.
 * That way the controls inside it are never made again, and the button that was just pressed keeps the keyboard focus.
 */
export function CurveCard({ chart, narrowControls, children }: CurveCardProps) {
  return (
    <section className={chart ? "card" : "curve-without-chart"} id={chart ? "curve-card" : undefined}>
      {chart}
      {narrowControls}
      {children}
    </section>
  );
}

type CurveCardChartProps = {
  title: string;
  /** What turns the lines on and off. */
  toolbar: ReactNode;
  /** The days compared, above the chart on a wide screen. */
  dateControls?: ReactNode;
  /** Why some rates are missing on the chart, or an empty text. */
  missing: string;
  children: ReactNode;
};

/** The upper part of the card: the title, the controls of the lines and the chart. */
export function CurveCardChart({ title, toolbar, dateControls, missing, children }: CurveCardChartProps) {
  return (
    <>
      <h2>
        <CurveText>{title}</CurveText>
      </h2>
      <div id="curve-toolbar">{toolbar}</div>
      {dateControls && (
        <div id="date-tags" className="curve-tags wide-controls">
          {dateControls}
        </div>
      )}
      {missing && (
        <p className="meta" role="status">
          <CurveText>{missing}</CurveText>
        </p>
      )}
      {children}
    </>
  );
}

/** The last lines of the card: what the chart shows and how to use it. */
export function CurveCardExplanation({ children }: { children: string }) {
  return (
    <>
      <p className="meta">{children}</p>
      <p className="meta">Clique em um ponto para ver a história do vencimento. No teclado, use as setas e Enter.</p>
    </>
  );
}
