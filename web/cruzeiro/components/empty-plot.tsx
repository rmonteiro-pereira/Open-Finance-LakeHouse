import type { ReactNode } from "react";

/** Takes the place of a chart of the curve page that has nothing to draw. */
export function EmptyPlot({ reason, children }: { reason?: string | null; children?: ReactNode }) {
  return (
    <div className="plot plot-empty">
      <p>{reason ?? "Sem dado: faltam cotações que atendam aos critérios desta curva neste intervalo."}</p>
      {children}
    </div>
  );
}
