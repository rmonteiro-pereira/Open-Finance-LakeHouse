import type { RefObject } from "react";
import { dateLabel, number } from "../domain/numbers";
import { dayChange, formatFinancialVolume } from "../domain/stock-figures";
import type { Candle } from "../domain/stock-types";

export const TABLE_PAGE_SIZE = 12;
const HEADINGS = ["Período", "Abertura", "Máxima", "Mínima", "Fechamento", "Variação no período", "Volume financeiro"];

function cells(candle: Candle): string[] {
  const change = dayChange(candle);
  return [
    candle.start === candle.date ? dateLabel(candle.date) : `${dateLabel(candle.start)} a ${dateLabel(candle.date)}`,
    `R$ ${number(candle.open)}`,
    `R$ ${number(candle.high)}`,
    `R$ ${number(candle.low)}`,
    `R$ ${number(candle.close)}`,
    `${change >= 0 ? "+" : ""}${number(change)}%`,
    formatFinancialVolume(candle.volume),
  ];
}

/** The same candles as the chart, as a table with paging. This is the accessible alternative to the drawing. */
export function StockTable({ candles, page, onPage, captionRef }: { candles: Candle[]; page: number; onPage: (page: number) => void; captionRef: RefObject<HTMLTableCaptionElement | null> }) {
  const pageCount = Math.ceil(candles.length / TABLE_PAGE_SIZE);
  const current = Math.min(page, pageCount - 1);
  const rows = candles.slice(current * TABLE_PAGE_SIZE, (current + 1) * TABLE_PAGE_SIZE);
  return (
    <>
      <table className="stock-table">
        <caption ref={captionRef} tabIndex={-1}>
          Preços e volume do mesmo agrupamento do gráfico
        </caption>
        <thead>
          <tr>
            {HEADINGS.map((heading) => (
              <th scope="col" key={heading}>
                {heading}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((candle) => (
            <tr key={candle.start}>
              {cells(candle).map((value, index) => (
                <td data-label={HEADINGS[index]} key={HEADINGS[index]}>
                  {value}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
      <div className="acts">
        <button type="button" className="btn" disabled={current === 0} onClick={() => onPage(current - 1)}>
          Anterior
        </button>
        <span>
          Página {current + 1} de {pageCount}
        </span>
        <button type="button" className="btn" disabled={current === pageCount - 1} onClick={() => onPage(current + 1)}>
          Próxima
        </button>
      </div>
    </>
  );
}
