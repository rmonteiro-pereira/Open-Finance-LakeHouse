import { dateLabel, number } from "../domain/numbers";
import { dayChange, formatFinancialVolume } from "../domain/stock-figures";
import type { Candle } from "../domain/stock-types";
import { StockChange } from "./stock-change";

/** Open, high, low, close, change and volume of one candle. Follows the crosshair and shows the last candle at rest. */
export function StockLegend({ candle }: { candle: Candle }) {
  const period = candle.start === candle.date ? dateLabel(candle.date) : `${dateLabel(candle.start)} a ${dateLabel(candle.date)}`;
  const figures: [string, string][] = [
    ["Abertura", number(candle.open)],
    ["Máxima", number(candle.high)],
    ["Mínima", number(candle.low)],
    ["Fechamento", number(candle.close)],
  ];
  return (
    <div className="stock-legend">
      <span>{period}</span>
      {figures.map(([label, value]) => (
        <span key={label}>
          <small>{label}</small> {value}
        </span>
      ))}
      <StockChange change={dayChange(candle)} />
      <span>
        <small>Volume financeiro</small> {formatFinancialVolume(candle.volume)}
      </span>
    </div>
  );
}
