"use client";

import { Choice } from "./primitives";
import { stockPeriods, type Grouping, type StockPeriod } from "../domain/stock-types";
import type { PriceStyle } from "./stock-chart";

const GROUPING_NAMES: Record<Grouping, string> = { day: "Dia", week: "Semana", month: "Mês" };
const GROUPING_OPTIONS = Object.entries(GROUPING_NAMES) as [Grouping, string][];
const STYLES: PriceStyle[] = ["Velas", "Linha"];

export type ChartSettings = { period: StockPeriod; style: PriceStyle; grouping: Grouping; showAverage: boolean };

/** One choice button. The inner span carries the selected mark, as the other period controls do. */
function ChoiceButton({ label, selected, onPick }: { label: string; selected: boolean; onPick: () => void }) {
  return (
    <button type="button" className="stock-choice" aria-pressed={selected} onClick={onPick}>
      <span data-on={selected ? "" : undefined}>{label}</span>
    </button>
  );
}

/** Period, chart type, grouping and the 20-day average. */
export function StockToolbar({ settings, onChange }: { settings: ChartSettings; onChange: (changes: Partial<ChartSettings>) => void }) {
  return (
    <div className="stock-toolbar">
      <div className="periods" role="group" aria-label="Período">
        {stockPeriods.map((period) => (
          <ChoiceButton key={period} label={period} selected={period === settings.period} onPick={() => onChange({ period: period })} />
        ))}
      </div>
      <div className="stock-options">
        <div className="seg" role="group" aria-label="Tipo de gráfico">
          {STYLES.map((style) => (
            <ChoiceButton key={style} label={style} selected={style === settings.style} onPick={() => onChange({ style })} />
          ))}
        </div>
        <Choice
          label="Agrupamento"
          value={settings.grouping}
          options={GROUPING_OPTIONS}
          triggerText={GROUPING_NAMES[settings.grouping]}
          onChange={(grouping) => onChange({ grouping: grouping as Grouping })}
        />
        <button type="button" className="stock-average stock-average-toggle" role="checkbox" aria-checked={settings.showAverage} onClick={() => onChange({ showAverage: !settings.showAverage })}>
          <span className="ck" aria-hidden="true" aria-pressed={settings.showAverage}>
            ✓
          </span>
          <span>Média de 20 dias</span>
        </button>
      </div>
    </div>
  );
}
