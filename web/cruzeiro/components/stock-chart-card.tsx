"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import { aggregateCandles, periodWindow, visibleStartIndex } from "../domain/stock-candles";
import type { DailyPrice, StockCompany } from "../domain/stock-types";
import { StockChart } from "./stock-chart";
import { StockTable } from "./stock-table";
import { StockToolbar, type ChartSettings } from "./stock-toolbar";

const GROUPING_WORDS = { day: "dia", week: "semana", month: "mês" };

/** The chart card: toolbar, the chart or its table, and the caption with the table switch. */
export function StockChartCard({
  company,
  history,
  settings,
  onChange,
}: {
  company: StockCompany;
  history: DailyPrice[];
  settings: ChartSettings;
  onChange: (changes: Partial<ChartSettings>) => void;
}) {
  const [showTable, setShowTable] = useState(false);
  const [tablePage, setTablePage] = useState(0);
  const captionRef = useRef<HTMLTableCaptionElement>(null);
  // Opening the table moves focus to its caption so a keyboard or screen reader user lands on it.
  useEffect(() => {
    if (showTable) captionRef.current?.focus();
  }, [showTable]);
  const { period, grouping } = settings;
  const chartCandles = useMemo(() => aggregateCandles(history, grouping), [history, grouping]);
  const windowCandles = useMemo(() => aggregateCandles(periodWindow(history, period), grouping), [history, period, grouping]);
  const visibleStart = useMemo(() => visibleStartIndex(history, chartCandles, period), [history, chartCandles, period]);
  return (
    <section className="card stock-chart-card" aria-label="Histórico de preços">
      <StockToolbar settings={settings} onChange={onChange} />
      {showTable ? (
        <StockTable candles={windowCandles} page={tablePage} onPage={setTablePage} captionRef={captionRef} />
      ) : (
        <StockChart
          name={company.name}
          code={company.code}
          period={period}
          candles={chartCandles}
          allDays={history}
          visibleStart={visibleStart}
          grouping={grouping}
          style={settings.style}
          showAverage={settings.showAverage}
        />
      )}
      <div className="stock-chart-caption">
        <span className="meta">
          Por {GROUPING_WORDS[grouping]} · {windowCandles.length} períodos
        </span>
        <button type="button" className="stock-table-link" aria-pressed={showTable} onClick={() => setShowTable(!showTable)}>
          {showTable ? "Ver gráfico" : "Ver tabela"}
        </button>
      </div>
    </section>
  );
}
