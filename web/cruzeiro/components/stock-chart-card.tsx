"use client";

import dynamic from "next/dynamic";
import { useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import { aggregateCandles, autoGrouping, periodWindow, STACKED_LAYOUT_MAX_WIDTH, visibleStartIndex } from "../domain/stock-candles";
import type { DailyPrice, Grouping, StockPeriod } from "../domain/stock-types";
import type { PriceStyle } from "./stock-chart";
import { StockTable } from "./stock-table";
import { StockToolbar } from "./stock-toolbar";

import { noSubscription } from "./use-session";

// A dynamic component makes the page announce the chart library, so it downloads with the page and not after hydration.
const StockChart = dynamic(() => import("./stock-chart").then((module) => module.StockChart));

/** Width assumed on the server. The real width replaces it as soon as the page is in the browser. */
const SERVER_VIEWPORT_WIDTH = 1366;
const SIDE_SPACE_WIDE = 160;
const SIDE_SPACE_NARROW = 64;
const PRICE_AXIS_WIDTH = 72;

function readViewportWidth(): number {
  return window.innerWidth;
}

const GROUPING_WORDS = { day: "dia", week: "semana", month: "mês" };

/** The chart card: toolbar, the chart or its table, and the caption with the table switch. */
export function StockChartCard({ name, code, history }: { name: string; code: string; history: DailyPrice[] }) {
  const viewportWidth = useSyncExternalStore(noSubscription, readViewportWidth, () => SERVER_VIEWPORT_WIDTH);
  const [period, setPeriod] = useState<StockPeriod>("6M");
  const [style, setStyle] = useState<PriceStyle>("Velas");
  const [chosenGrouping, setChosenGrouping] = useState<Grouping | null>(null);
  const [showAverage, setShowAverage] = useState(false);
  const plotWidth = (viewportWidth > STACKED_LAYOUT_MAX_WIDTH ? viewportWidth - SIDE_SPACE_WIDE : viewportWidth - SIDE_SPACE_NARROW) - PRICE_AXIS_WIDTH;
  const grouping = chosenGrouping ?? autoGrouping(periodWindow(history, period), plotWidth, viewportWidth);
  function change(changes: Partial<{ period: StockPeriod; style: PriceStyle; grouping: Grouping; showAverage: boolean }>) {
    if (changes.period) {
      setPeriod(changes.period);
      setChosenGrouping(null);
    }
    if (changes.style) setStyle(changes.style);
    if (changes.grouping) setChosenGrouping(changes.grouping);
    if (changes.showAverage !== undefined) setShowAverage(changes.showAverage);
  }
  const [showTable, setShowTable] = useState(false);
  const [tablePage, setTablePage] = useState(0);
  const captionRef = useRef<HTMLTableCaptionElement>(null);
  // Opening the table moves focus to its caption so a keyboard or screen reader user lands on it.
  useEffect(() => {
    if (showTable) captionRef.current?.focus();
  }, [showTable]);
  const chartCandles = useMemo(() => aggregateCandles(history, grouping), [history, grouping]);
  const windowCandles = useMemo(() => aggregateCandles(periodWindow(history, period), grouping), [history, period, grouping]);
  const visibleStart = useMemo(() => visibleStartIndex(history, chartCandles, period), [history, chartCandles, period]);
  return (
    <section className="card stock-chart-card" aria-label="Histórico de preços">
      <StockToolbar settings={{ period, style, grouping, showAverage }} onChange={change} />
      {showTable ? (
        <StockTable candles={windowCandles} page={tablePage} onPage={setTablePage} captionRef={captionRef} />
      ) : (
        <StockChart
          name={name}
          code={code}
          period={period}
          candles={chartCandles}
          allDays={history}
          visibleStart={visibleStart}
          grouping={grouping}
          style={style}
          showAverage={showAverage}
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
