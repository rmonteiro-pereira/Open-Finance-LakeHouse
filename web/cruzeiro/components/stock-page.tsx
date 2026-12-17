"use client";

import Link from "next/link";
import { useState, useSyncExternalStore } from "react";
import { dateLabel, number } from "../domain/numbers";
import { autoGrouping, periodWindow, STACKED_LAYOUT_MAX_WIDTH } from "../domain/stock-candles";
import { stockKey } from "../domain/stock-series";
import { yearExtremes } from "../domain/stock-figures";
import type { DailyPrice, Grouping, StockCompany, StockPeriod } from "../domain/stock-types";
import type { PriceStyle } from "./stock-chart";
import { StockChartCard } from "./stock-chart-card";
import { StockHeader } from "./stock-header";
import { FollowButton } from "./member-actions";

/** Width assumed on the server. The real width replaces it as soon as the page is in the browser. */
const SERVER_VIEWPORT_WIDTH = 1366;
const SIDE_SPACE_WIDE = 160;
const SIDE_SPACE_NARROW = 64;
const PRICE_AXIS_WIDTH = 72;

function readViewportWidth(): number {
  return window.innerWidth;
}

function watchNothing(): () => void {
  return () => {};
}

function Extreme({ label, value, date }: { label: string; value: number; date: string }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>
        R$ {number(value)} <small>{dateLabel(date)}</small>
      </dd>
    </div>
  );
}

/** One stock: header, chart card, twelve-month extremes and the way back to the list. The default view is six months by day. */
export function StockPage({ company, companies, history }: { company: StockCompany; companies: StockCompany[]; history: DailyPrice[] }) {
  const viewportWidth = useSyncExternalStore(watchNothing, readViewportWidth, () => SERVER_VIEWPORT_WIDTH);
  const [period, setPeriod] = useState<StockPeriod>("6M");
  const [style, setStyle] = useState<PriceStyle>("Velas");
  const [chosenGrouping, setChosenGrouping] = useState<Grouping | null>(null);
  const [showAverage, setShowAverage] = useState(false);
  const plotWidth = (viewportWidth > STACKED_LAYOUT_MAX_WIDTH ? viewportWidth - SIDE_SPACE_WIDE : viewportWidth - SIDE_SPACE_NARROW) - PRICE_AXIS_WIDTH;
  const grouping = chosenGrouping ?? autoGrouping(periodWindow(history, period), plotWidth, viewportWidth);
  const extremes = yearExtremes(history);
  function change(changes: Partial<{ period: StockPeriod; style: PriceStyle; grouping: Grouping; showAverage: boolean }>) {
    if (changes.period) {
      setPeriod(changes.period);
      setChosenGrouping(null);
    }
    if (changes.style) setStyle(changes.style);
    if (changes.grouping) setChosenGrouping(changes.grouping);
    if (changes.showAverage !== undefined) setShowAverage(changes.showAverage);
  }
  return (
    <div className="stock-screen">
      <StockHeader company={company} companies={companies} last={history[history.length - 1]} />
      <StockChartCard company={company} history={history} settings={{ period, style, grouping, showAverage }} onChange={change} />
      <dl className="stock-readout">
        <Extreme label="Máxima em 12 meses" value={extremes.high.value} date={extremes.high.date} />
        <Extreme label="Mínima em 12 meses" value={extremes.low.value} date={extremes.low.date} />
      </dl>
      <div className="acts stock-actions">
        <FollowButton seriesKey={stockKey(company.code)} noun="ação" />
        <Link className="btn" href={`/comparar?selected=${stockKey(company.code)},usd_brl,ipca`}>
          Comparar
        </Link>
        <Link href="/acoes">Todas as ações</Link>
      </div>
    </div>
  );
}
