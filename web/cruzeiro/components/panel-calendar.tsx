"use client";

import { Fragment } from "react";
import type { DisplaySeries } from "../domain/series";
import { monthlyRows, number, yearTotal } from "../domain/numbers";
import { monthText } from "./chart-rendering";

/** Approved calendar orientation follows the available viewport. */
export function PanelCalendar({ series }: { series: DisplaySeries }) {
  return (
    <>
      <div className="phone-only">
        <CalendarView series={series} phone />
      </div>
      <div className="desktop-only">
        <CalendarView series={series} phone={false} />
      </div>
    </>
  );
}

function CalendarView({ series, phone }: { series: DisplaySeries; phone: boolean }) {
  const rows = monthlyRows(series.points);
  const latestYear = Number(rows.at(-1)![0].slice(0, 4));
  const years = [latestYear - 2, latestYear - 1, latestYear];
  const values = rows.filter(([date]) => Number(date.slice(0, 4)) >= years[0]).map(([, value]) => value);
  const low = Math.min(...values);
  const high = Math.max(...values);
  const months = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"];
  function cell(year: number, month: number) {
    const value = rows.find(([date]) => date.slice(0, 7) === `${year}-${String(month + 1).padStart(2, "0")}`)?.[1];
    if (value === undefined) return <span className="none">sem dado</span>;
    const shade = 6 + ((value - low) / (high - low || 1)) * 56;
    return <span style={{ background: `color-mix(in srgb,var(--d-heat) ${shade}%,var(--d-surface))` }}>{number(value)}</span>;
  }
  function total(year: number) {
    return <span className="sum">{number(yearTotal(rows, year, "inflation"))}%</span>;
  }
  return (
    <div className="card">
      <div className="card-head">
        <div>
          <h6>IPCA mês a mês</h6>
          <span className="meta">
            Variação mensal, %. {latestYear} até {monthText(series.last_date!)}.
          </span>
        </div>
        <div className="scale">
          <span>{number(low)}%</span>
          <i />
          <span>{number(high)}%</span>
        </div>
      </div>
      <div className="heat" style={{ gridTemplateColumns: phone ? "40px repeat(3,minmax(0,1fr))" : "48px repeat(12,minmax(0,1fr)) 72px" }}>
        <span />
        {(phone ? years : months).map((value) => (
          <span className="h" key={value}>
            {value}
          </span>
        ))}
        {!phone && <span className="h">No ano</span>}
        {phone
          ? months.map((month, index) => (
              <Fragment key={month}>
                <span className="h">{month}</span>
                {years.map((year) => (
                  <Fragment key={year}>{cell(year, index)}</Fragment>
                ))}
              </Fragment>
            ))
          : years.map((year) => (
              <Fragment key={year}>
                <span className="h">{year}</span>
                {months.map((month, index) => (
                  <Fragment key={month}>{cell(year, index)}</Fragment>
                ))}
                {total(year)}
              </Fragment>
            ))}
        {phone && (
          <>
            <span className="h">No ano</span>
            {years.map((year) => (
              <Fragment key={year}>{total(year)}</Fragment>
            ))}
          </>
        )}
      </div>
    </div>
  );
}

/** Keep the approved phone order available in the server markup. */
export function PanelLayout({ calendar, ranking, band, sources }: { calendar: React.ReactNode; ranking: React.ReactNode; band: React.ReactNode; sources: React.ReactNode }) {
  const mobile = (
    <>
      {calendar}
      {ranking}
      {band}
      {sources}
    </>
  );
  return (
    <>
      <div className="phone-only panel-mobile">{mobile}</div>
      <div className="g desktop-only">
        <div className="s7 col">
          {calendar}
          {band}
        </div>
        <div className="s5 col">
          {ranking}
          {sources}
        </div>
      </div>
    </>
  );
}
