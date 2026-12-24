import type { ReactNode } from "react";
import { FORECAST_NAMES, type ForecastKind } from "../domain/copom-query";
import type { ComparedMeetingRow, DayMeetingRow, MeetingRow } from "../domain/meetings-table";
import { shortDateLabel } from "../domain/numbers";
import { MeetingButton } from "./meeting-button";
import { RateText } from "./rate-text";

/*
 * On a narrow screen the rows of several days are laid out as a grid, and a browser may then stop treating the elements as a table.
 * The roles say it again for people who hear the page.
 */

export const DAY_CAPTION = "Taxas em % ao ano. Decisões em pontos percentuais; DI − Focus em pontos-base.";
const COMPARED_CAPTION = "taxas em % ao ano. Embaixo: mudança até o dia principal, em pontos-base.";
export const SPLIT_MEDIAN_NOTE = "Entre duas decisões: a mediana do Focus caiu no meio, porque as respostas se dividem.";

function HeaderCell({ className, children }: { className?: string; children: ReactNode }) {
  return (
    <th scope="col" role="columnheader" className={className}>
      {children}
    </th>
  );
}

/** The headers of one day. Where there is no room for every column, the small lines say what stands under each number. */
export function DayHeader() {
  return (
    <thead role="rowgroup">
      <tr role="row">
        <HeaderCell>Reunião</HeaderCell>
        <HeaderCell className="desktop-cell">Decisão</HeaderCell>
        <HeaderCell>
          Focus<small className="mobile-cell">menor a maior</small>
        </HeaderCell>
        <HeaderCell className="desktop-cell">Faixa</HeaderCell>
        <HeaderCell>
          {FORECAST_NAMES.di}
          <small className="mobile-cell">diferença</small>
        </HeaderCell>
        <HeaderCell className="desktop-cell">DI − Focus</HeaderCell>
      </tr>
    </thead>
  );
}

function MeetingCell({ row, isChosen }: { row: MeetingRow; isChosen: boolean }) {
  return (
    <td role="rowheader">
      <MeetingButton meeting={row.key} isChosen={isChosen}>
        <RateText>{row.name}</RateText>
        <small className="mobile-cell">{row.decision}</small>
      </MeetingButton>
    </td>
  );
}

function DayCells({ row }: { row: DayMeetingRow }) {
  return (
    <>
      <td role="cell" className={row.hasDecision ? "desktop-cell" : "desktop-cell missing-value"}>
        {row.decision}
      </td>
      <td role="cell">
        {row.median}
        <small className="mobile-cell">{row.range}</small>
      </td>
      <td role="cell" className={row.hasRange ? "desktop-cell" : "desktop-cell missing-value"}>
        {row.range}
      </td>
      <td role="cell">
        {row.di}
        {row.hasDi && <small className="mobile-cell">{row.difference}</small>}
      </td>
      <td role="cell" className="desktop-cell">
        {row.difference}
      </td>
    </>
  );
}

function DayHeaders({ days }: { days: string[] }) {
  return (
    <thead role="rowgroup">
      <tr role="row">
        <HeaderCell>Reunião</HeaderCell>
        {days.map((day) => (
          <HeaderCell key={day}>
            <RateText>{shortDateLabel(day)}</RateText>
          </HeaderCell>
        ))}
      </tr>
    </thead>
  );
}

/** What the table lists: both forecasts on one day, or one of them on several days. */
export type MeetingsTableRows = { view: "one"; rows: DayMeetingRow[] } | { view: "many"; kind: ForecastKind; days: string[]; rows: ComparedMeetingRow[] };

function TableRows({ table, chosen }: { table: MeetingsTableRows; chosen: string }) {
  if (table.view === "one") {
    return table.rows.map((row) => (
      <tr key={row.key} role="row" data-selected={row.key === chosen || undefined}>
        <MeetingCell row={row} isChosen={row.key === chosen} />
        <DayCells row={row} />
      </tr>
    ));
  }
  return table.rows.map((row) => (
    <tr key={row.key} role="row" data-selected={row.key === chosen || undefined}>
      <MeetingCell row={row} isChosen={row.key === chosen} />
      {row.cells.map(({ rate, change }, index) => (
        <td key={table.days[index]} role="cell" data-date={shortDateLabel(table.days[index])}>
          {rate}
          <small>{change}</small>
        </td>
      ))}
    </tr>
  ));
}

type MeetingsCardProps = {
  table: MeetingsTableRows;
  chosen: string;
  hasSplitMedian: boolean;
  /** Why some meetings have no estimate from the DI. */
  notes: string[];
};

/** Every meeting ahead, with what each forecast says of it. */
export function MeetingsCard({ table, chosen, hasSplitMedian, notes }: MeetingsCardProps) {
  const isMany = table.view === "many";
  // The headers of several days are only dates, and a narrow screen hides them, so the caption names the forecast.
  const caption = table.view === "many" ? `${FORECAST_NAMES[table.kind]}: ${COMPARED_CAPTION}` : DAY_CAPTION;
  return (
    <section className="card" id="meeting-card">
      <h2 id="meeting-title">Reunião por reunião</h2>
      <p className="meta" id="meeting-caption">
        <RateText>{caption}</RateText>
      </p>
      <table id="meeting-table" className={isMany ? "grid copom-grid many" : "grid copom-grid"} role="table" aria-labelledby="meeting-title" aria-describedby="meeting-caption">
        {isMany ? <DayHeaders days={table.days} /> : <DayHeader />}
        <tbody role="rowgroup">
          <TableRows table={table} chosen={chosen} />
        </tbody>
      </table>
      {/* Several days show the decisions only on a narrow screen, so their note follows them. */}
      {hasSplitMedian && <p className={isMany ? "meta mobile-cell" : "meta"}>{SPLIT_MEDIAN_NOTE}</p>}
      {notes.length > 0 && (
        <p className="meta">
          <RateText>{notes.join(" ")}</RateText>
        </p>
      )}
    </section>
  );
}
