import type { ReactNode } from "react";
import { FORECAST_NAMES } from "../domain/copom-query";
import type { ComparedMeetingRow, DayMeetingRow, MeetingRow } from "../domain/meetings-table";
import { shortDateLabel } from "../domain/numbers";
import { MeetingButton } from "./meeting-button";
import { RateText, type TextWriter } from "./rate-text";

/*
 * On a narrow screen the rows of several days are laid out as a grid, and a browser may then stop treating the elements as a table.
 * The roles say it again for people who hear the page.
 */

export const DAY_CAPTION = "Taxas em % ao ano. Decisões em pontos percentuais; DI − Focus em pontos-base.";
const COMPARED_CAPTION = "Taxas em % ao ano. Embaixo: mudança até o dia principal, em pontos-base.";
export const SPLIT_MEDIAN_NOTE = "Entre duas decisões: a mediana do Focus caiu no meio, porque as respostas se dividem.";

function HeaderCell({ className, children }: { className?: string; children: ReactNode }) {
  return (
    <th scope="col" role="columnheader" className={className}>
      {children}
    </th>
  );
}

/** The headers of one day. Where there is no room for every column, the small lines say what stands under each number. */
export function DayHeader({ Text = RateText }: { Text?: TextWriter }) {
  return (
    <thead role="rowgroup">
      <tr role="row">
        <HeaderCell>
          <Text>Reunião</Text>
        </HeaderCell>
        <HeaderCell className="desktop-cell">
          <Text>Decisão</Text>
        </HeaderCell>
        <HeaderCell>
          <Text>Focus</Text>
          <small className="mobile-cell">
            <Text>menor a maior</Text>
          </small>
        </HeaderCell>
        <HeaderCell className="desktop-cell">
          <Text>Faixa</Text>
        </HeaderCell>
        <HeaderCell>
          <Text>{FORECAST_NAMES.di}</Text>
          <small className="mobile-cell">
            <Text>diferença</Text>
          </small>
        </HeaderCell>
        <HeaderCell className="desktop-cell">
          <Text>DI − Focus</Text>
        </HeaderCell>
      </tr>
    </thead>
  );
}

function MeetingCell({ row, isChosen, Text = RateText }: { row: MeetingRow; isChosen: boolean; Text?: TextWriter }) {
  return (
    <td role="rowheader">
      <MeetingButton meeting={row.key} isChosen={isChosen}>
        <Text>{row.name}</Text>
        <small className="mobile-cell">
          <Text>{row.decision}</Text>
        </small>
      </MeetingButton>
    </td>
  );
}

/** One meeting on one day. The small lines take the place of the columns that a narrow screen leaves out. */
export function DayRow({ row, isChosen = false, Text = RateText }: { row: DayMeetingRow; isChosen?: boolean; Text?: TextWriter }) {
  return (
    <tr role="row" data-selected={isChosen || undefined}>
      <MeetingCell row={row} isChosen={isChosen} Text={Text} />
      <td role="cell" className={row.hasDecision ? "desktop-cell" : "desktop-cell missing-value"}>
        <Text>{row.decision}</Text>
      </td>
      <td role="cell">
        <Text>{row.median}</Text>
        <small className="mobile-cell">
          <Text>{row.range}</Text>
        </small>
      </td>
      <td role="cell" className={row.hasRange ? "desktop-cell" : "desktop-cell missing-value"}>
        <Text>{row.range}</Text>
      </td>
      <td role="cell">
        <Text>{row.di}</Text>
        {row.hasDi && (
          <small className="mobile-cell">
            <Text>{row.difference}</Text>
          </small>
        )}
      </td>
      <td role="cell" className="desktop-cell">
        <Text>{row.difference}</Text>
      </td>
    </tr>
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
export type MeetingsTableRows = { view: "one"; rows: DayMeetingRow[] } | { view: "many"; days: string[]; rows: ComparedMeetingRow[] };

function TableRows({ table, chosen }: { table: MeetingsTableRows; chosen: string }) {
  if (table.view === "one") {
    return table.rows.map((row) => <DayRow key={row.key} row={row} isChosen={row.key === chosen} />);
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
  return (
    <section className="card" id="meeting-card">
      <h2 id="meeting-title">Reunião por reunião</h2>
      <p className="meta" id="meeting-caption">
        <RateText>{isMany ? COMPARED_CAPTION : DAY_CAPTION}</RateText>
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
