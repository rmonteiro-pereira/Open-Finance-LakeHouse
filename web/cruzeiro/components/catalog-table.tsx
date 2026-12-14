import { field, type Query } from "../domain/query";
import { type CatalogRow, show } from "../domain/series";
import { formatChange } from "../domain/numbers";
import { Sparkline } from "./chart";
import { ChangeLabel } from "./change-label";
import { CatalogButton, CatalogPick } from "./catalog-controls";
import { StateBadge } from "./series-facts";

/** The approved optional catalog columns in their original order. */
export const columnLabels: Record<string, string> = { source: "Fonte", family: "Família", value: "Último valor", change: "12\u00a0meses", trend: "Tendência", seen: "Publicação", status: "Estado" };

type TableProps = { rows: CatalogRow[]; columns: string[]; query: Query; publication: string };

function MarkSeries({ item, query }: { item: CatalogRow; query: Query }) {
  const marked = field(query, "marked", "selic_meta,ipca_12m").split(",");
  const selected = marked.includes(item.key);
  const next = selected ? marked.filter((key) => key !== item.key) : [...marked, item.key];
  return (
    <CatalogButton className="ck" query={query} updates={{ marked: next.join(",") }} data-mark={item.key} aria-pressed={selected} aria-label={`Marcar ${item.label} para comparar`}>
      ✓
    </CatalogButton>
  );
}

function CatalogChange({ item }: { item: CatalogRow }) {
  if (item.key.startsWith("focus_") && item.key.endsWith("fim_ano")) return <>fim de {item.last_date?.slice(0, 4)}</>;
  const text = formatChange(item.annualChange, item.unit.startsWith("percent")).replace(" p.p.", "\u00a0p.p.");
  return <ChangeLabel value={item.annualChange} text={text} />;
}

function CatalogCell({ item, column, publication }: { item: CatalogRow; column: string; publication: string }) {
  if (column === "source") return item.sourceLabel;
  if (column === "family")
    return (
      <span className="fam">
        <i className="fd" data-f={item.family} />
        {item.family}
      </span>
    );
  if (column === "value")
    return (
      <>
        {item.unit === "index" ? (
          <>
            {show(item, item.latest[1]).replace(" índice", "")}
            <small>índice</small>
          </>
        ) : (
          show(item, item.latest[1])
        )}
        {item.unit === "percent_per_year" && <small>a.a.</small>}
      </>
    );
  if (column === "change") return <CatalogChange item={item} />;
  if (column === "trend") return <Sparkline points={item.trend} label={item.label} change={item.annualChange} seriesKey={item.key} />;
  if (column === "seen") return publication.replace(/\/\d{4}/, "").replace(" ", "\u00a0");
  return <StateBadge ok={item.onTime} />;
}

function columnClass(column: string) {
  return `column-${column}${["source", "family", "status"].includes(column) ? " l" : ""}`;
}

/** The approved table structure with live values and URL-backed row actions. */
export function CatalogTable({ rows, columns, query, publication }: TableProps) {
  return (
    <div className="card" style={{ padding: 8 }}>
      <div className="tw">
        <table className="grid catalog-table">
          <thead>
            <tr>
              <th className="check-column" aria-label="Comparar">
                Comparar
              </th>
              <th className="l series-column">Série</th>
              {columns.map((column) => (
                <th key={column} className={columnClass(column)}>
                  {columnLabels[column]}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.map((item) => (
              <CatalogPick seriesKey={item.key} query={query} selected={field(query, "selected", "selic_meta") === item.key} key={item.key}>
                <td className="l">
                  <MarkSeries item={item} query={query} />
                </td>
                <td className="l">
                  <CatalogButton className="plain" data-pick={item.key} query={query} updates={{ selected: item.key }}>
                    <span className="nm">{item.label}</span>
                    <small>
                      {item.source === "bacen_focus" ? "Focus" : item.code.replace("IBGE, PNAD Contínua", "PNAD Contínua")} · {item.frequencyLabel}
                    </small>
                  </CatalogButton>
                </td>
                {columns.map((column) => (
                  <td key={column} className={columnClass(column)}>
                    <CatalogCell item={item} column={column} publication={publication} />
                  </td>
                ))}
              </CatalogPick>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

/** Compact catalog cards retain the mock's element order and state attributes. */
export function CatalogCards({ rows, query }: { rows: CatalogRow[]; query: Query }) {
  return (
    <div className="col" style={{ gap: 8 }}>
      {rows.map((item) => (
        <CatalogPick card seriesKey={item.key} query={query} selected={field(query, "selected", "selic_meta") === item.key} key={item.key}>
          <div className="who">
            <MarkSeries item={item} query={query} />
            <div>
              <b>{item.label}</b>
              <small>
                {item.code} · {item.frequencyLabel}
              </small>
            </div>
          </div>
          <div className="val">
            <b>{show(item, item.latest[1])}</b>
            <small>
              <CatalogChange item={item} />
            </small>
          </div>
          <Sparkline points={item.trend} label={item.label} change={item.annualChange} seriesKey={item.key} />
          <div className="val">
            <StateBadge ok={item.onTime} />
          </div>
        </CatalogPick>
      ))}
    </div>
  );
}
