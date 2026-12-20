import { catalogPage, catalogSize, field, type ParsedQuery, type Query } from "../domain/query";
import { frequencyNames, seriesMetadata } from "../domain/metadata";
import { type DisplaySeries, catalogRow } from "../domain/series";
import { Surface } from "./primitives";
import { UrlChoice } from "./url-controls";
import { NameRow } from "./series-facts";
import { CatalogButton, CatalogLayout, CatalogSearch } from "./catalog-controls";
import { CatalogDrawer } from "./catalog-drawer";
import { columnLabels } from "../domain/metadata";
import { ACCESS_PATH } from "../domain/account-routes";

const allColumns = Object.keys(columnLabels);
const families = ["Todas", "Juros", "Inflação", "Câmbio", "Atividade", "Crédito", "Fiscal", "Trabalho"];
const catalogOrder = [...new Set(["selic_meta", "over", "juro_real", "ipca_12m", ...Object.keys(seriesMetadata), "inpc_12m"])];

function Filters({ query }: { query: Query }) {
  const family = field(query, "family", "Todas");
  const filterLabels: Record<string, string> = { source: "Fonte", frequency: "Frequência", layer: "Camada", status: "Estado" };
  const applied = ["source", "frequency", "layer", "status"].filter((key) => field(query, key));
  function appliedValue(key: string) {
    const value = field(query, key);
    return frequencyNames[value] ?? { late: "Atrasada", ok: "Em dia" }[value] ?? value;
  }
  return (
    <>
      <div className="filters">
        <CatalogSearch query={query} value={field(query, "q")} />
        <UrlChoice label="Fonte" field="source" value={field(query, "source")} options={[["", "Todas"], ...["Banco Central", "IBGE", "Ipea"].map((name): [string, string] => [name, name])]} />
        <UrlChoice label="Frequência" field="frequency" value={field(query, "frequency")} options={[["", "Todas"], ...Object.entries(frequencyNames)]} />
        <UrlChoice
          label="Camada"
          field="layer"
          value={field(query, "layer")}
          options={[
            ["", "Todas"],
            ["bronze", "bronze"],
            ["prata", "prata"],
            ["ouro", "ouro"],
          ]}
        />
        <UrlChoice
          label="Estado"
          field="status"
          value={field(query, "status")}
          options={[
            ["", "Todos"],
            ["ok", "Em dia"],
            ["late", "Atrasada"],
          ]}
        />
        <UrlChoice
          label="Ordenar"
          field="order"
          value={field(query, "order", "catalog")}
          options={[
            ["catalog", "Catálogo"],
            ["name", "Nome"],
            ["family", "Família"],
            ["date", "Última data"],
            ["value", "Último valor"],
          ]}
        />
      </div>
      <div className="chips">
        {families.map((name) => (
          <CatalogButton className="chip" data-family={name} data-f={name} data-on={family === name ? "" : undefined} key={name} query={query} updates={{ family: name, page: "" }}>
            {name}
          </CatalogButton>
        ))}
      </div>
      <div className="chips">
        {applied.map((key) => (
          <CatalogButton key={key} className="chip applied" data-clear={key} query={query} updates={{ [key]: "", page: "" }}>
            {filterLabels[key]}: {appliedValue(key)} ×
          </CatalogButton>
        ))}
        {family !== "Todas" && (
          <CatalogButton className="chip applied" data-clear="family" query={query} updates={{ family: "", page: "" }}>
            Família: {family} ×
          </CatalogButton>
        )}
        {(applied.length > 0 || family !== "Todas" || field(query, "q")) && (
          <CatalogButton className="plain clear-filters" data-action="clear" query={query} href="/series">
            Limpar filtros
          </CatalogButton>
        )}
      </div>
    </>
  );
}

function selectRows(series: DisplaySeries[], query: Query) {
  const search = field(query, "q").toLocaleLowerCase("pt-BR");
  const filtered = series.filter((item) => {
    if (search && ![item.label, item.key, item.sourceLabel, item.code].join(" ").toLocaleLowerCase("pt-BR").includes(search)) return false;
    for (const [parameter, value] of [
      ["family", item.family],
      ["source", item.sourceLabel],
      ["frequency", item.frequency],
      ["layer", item.layer],
      ["status", item.onTime ? "ok" : "late"],
    ]) {
      const choice = field(query, parameter);
      if (choice && choice !== "Todas" && choice !== value) return false;
    }
    return true;
  });
  const order = field(query, "order");
  return filtered.sort((first, second) => {
    if (order === "name") return first.label.localeCompare(second.label, "pt-BR");
    if (order === "family") return families.indexOf(first.family) - families.indexOf(second.family) || catalogOrder.indexOf(first.key) - catalogOrder.indexOf(second.key);
    if (order === "date") return (second.last_date ?? "").localeCompare(first.last_date ?? "");
    if (order === "value") return second.points.at(-1)![1] - first.points.at(-1)![1];
    return catalogOrder.indexOf(first.key) - catalogOrder.indexOf(second.key);
  });
}

function ColumnPicker({ columns, query }: { columns: string[]; query: Query }) {
  return (
    <Surface title="Colunas do catálogo" trigger="Colunas">
      <form action="/series" className="column-picker">
        {Object.entries(query)
          .filter(([key, value]) => key !== "columns" && typeof value === "string")
          .map(([key, value]) => (
            <input key={key} name={key} type="hidden" value={String(value)} />
          ))}
        {allColumns.map((key) => (
          <label key={key}>
            <input type="checkbox" name="columns" value={key} defaultChecked={columns.includes(key)} />
            {columnLabels[key]}
          </label>
        ))}
        <button className="btn primary">Aplicar colunas</button>
      </form>
    </Surface>
  );
}

/**
 * The last choice shows every series at once, so it is labelled with the current count.
 * A size from an older shared link (41 or 50) is listed too while it still leaves another page.
 */
function sizeOptions(count: number, current: number): [string, string][] {
  const sizes: string[] = ["5", "10", "25"];
  if (!sizes.includes(String(current)) && current < count) sizes.push(String(current));
  const smaller = sizes.filter((size) => Number(size) < count);
  return [...smaller.map((size): [string, string] => [size, size]), ["todas", String(count)]];
}

function Pagination({ query, page, size, count }: { query: Query; page: number; size: number; count: number }) {
  return (
    <div className="foot">
      <span>
        {page * size + 1} a {Math.min(count, (page + 1) * size)} de {count}
      </span>
      <div className="tools">
        <CatalogButton className="btn" data-action="previous" disabled={page === 0} query={query} updates={{ page: String(Math.max(0, page - 1)) }}>
          Anterior
        </CatalogButton>
        <CatalogButton className="btn" data-action="next" disabled={(page + 1) * size >= count} query={query} updates={{ page: String(page + 1) }}>
          Próxima
        </CatalogButton>
        <UrlChoice label="Linhas por página" field="size" value={size >= count ? "todas" : String(size)} options={sizeOptions(count, size)} />
      </div>
    </div>
  );
}

function EmptyCatalog({ query }: { query: Query }) {
  return (
    <div className="card">
      <div className="empty">
        <svg width="120" height="64" viewBox="0 0 120 64" fill="none" stroke="currentColor" strokeDasharray="3 4" aria-hidden="true">
          <path d="M18 44L52 14L92 30L104 52" />
          <g stroke="none" fill="currentColor">
            <circle cx="18" cy="44" r="3" />
            <circle cx="52" cy="14" r="4" />
            <circle cx="92" cy="30" r="3" />
            <circle cx="104" cy="52" r="3" />
          </g>
        </svg>
        <b>Nenhuma série nesse recorte</b>
        <span>Tire um filtro ou busque pelo código da série.</span>
        <CatalogButton className="btn" data-action="clear" query={query} href="/series">
          Limpar filtros
        </CatalogButton>
      </div>
    </div>
  );
}

/** Filtered and paginated public catalog with the approved table, cards and drawer. */
export function Catalog({ series, query, publication }: { series: DisplaySeries[]; query: ParsedQuery; publication: string }) {
  const requestedQuery = query;
  const requestedPage = field(query, "page");
  const filtered = selectRows(series, query);
  const size = catalogSize(query, filtered.length);
  const page = catalogPage(requestedPage, filtered.length, size);
  query = { ...query, page: String(page) };
  const rows = filtered.slice(page * size, (page + 1) * size).map(catalogRow);
  const wanted = field(query, "selected", "selic_meta");
  let selected = series.find((item) => item.key === wanted && rows.some((row) => row.key === item.key));
  if (!selected && wanted !== "none") selected = series.find((item) => item.key === rows[0]?.key);
  const columns = query.columns ?? allColumns;
  const marked = field(query, "marked").split(",").filter(Boolean);
  const published = series.filter((item) => item.layer !== "ouro").length;
  // Phone cards keep the selection the URL already has: writing the docked default into it would open it as a modal.
  const cardQuery = selected ? query : { ...query, selected: "none" };
  // The desktop table highlights the series the drawer shows, which may be a fallback when the default is filtered out.
  const tableQuery = { ...query, selected: selected?.key ?? "none" };
  const pagination = <Pagination query={query} page={page} size={size} count={filtered.length} />;
  const compactSizeQuery = { ...requestedQuery, size: requestedQuery.size ?? "5" };
  const compactSize = catalogSize(compactSizeQuery, filtered.length);
  const compactPage = catalogPage(requestedPage, filtered.length, compactSize);
  const compactQuery = { ...compactSizeQuery, page: String(compactPage) };
  const compactRows = filtered.slice(compactPage * compactSize, (compactPage + 1) * compactSize).map(catalogRow);
  let compactSelected = series.find((item) => item.key === wanted && compactRows.some((row) => row.key === item.key));
  if (!compactSelected && wanted !== "none") compactSelected = series.find((item) => item.key === compactRows[0]?.key);
  const compactPagination = <Pagination query={compactQuery} page={compactPage} size={compactSize} count={filtered.length} />;
  return (
    <>
      <div className="titlebar">
        <NameRow title="Séries" subtitle="Catálogo do lakehouse" />
        <div className="acts">
          <ColumnPicker columns={columns} query={query} />
          <CatalogButton className="btn" data-action="gate" query={query} href={ACCESS_PATH}>
            Baixar a lista
          </CatalogButton>
        </div>
      </div>
      <Filters query={query} />
      {!series.some((item) => item.key === "juro_real") && <p role="status">Juro real indisponível nesta publicação.</p>}
      <span className="meta">
        {filtered.length !== series.length && `${filtered.length} de `}
        {series.length} séries: {published} publicadas e {series.length - published} calculadas pelo Cruzeiro
      </span>
      <div className="tray">
        <span>
          {marked.length} marcadas para comparar: <b>{marked.map((key) => series.find((item) => item.key === key)?.label).join(", ")}</b>
        </span>
        <CatalogButton className="btn primary" data-action="compare-marked" query={query} href={`/comparar?selected=${marked.join(",")}`}>
          Comparar ({marked.length})
        </CatalogButton>
      </div>
      {!rows.length ? (
        <EmptyCatalog query={query} />
      ) : (
        <CatalogLayout
          selected={!!selected}
          rows={rows}
          columns={columns}
          tableQuery={tableQuery}
          cardQuery={cardQuery}
          publication={publication}
          drawer={selected && <CatalogDrawer item={selected} query={query} publication={publication} compact={false} />}
          pagination={pagination}
          compactPagination={compactPagination}
          compactQuery={compactQuery}
          compactRows={compactRows}
          compactDrawer={compactSelected && <CatalogDrawer item={compactSelected} query={compactQuery} publication={publication} />}
        />
      )}
    </>
  );
}
