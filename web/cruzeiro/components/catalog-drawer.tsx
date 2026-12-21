import Link from "next/link";
import type { Query } from "../domain/query";
import { catalogRow, show, type DisplaySeries } from "../domain/series";
import { dateLabel, extremes, formatChange, periodPoints } from "../domain/numbers";
import { CatalogDetail } from "./catalog-detail";
import { CatalogButton } from "./catalog-controls";
import { NameRow, StateBadge, qualityChecks } from "./series-facts";
import { Sparkline } from "./chart";
import { ChangeLabel } from "./change-label";
import { ACCESS_PATH } from "../domain/account-routes";

function observationDate(item: DisplaySeries) {
  if (item.frequency !== "monthly") return dateLabel(item.last_date);
  const months = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"];
  const date = item.last_date;
  return date ? `${months[Number(date.slice(5, 7)) - 1]}/${date.slice(2, 4)}` : "sem data";
}

function FactRows({ rows }: { rows: [string, string][] }) {
  return (
    <div className="rows">
      {rows.map(([label, value]) => (
        <div key={label}>
          <span>{label}</span>
          <b>{value}</b>
        </div>
      ))}
    </div>
  );
}

/** Catalog detail retains the approved facts, trend, quality and action markup. */
export function CatalogDrawer({ item, publication, query, compact = true }: { item: DisplaySeries; publication: string; query: Query; compact?: boolean }) {
  const bounds = extremes(periodPoints(item.points, "2A"));
  const row = catalogRow(item);
  const focus = item.key.startsWith("focus_") && item.key.endsWith("fim_ano");
  return (
    <CatalogDetail title={item.label} query={query} compact={compact}>
      <div className="drawer-head">
        <NameRow title={item.label} subtitle={`${item.code} · ${item.sourceLabel}`} />
        <CatalogButton className="x" data-action="close-drawer" aria-label="Fechar detalhe" query={query} updates={{ selected: "none" }}>
          ×
        </CatalogButton>
      </div>
      <div className="big" style={{ fontSize: 34 }}>
        {show(item, row.latest[1])}
        {item.unit === "percent_per_year" && <small>a.a.</small>}
      </div>
      <div className="delta">
        {focus ? (
          <>Previsão para o fim de {item.last_date?.slice(0, 4)}</>
        ) : (
          <>
            <ChangeLabel value={row.annualChange} text={formatChange(row.annualChange, item.unit.startsWith("percent"))} /> em 12 meses
          </>
        )}
      </div>
      <Sparkline points={periodPoints(item.points, "2A")} label={item.label} large seriesKey={item.key} />
      {focus && <p className="meta focus-note">Em janeiro, a previsão passa a se referir ao fim do novo ano.</p>}
      <FactRows
        rows={[
          ["Família", item.family],
          ["Unidade", item.unitLabel],
          ["Mínima e máxima", `${show(item, bounds?.minimum[1])} a ${show(item, bounds?.maximum[1])}`],
        ]}
      />
      <FactRows
        rows={[
          ["Fonte", item.sourceLabel],
          ["Frequência", item.frequencyLabel],
          ["Camada servida", item.layer],
          ["Última observação", observationDate(item)],
        ]}
      />
      <h6 className="lbl">Qualidade</h6>
      <ul className="tests">
        {qualityChecks(item).map(([ok, text]) => (
          <li key={text}>
            <StateBadge ok={ok}>{text}</StateBadge>
          </li>
        ))}
      </ul>
      <span className="meta">Publicação: {publication}</span>
      <Link prefetch={false} className="more" href={`/series/${item.key}?tab=qualidade-e-origem`}>
        Ver origem e testes
      </Link>
      <div className="acts">
        <Link prefetch={false} className="btn primary" href={`/series/${item.key}`}>
          Abrir a série
        </Link>
        <CatalogButton className="btn" data-compare={item.key} query={query} href={`/comparar?selected=${item.key},selic_meta`}>
          Comparar
        </CatalogButton>
        <CatalogButton className="btn" data-action="gate" query={query} href={ACCESS_PATH}>
          Baixar
        </CatalogButton>
      </div>
    </CatalogDetail>
  );
}
