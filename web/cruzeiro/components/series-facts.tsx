import Link from "next/link";
import type { Attribution } from "../../server/snapshot";
import type { DisplaySeries } from "../domain/series";
import { monthText } from "./chart-rendering";
import { dateLabel } from "../domain/numbers";

function updateCheck(item: DisplaySeries): string {
  if (!item.onTime) return `Atualização atrasada: ${item.age} dias, prazo de ${item.freshness_limit_days}`;
  return item.returnNote ? `Atualizada no prazo: ${item.returnNote}` : "Atualizada no prazo";
}
/** Public quality results derived from the actual release. */
export function qualityChecks(item: DisplaySeries): [boolean, string][] {
  return [
    [item.empty === 0, item.empty ? `${item.empty} valores vazios` : "Sem valores vazios"],
    [item.missing === 0, item.missing ? `${item.missing} meses ausentes no período` : "Sem lacunas no período"],
    [item.repeated === 0, item.repeated ? `${item.repeated} datas repetidas` : "Sem datas repetidas"],
    [item.onTime, updateCheck(item)],
  ];
}
/** Text and symbol communicate state independently of colour. */
export function StateBadge({ ok, children }: { ok: boolean; children?: React.ReactNode }) {
  return (
    <span className="state" data-s={ok ? "ok" : "late"}>
      <i aria-hidden="true">{ok ? "✓" : "!"}</i>
      {children ?? (ok ? "em\u00a0dia" : "atrasada")}
    </span>
  );
}
/** Source, publication quality and catalog licence conditions. */
export function QualityCard({ item, publication, compact = false }: { item: DisplaySeries; publication: string; compact?: boolean }) {
  const checks = qualityChecks(item);
  return (
    <div className="card">
      <div className="rows">
        <div>
          <span>Fonte</span>
          <b>
            {item.sourceLabel}
            {item.code.startsWith("SGS ") ? `, ${item.code}` : ""}
          </b>
        </div>
        <div>
          <span>Frequência</span>
          <b>{item.frequencyLabel}</b>
        </div>
        <div>
          <span>Camada servida</span>
          <b>{item.layer}</b>
        </div>
        <div>
          <span>{compact ? "Testes de qualidade" : "Última observação"}</span>
          <b>{compact ? `${checks.filter(([ok]) => ok).length} de ${checks.length} passam` : item.frequencyLabel === "mensal" ? monthText(item.last_date ?? "") : dateLabel(item.last_date)}</b>
        </div>
      </div>
      {!compact && (
        <>
          <h6>Qualidade e origem</h6>
          <ul className="tests">
            {checks.map(([ok, text]) => (
              <li key={text}>
                <StateBadge ok={ok}>{text}</StateBadge>
              </li>
            ))}
          </ul>
          <AttributionTerms item={item} />
          <span className="meta">Publicação: {publication}</span>
        </>
      )}
      <Link prefetch={false} className="more" href={`/series/${item.key}?tab=qualidade-e-origem`}>
        Ver origem e testes
      </Link>
    </div>
  );
}
type Licence = "ODbL-1.0" | "unconfirmed";
const licenceConditions: Record<Licence, { original: string; portuguese: string }> = {
  "ODbL-1.0": {
    original: "Credit the source. If you publicly use a database made from this data, offer it under the same licence (ODbL).",
    portuguese: "Dê crédito à fonte. Se você usar publicamente uma base de dados feita com estes dados, ofereça essa base sob a mesma licença (ODbL).",
  },
  unconfirmed: {
    original: "Credit the source. No open licence was confirmed for this series: check the source's terms before you republish it.",
    portuguese: "Dê crédito à fonte. Não foi confirmada uma licença aberta para esta série: consulte os termos da fonte antes de republicar os dados.",
  },
};

/** Known licence conditions in Portuguese, preserving unrecognised source text. */
export function AttributionTerms({ item }: { item: Pick<DisplaySeries, "attribution" | "attributions"> }) {
  const terms = item.attributions ?? (item.attribution ? [item.attribution] : []);
  if (!terms.length) return <p className="attribution">Atribuição não disponível nesta publicação.</p>;
  return (
    <>
      {terms.map((entry, index) => (
        <SourceTerms terms={entry} key={index} />
      ))}
    </>
  );
}

function SourceTerms({ terms }: { terms: Attribution }) {
  const licence = (terms.license ?? "unconfirmed") as Licence;
  const translation = licenceConditions[licence];
  const translated = translation?.original === terms.condition;
  const condition = translated ? translation.portuguese : terms.condition;
  return (
    <div className="attribution">
      <a href={terms.url}>{terms.name}</a>
      <span> Licença: {terms.license_url ? <a href={terms.license_url}>{terms.license}</a> : (terms.license ?? "Licença aberta não confirmada")}</span>
      <p lang={translated ? "pt-BR" : undefined}>{condition}</p>
    </div>
  );
}
/** Common title with the approved gradient identity bar. */
export function NameRow({ title, subtitle }: { title: string; subtitle: string }) {
  return (
    <div className="name-row">
      <span className="name-bar" aria-hidden="true" />
      <div>
        <h5>{title}</h5>
        <span className="meta">{subtitle}</span>
      </div>
    </div>
  );
}
