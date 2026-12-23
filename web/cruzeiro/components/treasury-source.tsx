import { dateLabel } from "../domain/numbers";
import { StateBadge } from "./series-facts";

/** Credits accompany every page that displays the public Tesouro database. */
export function TreasurySource() {
  return (
    <div className="treasury-source meta">
      Fonte: <a href="https://www.tesourotransparente.gov.br/ckan/dataset/taxas-dos-titulos-ofertados-pelo-tesouro-direto">Tesouro Transparente</a>
      {" · Licença\u00a0"}
      <a href="https://opendatacommons.org/licenses/odbl/1-0/">ODbL</a>
      {" · "}
      <a href="https://www.tesourotransparente.gov.br/ckan/dataset/f0468ecc-ae97-4287-89c2-6d8139fb4343">Vendas</a>
      {" · "}
      <a href="https://www.tesourotransparente.gov.br/ckan/dataset/f30db6e4-6123-416c-b094-be8dfc823601">Recompras</a>
    </div>
  );
}

/**
 * The credits of a rate page that can show B3's futures. The footer is outside the page and does not know the source on screen,
 * so it has both and the style sheet leaves the one that the page names. Without a name both stay, so that no data appears without its credit. The class around them keeps that choice away from the footer of every other page. B3's data is shown for non-commercial use.
 */
export function CurveSourceCredits() {
  return (
    <div className="curve-credits">
      <p className="meta futures-source">Fonte: B3, uso não comercial · Selic: Banco Central</p>
      <TreasurySource />
    </div>
  );
}

/**
 * The credits of the Copom page. The footer does not know whether the page shows B3's data, so it has both lines and the style sheet leaves one.
 * The line with B3 stays unless the page says that it shows nothing of B3, so that the data never appears without its credit.
 */
export function CopomSourceCredits() {
  return (
    <div className="copom-credits">
      <p className="meta b3-credit">Fontes: Banco Central (Selic e Focus) · B3 (DI e opções), uso não comercial</p>
      <p className="meta open-credit">Fonte: Banco Central (Selic e Focus)</p>
    </div>
  );
}

/** Use the series quality wording for daily data more than seven days old. */
export function TreasuryFreshness({ latestDate, generatedAt, today }: { latestDate: string; generatedAt: string; today: string }) {
  const date = latestDate || generatedAt.slice(0, 10);
  const age = Math.floor((Date.parse(today) - Date.parse(date)) / 86_400_000);
  if (age <= 7) return null;
  return (
    <p className="notice" role="status">
      <StateBadge ok={false} /> Atualização atrasada: {age} dias, prazo de 7. {latestDate ? "Última observação" : "Publicação"} em {dateLabel(date)}.
    </p>
  );
}
