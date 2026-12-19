import Link from "next/link";
import { cacheLife } from "next/cache";
import { notFound } from "next/navigation";
import { getTreasuryReleaseAt, getTreasuryHistoryAt, treasuryHistory } from "../../server/treasury-prices";
import { dateLabel, formatValue, publicationLabel, type Period } from "../domain/numbers";
import { treasuryBondPath } from "../domain/treasury-bonds";
import { TreasuryCurve, TreasuryBondList } from "./treasury-list";
import { TreasuryFlowHistory, TreasuryQuoteHistory } from "./treasury-history";
import { TreasuryFreshness } from "./treasury-source";
import { UrlChoice, PeriodControl, UrlState } from "./url-controls";

/** Cache the list and curve under the same immutable manifest and explicit URL filters. */
export async function CachedTreasuryList({ releasePath, today, product, indexer }: { releasePath: string; today: string; product: string; indexer: string }) {
  "use cache";
  cacheLife("max");
  const release = await getTreasuryReleaseAt(releasePath);
  const products = Object.keys(release.curve).sort();
  const selected = products.includes(product) ? product : (products.find((name) => name === "Tesouro Prefixado") ?? products[0] ?? "");
  const active = release.bonds.filter((bond) => bond.maturity > today);
  const indexers = [...new Set(active.map((bond) => bond.indexer))].sort();
  const chosenIndexer = indexers.includes(indexer) ? indexer : "Todos";
  const shown = active.filter((bond) => chosenIndexer === "Todos" || bond.indexer === chosenIndexer);
  return (
    <UrlState query={{ product: selected, indexer: chosenIndexer }}>
      <div className="treasury-screen col">
        <div className="titlebar">
          <div className="name-row">
            <span className="name-bar" aria-hidden="true" />
            <div>
              <h1>Renda fixa</h1>
              <span className="meta">Tesouro Direto · publicado em {publicationLabel(release.generatedAt)}</span>
            </div>
          </div>
        </div>
        <TreasuryFreshness latestDate={release.latestDate} generatedAt={release.generatedAt} today={today} />
        <TreasuryCurve curve={release.curve} product={selected} date={release.latestDate} />
        <div className="tools">
          <UrlChoice field="indexer" label="Indexador" value={chosenIndexer} options={[["Todos", "Todos"], ...indexers.map((name): [string, string] => [name, name])]} />
        </div>
        <TreasuryBondList bonds={shown} date={release.latestDate} />
        <p className="meta">Cotações indicativas, não preços de negócios executados. Títulos vencidos permanecem acessíveis pelo endereço de seu histórico.</p>
      </div>
    </UrlState>
  );
}

/** A permanent bond address retains its history after maturity and never invents a current price. */
export async function CachedTreasuryBond({ releasePath, today, bondKey, period }: { releasePath: string; today: string; bondKey: string; period: Period }) {
  "use cache";
  cacheLife("max");
  const release = await getTreasuryReleaseAt(releasePath);
  const bond = release.bonds.find((item) => item.key === bondKey);
  if (!bond) notFound();
  const history = treasuryHistory(await getTreasuryHistoryAt(releasePath, bondKey), bondKey);
  const matured = bond.maturity <= today;
  return (
    <UrlState query={{ period }}>
      <div className="treasury-screen col">
        <Link href="/renda-fixa" className="meta">
          Renda fixa
        </Link>
        <div className="titlebar">
          <div className="name-row">
            <span className="name-bar" aria-hidden="true" />
            <div>
              <h1>
                {bond.name} {bond.maturity.slice(0, 4)}
              </h1>
              <span className="meta">
                {bond.family} · {bond.indexer} · vencimento em {dateLabel(bond.maturity)}
              </span>
            </div>
          </div>
          <PeriodControl value={period} />
        </div>
        {matured && (
          <p className="notice" role="status">
            Título vencido em {dateLabel(bond.maturity)}. Este é o histórico das cotações e dos fluxos publicados.
          </p>
        )}
        {matured && history.quotes.length > 0 && <p className="meta treasury-quote-note">Períodos contados a partir da última cotação: {dateLabel(history.quotes.at(-1)!.date)}.</p>}
        <TreasuryFreshness latestDate={release.latestDate} generatedAt={release.generatedAt} today={today} />
        <div className="card treasury-figures">
          <div>
            <span>Preço de venda · {dateLabel(release.latestDate)}</span>
            <b>{bond.price === null ? "sem preço" : formatValue("brl", bond.price)}</b>
          </div>
          <div>
            <span>Taxa de compra</span>
            <b>
              {bond.buyRate === null ? "indisponível" : formatValue("percent", bond.buyRate)}
              {bond.buyRate !== null && " a.a."}
            </b>
          </div>
          <div>
            <span>Taxa de venda</span>
            <b>
              {bond.rate === null ? "indisponível" : formatValue("percent", bond.rate)}
              {bond.rate !== null && " a.a."}
            </b>
          </div>
        </div>
        {bond.price === null && (
          <p className="meta treasury-quote-note">
            Sem preço em {dateLabel(release.latestDate)}. O último preço disponível não é repetido como cotação atual.
            {bond.quoteDate && ` Última cotação deste título: ${dateLabel(bond.quoteDate)}.`}
          </p>
        )}
        <TreasuryQuoteHistory quotes={history.quotes} period={period} />
        <TreasuryFlowHistory flows={history.flows} bondKey={bondKey} period={period} quoteDates={history.quotes.map((quote) => quote.date)} />
        <p className="meta">
          Publicado em {publicationLabel(release.generatedAt)} · <Link href={treasuryBondPath(bond.key)}>Endereço deste título</Link>
        </p>
      </div>
    </UrlState>
  );
}
