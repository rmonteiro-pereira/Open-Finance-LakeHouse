"use client";

import { todayInUtc } from "../domain/loading-day";
import { dateLabel } from "../domain/numbers";
import { COMPARISON_DISTANCES } from "../domain/rate-page-query";
import { BOND_PERIODS } from "../domain/treasury-bond-history";
import { BOND_TYPES, BOND_TYPE_NAMES } from "../domain/treasury-bonds";
import type { BondGroup, DayBond, ListedBond } from "../domain/treasury-day";
import { PRICE_PLOT_HEIGHT, RATE_PLOT_HEIGHT, STACKED_MATURITY_PLOT_HEIGHT } from "./bond-card-heights";
import { PRICE_SUMMARY, RATE_SUMMARY, sampleDay, sampleFigures, sampleReading, SAMPLE_NOTES, type SampleDay } from "./bonds-loading-samples";
import { CalculationNotes } from "./calculation-notes";
import { HistorySummary } from "./history-summary";
import { LoadingButtons, LoadingControls, LoadingDay, LoadingDecisionKey, LoadingNote, LoadingNumbers, LoadingOptions, LoadingPlot, LoadingSelect, LoadingText } from "./rate-loading";
import { RateScreen } from "./rate-screen";

/** Every text of this page is a bar while it loads, the titles too. */
function LoadingHeading({ id, children }: { id?: string; children: string }) {
  return (
    <h2 id={id}>
      <LoadingText>{children}</LoadingText>
    </h2>
  );
}

/** A small line that the styles of the page know by its id. */
function LoadingLine({ id, children }: { id: string; children: string }) {
  return (
    <p className="meta" id={id}>
      <LoadingText>{children}</LoadingText>
    </p>
  );
}

function PriceHeader() {
  return (
    <th>
      <LoadingText>Preço de venda </LoadingText>
      <br />
      <LoadingText>R$</LoadingText>
    </th>
  );
}

function LoadingBondsControls() {
  return (
    <>
      <LoadingControls id="title-controls">
        <LoadingOptions id="types" label="Tipo" options={BOND_TYPES.map((type) => BOND_TYPE_NAMES[type])} />
        <LoadingDay />
        <div className="control" id="compare-control">
          <span>
            <LoadingText>Comparar com</LoadingText>
          </span>
          <div className="options" id="comparisons">
            <LoadingButtons names={COMPARISON_DISTANCES.map(([, name]) => name)} />
          </div>
          <span id="comparison-date">
            <LoadingText digits="tabular">18/11/2026</LoadingText>
          </span>
        </div>
      </LoadingControls>
      <LoadingLine id="type-note">Prefixado: taxa anual fixada na compra. Só comparamos taxas do mesmo tipo.</LoadingLine>
    </>
  );
}

/** The marks of the key keep their room and stay hidden, because only texts and charts have bars. */
function LoadingMaturityKey() {
  return (
    <div id="maturity-key" className="meta maturity-key">
      {["Paga no vencimento", "Juros semestrais", "18/11/2026"].map((text) => (
        <span key={text}>
          <svg width="20" height="20" />
          <LoadingText digits="proportional">{text}</LoadingText>
        </span>
      ))}
    </div>
  );
}

function LoadingRateRow({ bond, isChosen }: { bond: DayBond; isChosen: boolean }) {
  return (
    <tr data-selected={isChosen || undefined}>
      <td>
        <LoadingButtons names={[bond.name]} digits="ofTrueText" />
        <small>
          <LoadingText digits="ofTrueText">{dateLabel(bond.maturity)}</LoadingText>
        </small>
      </td>
      <td>
        <LoadingText>10,00%</LoadingText>
      </td>
      <td>
        <LoadingText>10,11%</LoadingText>
        <small>
          <LoadingText>−111</LoadingText>
        </small>
      </td>
      <td>
        <LoadingText>500,00</LoadingText>
      </td>
    </tr>
  );
}

function LoadingRateTable({ bonds, chosenKey }: { bonds: DayBond[]; chosenKey?: string }) {
  return (
    <table className="title-grid grid">
      <caption>
        <LoadingText>Taxas em % ao ano. Variação da venda em pontos-base.</LoadingText>
      </caption>
      <thead>
        <tr>
          <th>
            <LoadingText>Título / vencimento</LoadingText>
          </th>
          <th>
            <LoadingText>Compra</LoadingText>
          </th>
          <th>
            <LoadingText>Venda</LoadingText>
            <small>
              <LoadingText>Variação</LoadingText>
            </small>
          </th>
          <PriceHeader />
        </tr>
      </thead>
      <tbody>
        {bonds.map((bond) => (
          <LoadingRateRow key={bond.key} bond={bond} isChosen={bond.key === chosenKey} />
        ))}
      </tbody>
    </table>
  );
}

/** The chart by maturity ends with the table beside it. Above the table it has its own height. */
function LoadingMarket({ bonds, chosenKey }: { bonds: DayBond[]; chosenKey?: string }) {
  return (
    <div className="title-market">
      <section className="card" id="maturity-card">
        <LoadingHeading>Taxa por vencimento</LoadingHeading>
        <LoadingMaturityKey />
        <LoadingPlot height={STACKED_MATURITY_PLOT_HEIGHT} fillsCard />
        <LoadingNote>Taxas de venda em % ao ano. Escolha um ponto ou uma linha da tabela.</LoadingNote>
      </section>
      <section className="card" id="title-table-card">
        <LoadingHeading>Quanto paga cada título</LoadingHeading>
        <div id="title-table">
          <LoadingRateTable bonds={bonds} chosenKey={chosenKey} />
        </div>
      </section>
    </div>
  );
}

function LoadingSheet({ bond }: { bond: DayBond }) {
  return (
    <section id="bond-sheet">
      <LoadingHeading id="bond-name">{bond.name}</LoadingHeading>
      <div id="bond-numbers">
        <LoadingNumbers figures={sampleFigures(bond)} />
      </div>
      <LoadingLine id="bond-link">{`Vendas e recompras de ${bond.name} na página do título`}</LoadingLine>
    </section>
  );
}

function LoadingHistoryControls({ choices }: { choices: DayBond[] }) {
  return (
    <LoadingControls id="history-controls">
      <LoadingOptions id="periods" label="Período" options={Object.keys(BOND_PERIODS)} />
      <div className="control" id="history-comparison">
        <div>
          <LoadingText>Comparar com outro título</LoadingText>
        </div>
        <LoadingSelect id="add-bond" options={choices.map(({ name }) => name)} areTrueNames />
        <LoadingButtons names={["Adicionar"]} />
        <span className="meta" id="limit">
          <LoadingText>Até quatro títulos do mesmo tipo.</LoadingText>
        </span>
      </div>
    </LoadingControls>
  );
}

function LoadingHistories() {
  return (
    <div className="title-histories">
      <section className="card">
        <LoadingHeading>História da taxa</LoadingHeading>
        <HistorySummary id="rate-summary" items={RATE_SUMMARY} emptyText="" Text={LoadingText} />
        <LoadingLine id="history-reason">Taxas de venda dos títulos escolhidos, no mesmo período.</LoadingLine>
        <LoadingPlot height={RATE_PLOT_HEIGHT} />
        <LoadingNote>Taxa de venda em % ao ano cotada em cada dia; não é rendimento passado. Espaços na linha são dias sem cotação.</LoadingNote>
        <LoadingDecisionKey />
      </section>
      {/* The two cards end together, because the chart of prices takes the rest of the height. */}
      <section className="card" style={{ alignSelf: "stretch" }}>
        <LoadingHeading>História do preço</LoadingHeading>
        <HistorySummary id="price-summary" items={PRICE_SUMMARY} emptyText="" Text={LoadingText} />
        <LoadingLine id="price-reason">Preço de venda de uma unidade do título principal, em reais.</LoadingLine>
        <LoadingPlot height={PRICE_PLOT_HEIGHT} fillsCard />
        <LoadingLine id="price-note">Quando a taxa sobe, o preço cai. O gráfico acompanha apenas o preço cotado.</LoadingLine>
      </section>
    </div>
  );
}

function LoadingBondRow({ bond, isChosen }: { bond: ListedBond; isChosen: boolean }) {
  return (
    <tr data-selected={isChosen || undefined}>
      <td>
        {/* The styles place the name of a bond by its link, which leads nowhere here. */}
        <a>
          <LoadingText digits="ofTrueText">{bond.name}</LoadingText>
          {bond.code && (
            <span className="bond-code">
              <LoadingText>{` · ${bond.code}`}</LoadingText>
            </span>
          )}
        </a>
        <small>
          <LoadingText digits="ofTrueText">{dateLabel(bond.maturity)}</LoadingText>
        </small>
      </td>
      {bond.isQuoted ? (
        ["10,00%", "10,11%", "500,00"].map((value) => (
          <td key={value}>
            <LoadingText>{value}</LoadingText>
          </td>
        ))
      ) : (
        <td colSpan={3}>
          <LoadingText>sem cotação</LoadingText>
        </td>
      )}
    </tr>
  );
}

function LoadingGroup({ group, chosenKey }: { group: BondGroup; chosenKey?: string }) {
  return (
    <section>
      <h3>
        <LoadingText>{group.name}</LoadingText>
      </h3>
      <table className="title-grid contracts complete">
        <thead>
          <tr>
            <th>
              <LoadingText>Título</LoadingText>
              <br />
              <LoadingText>data</LoadingText>
            </th>
            <th>
              <LoadingText>Compra</LoadingText>
            </th>
            <th>
              <LoadingText>Venda</LoadingText>
            </th>
            <PriceHeader />
          </tr>
        </thead>
        <tbody>
          {group.bonds.map((bond) => (
            <LoadingBondRow key={bond.key} bond={bond} isChosen={bond.key === chosenKey} />
          ))}
        </tbody>
      </table>
    </section>
  );
}

function LoadingList({ columns, count, unquoted, chosen }: SampleDay) {
  return (
    <section className="card">
      <LoadingHeading>{`Todos os títulos do dia · ${count}`}</LoadingHeading>
      <LoadingNote>O nome abre a página do título.</LoadingNote>
      <div id="all-bonds">
        {columns.map((groups, index) => (
          <div key={index}>
            {groups.map((group) => (
              <LoadingGroup key={group.type} group={group} chosenKey={chosen?.key} />
            ))}
          </div>
        ))}
      </div>
      {unquoted.map(({ key, name }) => (
        <LoadingNote key={key} digits="proportional">{`${name}: o Tesouro publica as vendas, mas não a taxa nem o preço.`}</LoadingNote>
      ))}
    </section>
  );
}

/**
 * The page while the server reads the day: grey bars in the place of every text and chart, and no number.
 * `today` decides which bonds have matured. Without it the page takes the date when it is drawn: by the server for a page that opens, by the browser for a click on a link.
 * The build does not draw it, so no date is frozen: the layout of the site waits for a request before it draws any page. React puts the loaded page in place of the server's bars without drawing them again.
 * Only `state=loading` draws the page in both places, at almost the same time.
 */
export function BondsLoading({ today = todayInUtc() }: { today?: string }) {
  const sample = sampleDay(today);
  const { opening, chosen } = sample;
  return (
    <RateScreen
      current="titulos"
      closing={<LoadingText>Tesouro Direto: taxas e preços dos títulos públicos em 18/12/2026.</LoadingText>}
      reading={<LoadingText digits="tabular">{sampleReading(opening.length)}</LoadingText>}
      loadingMessage="Carregando os títulos"
    >
      <LoadingBondsControls />
      <div id="title-results" className="loading-content" aria-hidden="true" inert>
        <LoadingMarket bonds={opening} chosenKey={chosen?.key} />
        {chosen && <LoadingSheet bond={chosen} />}
        <LoadingHistoryControls choices={opening.filter((bond) => bond !== chosen)} />
        <LoadingHistories />
        <LoadingList {...sample} />
        <CalculationNotes notes={SAMPLE_NOTES} Text={LoadingText} Title={LoadingText} />
      </div>
    </RateScreen>
  );
}
