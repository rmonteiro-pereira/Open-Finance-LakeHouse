"use client";

import { COMPARISON_DISTANCES } from "../domain/rate-page-query";
import { BOND_PERIODS } from "../domain/treasury-bond-history";
import { BOND_TYPES, BOND_TYPE_NAMES } from "../domain/treasury-bonds";
import {
  CHOSEN_ROW,
  LIST_COLUMNS,
  OPENING_BONDS,
  PLAIN_BOND,
  PRICE_SUMMARY,
  RATE_SUMMARY,
  SAMPLE_CALCULATIONS,
  SAMPLE_FIGURES,
  WIDEST_OPTION,
  type SampleGroup,
  type SampleRows,
} from "./bonds-loading-samples";
import { CalculationNotes } from "./calculation-notes";
import { DecisionKey } from "./chart";
import { HistorySummary } from "./history-summary";
import { LoadingButtons, LoadingControls, LoadingDay, LoadingNote, LoadingNumbers, LoadingOptions, LoadingPlot, LoadingSelect, LoadingText } from "./rate-loading";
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
            <LoadingText>18/11/2026</LoadingText>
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
          <LoadingText>{text}</LoadingText>
        </span>
      ))}
    </div>
  );
}

function LoadingRateRow({ name, isChosen }: { name: string; isChosen: boolean }) {
  return (
    <tr data-selected={isChosen || undefined}>
      <td>
        <LoadingButtons names={[name]} />
        <small>
          <LoadingText>01/01/2031</LoadingText>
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

function LoadingRateTable() {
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
        {OPENING_BONDS.map((name, index) => (
          <LoadingRateRow key={index} name={name} isChosen={index === CHOSEN_ROW} />
        ))}
      </tbody>
    </table>
  );
}

/** The chart by maturity ends with the table beside it. Above the table it has its own height. */
function LoadingMarket() {
  return (
    <div className="title-market">
      <section className="card" id="maturity-card">
        <LoadingHeading>Taxa por vencimento</LoadingHeading>
        <LoadingMaturityKey />
        <LoadingPlot height={320} fillsCard />
        <LoadingNote>Taxas de venda em % ao ano. Escolha um ponto ou uma linha da tabela.</LoadingNote>
      </section>
      <section className="card" id="title-table-card">
        <LoadingHeading>Quanto paga cada título</LoadingHeading>
        <div id="title-table">
          <LoadingRateTable />
        </div>
      </section>
    </div>
  );
}

function LoadingSheet() {
  return (
    <section id="bond-sheet">
      <LoadingHeading id="bond-name">{PLAIN_BOND}</LoadingHeading>
      <div id="bond-numbers">
        <LoadingNumbers figures={SAMPLE_FIGURES} />
      </div>
      <LoadingLine id="bond-link">{`Vendas e recompras de ${PLAIN_BOND} na página do título`}</LoadingLine>
    </section>
  );
}

function LoadingHistoryControls() {
  return (
    <LoadingControls id="history-controls">
      <LoadingOptions id="periods" label="Período" options={Object.keys(BOND_PERIODS)} />
      <div className="control" id="history-comparison">
        <div>
          <LoadingText>Comparar com outro título</LoadingText>
        </div>
        <LoadingSelect id="add-bond" options={[WIDEST_OPTION]} />
        <LoadingButtons names={["Adicionar"]} />
        <span className="meta" id="limit">
          <LoadingText>Até quatro títulos do mesmo tipo.</LoadingText>
        </span>
      </div>
    </LoadingControls>
  );
}

/** The loaded chart marks the decisions with signs on a phone. The style sheet reads that from the drawing before the key, so a drawing that is never shown says it here. */
function LoadingDecisionKey() {
  return (
    <>
      <div className="plot" hidden>
        <div data-size="phone">
          <svg data-decision-text="signs" />
        </div>
      </div>
      <DecisionKey Text={LoadingText} />
    </>
  );
}

function LoadingHistories() {
  return (
    <div className="title-histories">
      <section className="card">
        <LoadingHeading>História da taxa</LoadingHeading>
        <HistorySummary id="rate-summary" items={RATE_SUMMARY} emptyText="" Text={LoadingText} />
        <LoadingLine id="history-reason">Taxas de venda dos títulos escolhidos, no mesmo período.</LoadingLine>
        <LoadingPlot height={340} />
        <LoadingNote>Taxa de venda em % ao ano cotada em cada dia; não é rendimento passado. Espaços na linha são dias sem cotação.</LoadingNote>
        <LoadingDecisionKey />
      </section>
      {/* The two cards end together, because the chart of prices takes the rest of the height. */}
      <section className="card" style={{ alignSelf: "stretch" }}>
        <LoadingHeading>História do preço</LoadingHeading>
        <HistorySummary id="price-summary" items={PRICE_SUMMARY} emptyText="" Text={LoadingText} />
        <LoadingLine id="price-reason">Preço de venda de uma unidade do título principal, em reais.</LoadingLine>
        <LoadingPlot height={340} fillsCard />
        <LoadingLine id="price-note">Quando a taxa sobe, o preço cai. O gráfico acompanha apenas o preço cotado.</LoadingLine>
      </section>
    </div>
  );
}

function LoadingBondRow({ name, code, isChosen, isUnquoted }: Omit<SampleRows, "count">) {
  return (
    <tr data-selected={isChosen || undefined}>
      <td>
        {/* The styles place the name of a bond by its link, which leads nowhere here. */}
        <a>
          <LoadingText>{name}</LoadingText>
          {code && (
            <span className="bond-code">
              <LoadingText>{` · ${code}`}</LoadingText>
            </span>
          )}
        </a>
        <small>
          <LoadingText>01/01/2031</LoadingText>
        </small>
      </td>
      {isUnquoted ? (
        <td colSpan={3}>
          <LoadingText>sem cotação</LoadingText>
        </td>
      ) : (
        ["10,00%", "10,11%", "500,00"].map((value) => (
          <td key={value}>
            <LoadingText>{value}</LoadingText>
          </td>
        ))
      )}
    </tr>
  );
}

function LoadingGroup({ type, rows }: SampleGroup) {
  return (
    <section>
      <h3>
        <LoadingText>{type}</LoadingText>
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
        <tbody>{rows.flatMap(({ count, ...row }, kind) => Array.from({ length: count }, (_, index) => <LoadingBondRow key={`${kind}-${index}`} {...row} />))}</tbody>
      </table>
    </section>
  );
}

function LoadingList() {
  return (
    <section className="card">
      <LoadingHeading>Todos os títulos do dia · 59</LoadingHeading>
      <LoadingNote>O nome abre a página do título.</LoadingNote>
      <div id="all-bonds">
        {LIST_COLUMNS.map((groups, index) => (
          <div key={index}>
            {groups.map((group) => (
              <LoadingGroup key={group.type} {...group} />
            ))}
          </div>
        ))}
      </div>
      <LoadingNote>Tesouro Reserva 2036: o Tesouro publica as vendas, mas não a taxa nem o preço.</LoadingNote>
    </section>
  );
}

/** The page while the server reads the day: grey bars in the place of every text and chart, and no number. */
export function BondsLoading() {
  return (
    <RateScreen
      current="titulos"
      closing={<LoadingText>Tesouro Direto: taxas e preços dos títulos públicos em 18/12/2026.</LoadingText>}
      reading={
        <LoadingText>
          Em 1 mês, a taxa caiu em 10 dos 11 títulos prefixados e subiu em 1. A maior queda foi no Prefixado com juros semestrais 2029: de 11,11% para 10,00%, 111 pontos-base.
        </LoadingText>
      }
      loadingMessage="Carregando os títulos"
    >
      <LoadingBondsControls />
      <div id="title-results" className="loading-content" aria-hidden="true" inert>
        <LoadingMarket />
        <LoadingSheet />
        <LoadingHistoryControls />
        <LoadingHistories />
        <LoadingList />
        <CalculationNotes notes={SAMPLE_CALCULATIONS} Text={LoadingText} Title={LoadingText} />
      </div>
    </RateScreen>
  );
}
