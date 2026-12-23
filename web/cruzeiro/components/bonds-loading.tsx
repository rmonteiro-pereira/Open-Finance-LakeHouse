"use client";

import { BOND_TYPES, BOND_TYPE_NAMES } from "../domain/treasury-bonds";
import { BOND_PERIODS } from "../domain/treasury-bond-history";
import { COMPARISON_DISTANCES } from "../domain/treasury-changes";
import { LoadingControls, LoadingDay, LoadingNumbers, LoadingOptions, LoadingPlot, LoadingText } from "./rate-loading";
import { RateScreen } from "./rate-screen";

/** The sample texts set the size of each bar. None of their digits reaches the page. */
const SAMPLE_BOND = "Prefixado com juros semestrais 2031";
const SAMPLE_FIGURES = [
  { name: "Taxa de compra", value: "14,01%", notes: ["Para quem compra e leva até o vencimento."] },
  { name: "Taxa de venda", value: "14,13%", notes: ["Para quem vende antes do vencimento. 12 pontos-base acima da taxa de compra."] },
  { name: "Preço de venda", value: "R$\u00a0516,14", notes: ["Uma unidade na venda antecipada."] },
  { name: "Vencimento", value: "01/01/2032", notes: ["5,0 anos · 1.261 dias úteis até esta data."] },
  { name: "Juros no caminho", value: "Nenhum", notes: ["Paga tudo de uma vez, no vencimento."] },
];
/** Bonds of the type that the page opens with. */
const OPENING_ROWS = 11;
/** Bonds of each type in the two columns of the full list. */
const LIST_COLUMNS = [
  [11, 15, 5],
  [19, 8, 1],
];

/** A table with the row heights of the loaded one. */
function LoadingTable({ rows, isComplete }: { rows: number; isComplete: boolean }) {
  return (
    <table className={isComplete ? "title-grid contracts complete" : "title-grid grid"}>
      <thead>
        <tr>
          {["Título / vencimento", "Compra", "Venda", "Preço de venda R$"].map((name) => (
            <th key={name}>
              <LoadingText>{name}</LoadingText>
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {Array.from({ length: rows }, (_, index) => (
          <tr key={index}>
            <td>
              <LoadingText>{SAMPLE_BOND}</LoadingText>
              <small>
                <LoadingText>01/01/2031</LoadingText>
              </small>
            </td>
            <td>
              <LoadingText>13,87%</LoadingText>
            </td>
            <td>
              <LoadingText>13,99%</LoadingText>
              {!isComplete && (
                <small>
                  <LoadingText>−132</LoadingText>
                </small>
              )}
            </td>
            <td>
              <LoadingText>934,11</LoadingText>
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function LoadingHeading({ children }: { children: string }) {
  return (
    <h2>
      <LoadingText>{children}</LoadingText>
    </h2>
  );
}

function LoadingNote({ children }: { children: string }) {
  return (
    <p className="meta">
      <LoadingText>{children}</LoadingText>
    </p>
  );
}

function LoadingHistories() {
  return (
    <div className="title-histories">
      {["História da taxa", "História do preço"].map((title) => (
        <section className="card" key={title}>
          <LoadingHeading>{title}</LoadingHeading>
          <LoadingNote>Última 14,13% Menor 12,63% Maior 15,90% Variação +13 pontos-base</LoadingNote>
          <LoadingNote>Taxas de venda dos títulos escolhidos, no mesmo período.</LoadingNote>
          <LoadingPlot height={340} />
          <LoadingNote>Quando a taxa sobe, o preço cai. O gráfico acompanha apenas o preço cotado.</LoadingNote>
        </section>
      ))}
    </div>
  );
}

function LoadingList() {
  return (
    <section className="card">
      <LoadingHeading>Todos os títulos do dia</LoadingHeading>
      <LoadingNote>O nome abre a página do título.</LoadingNote>
      <div id="all-bonds">
        {LIST_COLUMNS.map((groups, index) => (
          <div key={index}>
            {groups.map((rows) => (
              <section key={rows}>
                <LoadingTable rows={rows} isComplete />
              </section>
            ))}
          </div>
        ))}
      </div>
    </section>
  );
}

/** The page while the server reads the day: grey bars in the place of every text, and no number. */
export function BondsLoading() {
  return (
    <RateScreen
      current="titulos"
      closing={<LoadingText>Tesouro Direto: taxas e preços dos títulos públicos em 18/12/2026.</LoadingText>}
      reading={
        <LoadingText>
          Em 1 mês, a taxa caiu em 10 dos 11 títulos prefixados e subiu em 1. A maior queda foi no Prefixado com juros semestrais 2029: de 14,96% para 13,60%, 136 pontos-base.
        </LoadingText>
      }
      loadingMessage="Carregando os títulos"
    >
      <LoadingControls id="title-controls">
        <LoadingOptions label="Tipo" options={BOND_TYPES.map((type) => BOND_TYPE_NAMES[type])} />
        <LoadingDay />
        <LoadingOptions label="Comparar com" options={COMPARISON_DISTANCES.map(([, name]) => name)} />
      </LoadingControls>
      <LoadingNote>Prefixado: taxa anual fixada na compra. Só comparamos taxas do mesmo tipo.</LoadingNote>
      <div id="title-results" className="loading-content" aria-hidden="true" inert>
        <div className="title-market">
          <section className="card" id="maturity-card">
            <LoadingHeading>Taxa por vencimento</LoadingHeading>
            <LoadingPlot height={620} phoneHeight={320} />
            <LoadingNote>Taxas de venda em % ao ano. Escolha um ponto ou uma linha da tabela.</LoadingNote>
          </section>
          <section className="card" id="title-table-card">
            <LoadingHeading>Quanto paga cada título</LoadingHeading>
            <LoadingTable rows={OPENING_ROWS} isComplete={false} />
          </section>
        </div>
        <section id="bond-sheet">
          <LoadingHeading>Prefixado 2032</LoadingHeading>
          <div id="bond-numbers">
            <LoadingNumbers figures={SAMPLE_FIGURES} />
          </div>
        </section>
        <LoadingControls id="history-controls">
          <LoadingOptions label="Período" options={Object.keys(BOND_PERIODS)} />
        </LoadingControls>
        <LoadingHistories />
        <LoadingList />
      </div>
    </RateScreen>
  );
}
