"use client";

import type { ReactNode } from "react";
import { PERIODS_BY_SOURCE } from "../domain/curve-history";
import { SOURCE_TEXTS } from "../domain/curve-source-texts";
import { CURVE_SOURCES } from "../domain/rate-curve";
import { DAY_FIELD_IDS } from "./curve-controls";
import { LoadingControls, LoadingDay, LoadingNote, LoadingNumbers, LoadingOptions, LoadingPlot, LoadingText } from "./rate-loading";
import { RateScreen } from "./rate-screen";

/** The source of the approved loading design. The page itself opens on the Tesouro until the snapshot carries B3's futures. */
const OPENING_SOURCE = "di";
/** The sample texts set the size of each bar. Every figure in this file is invented and none is a rate of B3 or of the Tesouro. None of their digits reaches the page. */
const SAMPLE_FIGURES = [
  { name: "Juro de 2 anos", value: "13,60%", changes: "1 dia −14 · 1 mês −51", notes: ["Taxa fixa por ano para emprestar de 18/12/26 até dez/28."] },
  { name: "Juro de 5 anos", value: "13,99%", changes: "1 dia −13 · 1 mês −16", notes: ["Quanto o mercado pede por ano para manter a taxa fixa por cinco anos."] },
  { name: "Juro real de 5 anos", value: "7,85%", changes: "1 dia −13 · 1 mês −16", notes: ["O que sobra por ano acima da inflação (IPCA)."] },
  { name: "Inflação implícita de 5 anos", value: "5,65%", changes: "1 dia −12 · 1 mês −11", notes: ["A inflação que iguala o prefixado ao juro real."] },
  { name: "Inclinação: 5 menos 2 anos", value: "+38 pontos", changes: "1 dia +10 · 1 mês +35", notes: ["Quanto o prazo de 5 anos paga a mais que o de 2."] },
];
const TERMS = ["1 ano", "2 anos", "3 anos", "4 anos", "5 anos", "7 anos", "10 anos"];
const SLOPE_MEANINGS = [
  "O que se espera do Copom nos próximos meses.",
  "A medida mais usada. Negativa quer dizer curva invertida: o prazo longo paga menos que o curto.",
  "O prêmio pedido para emprestar por muito tempo.",
];

/** A card whose title is ready while its contents are bars. */
function LoadingCard({ title, children }: { title: ReactNode; children: ReactNode }) {
  return (
    <section className="card">
      <h2>{title}</h2>
      <div className="loading-content" aria-hidden="true" inert>
        {children}
      </div>
    </section>
  );
}

function LoadingCells({ texts }: { texts: string[] }) {
  return texts.map((text, index) => (
    <td key={index}>
      <LoadingText>{text}</LoadingText>
    </td>
  ));
}

function LoadingHeader({ names }: { names: string[] }) {
  return (
    <thead>
      <tr>
        {names.map((name) => (
          <th key={name}>
            <LoadingText>{name}</LoadingText>
          </th>
        ))}
      </tr>
    </thead>
  );
}

function LoadingTerms() {
  return (
    <LoadingCard title="Taxas por prazo">
      <LoadingNote>% ao ano. Abaixo da taxa, variação em 1 dia em pontos-base.</LoadingNote>
      <table className="grid" id="curve-table" data-mode="three">
        <LoadingHeader names={["Prazo", "Prefixada", "Juro real", "Inflação implícita"]} />
        <tbody>
          {TERMS.map((term) => (
            <tr key={term}>
              {[term, "13,60%", "7,85%", "5,65%"].map((text, index) => (
                <td key={index}>
                  <LoadingText>{text}</LoadingText>
                  <small>
                    <LoadingText>{index ? "−14" : "18/12/28"}</LoadingText>
                  </small>
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </LoadingCard>
  );
}

function LoadingSlopes() {
  return (
    <LoadingCard title="Inclinação da curva">
      <LoadingNote>Taxa longa menos curta. Negativa: curva invertida, com juros menores no prazo longo.</LoadingNote>
      <div id="slopes">
        <table className="grid">
          <LoadingHeader names={["Trecho", "18/12/26", "Há 1 dia", "Há 1 mês", "Há 1 ano", "O que mede"]} />
          <tbody>
            {SLOPE_MEANINGS.map((meaning) => (
              <tr key={meaning}>
                <LoadingCells texts={["5 menos 2 anos", "+38", "+28", "+3", "−12", meaning]} />
              </tr>
            ))}
          </tbody>
        </table>
        <LoadingNote>Valores em pontos-base. Escolha um trecho para acompanhar sua história.</LoadingNote>
      </div>
    </LoadingCard>
  );
}

function LoadingPageControls({ place }: { place: "wide" | "narrow" }) {
  return (
    <div className={`${place}-controls`}>
      <LoadingControls>
        <LoadingOptions label="Fonte" options={CURVE_SOURCES.map((source) => SOURCE_TEXTS[source].name)} />
        <LoadingDay id={DAY_FIELD_IDS[place]} />
        <LoadingOptions label="Vista" options={["Três curvas, um dia", "Uma curva, várias datas"]} />
      </LoadingControls>
    </div>
  );
}

function LoadingHistoriesRow() {
  return (
    <div className="curve-more">
      <LoadingCard title="História de um vencimento">
        <LoadingOptions label="Vencimento" options={["abr/27", "jul/27", "out/27", "jan/28", "jan/29", "jan/30", "jan/31", "jan/32", "jan/33", "jan/35"]} />
        <LoadingOptions label="Período" options={PERIODS_BY_SOURCE[OPENING_SOURCE]} />
        <LoadingNote>Última 13,99% · 18/12/2026 Menor 12,63% Maior 15,90% Variação +13 pontos-base</LoadingNote>
        <LoadingPlot height={260} />
        <LoadingNote>Taxa cotada neste vencimento ao longo do tempo; não é rendimento passado. Dias sem dado deixam um espaço na linha.</LoadingNote>
      </LoadingCard>
      <LoadingCard title="Juros a termo">
        <LoadingNote>O juro embutido de um vencimento ao seguinte, em % ao ano.</LoadingNote>
        <LoadingNote>18/12/26 18/11/26 Selic meta 13,75%</LoadingNote>
        <LoadingPlot height={310} phoneHeight={340} />
        <LoadingNote>Selic meta: 13,75%, decidida em 09/12/2026 (Banco Central). É o objetivo do Copom para a taxa básica.</LoadingNote>
      </LoadingCard>
    </div>
  );
}

/** The page while the server reads the day: the titles are ready, and grey bars stand for everything that depends on the data. */
export function CurveLoading() {
  return (
    <RateScreen
      current="curva"
      source={OPENING_SOURCE}
      closing={<LoadingText>DI futuro: contratos da B3 que fixam o juro até uma data. Taxas de ajuste de 21/12/2026.</LoadingText>}
      reading={
        <LoadingText>
          Em 1 mês, o juro prefixado caiu em todos os vencimentos. O maior movimento foi em jan/28: de 13,99% para 13,48%, queda de 51 pontos-base. O prazo de 5 anos está acima do de 2 anos em 38
          pontos-base.
        </LoadingText>
      }
      loadingMessage="Carregando as taxas"
    >
      <LoadingNumbers figures={SAMPLE_FIGURES} />
      <p className="meta units">
        <LoadingText>Variações em pontos-base: 100 pontos-base equivalem a 1 ponto percentual.</LoadingText>
      </p>
      <LoadingPageControls place="wide" />
      <div id="results">
        <div className="curve-main">
          <LoadingCard title={<LoadingText>Três curvas em 18/12/2026</LoadingText>}>
            <LoadingOptions label="Curvas" options={["Prefixada", "Juro real", "Inflação implícita"]} />
            <LoadingPlot height={460} phoneHeight={370} />
            <LoadingPageControls place="narrow" />
            <LoadingNote>A distância entre a prefixada e o juro real é, quase toda, a inflação implícita.</LoadingNote>
            <LoadingNote>Clique em um ponto para ver a história do vencimento. No teclado, use as setas e Enter.</LoadingNote>
          </LoadingCard>
          <LoadingTerms />
        </div>
        <div className="curve-more slope-layout">
          <LoadingSlopes />
          <LoadingCard title="Histórico da inclinação">
            <LoadingNote>Última +38 pontos-base · 18/12/2026 Menor −125 pontos-base Maior +110 pontos-base</LoadingNote>
            <LoadingPlot height={260} />
            <LoadingNote>curva invertida. Marcas no pé: Copom. ▲ subiu, ▼ caiu, – manteve. A mudança em pontos-base aparece ao apontar a data.</LoadingNote>
          </LoadingCard>
        </div>
        <LoadingHistoriesRow />
      </div>
    </RateScreen>
  );
}
