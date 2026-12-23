"use client";

import type { ReactNode } from "react";
import { COPOM_DISTANCES, COPOM_PERIOD_NAMES } from "../domain/copom-query";
import { CHANCE_HISTORY_NOTE, CHANCE_PLOT_HEIGHT } from "./chance-history-card";
import { CHANCE_NOTES, ChancesFrame } from "./chances-card";
import { COPOM_VIEW_OPTIONS } from "./copom-controls";
import { USUAL_PATH_PLOT } from "./copom-main";
import { EVE_HEADERS } from "./decision-eves-card";
import { HISTORY_PLOT_HEIGHTS } from "./meeting-history-card";
import { DAY_CAPTION, SPLIT_MEDIAN_NOTE } from "./meetings-card";
import { LoadingControls, LoadingDay, LoadingNote, LoadingNumbers, LoadingOptions, LoadingPlot, LoadingText } from "./rate-loading";
import { RateScreen } from "./rate-screen";
import { PATH_NOTES, SelicPathFrame } from "./selic-path-card";

/** The sample texts set the size of each bar. Every rate, chance and count in this file is invented, and none comes from B3 or from the Focus survey. None of their digits reaches the page. */
const SAMPLE_FIGURES = [
  { name: "Selic hoje", value: "10,00%", notes: ["1 semana 0 · 1 mês 0", "Decidida em 09/12/2026."] },
  { name: "Próxima reunião", value: "27/01/2027", notes: ["Em 37 dias.", "Data do calendário do Banco Central."] },
  { name: "Decisão mais provável", value: "Manter", notes: ["88,8% de chance pelas opções.", "1 semana +1,1 · 1 mês +22,2 pontos percentuais"] },
  { name: "Focus · fim de 2027", value: "10,25%", notes: ["1 semana −50 · 1 mês −50", "Mediana da Selic após a última reunião do ano."] },
  { name: "DI (estimativa) · fim de 2027", value: "11,11%", notes: ["1 semana −1 · 1 mês −222", "Selic estimada nos contratos, com prêmio de risco."] },
];
const SAMPLE_MEETING = "27/01/2027";
const MEETING_ROWS = 16;
const SHOWN_MEETINGS = 3;
const SAMPLE_DECISIONS = ["Cortar 0,50", "Cortar 0,25", "Manter", "Subir 0,25", "Subir 0,50", "Subir 0,75", "Outras decisões"];
const EVE_ROWS = 8;
const SAMPLE_CALCULATIONS = [
  "Focus: última pesquisa publicada até o dia escolhido. A faixa mostra respostas extremas, não um intervalo de confiança.",
  "Selic decidida: a meta passa a valer no dia seguinte à reunião. As previsões começam no dia escolhido.",
  "DI: ajuste dos contratos com ao menos 10 mil contratos negociados. Mantém a taxa até a próxima reunião e suaviza os saltos seguintes.",
  "Opções: preços originais da B3 por decisão, com a soma publicada. O aviso de negócio é calculado por reunião e por dia.",
  "Comparações usam o último pregão até a data pedida, sempre com a data exata. Uma linha sem dado não impede as demais.",
  "Focus: 17/11/2025 a 18/12/2026. B3: 123 pregões, de 19/12/2025 a 21/12/2026.",
];

/** A table that keeps its place and is told to nobody. */
function HiddenTable({ id, className, children }: { id?: string; className?: string; children: ReactNode }) {
  return (
    <table id={id} className={`loading-content ${className ?? ""}`.trim()} aria-hidden="true" inert>
      {children}
    </table>
  );
}

function LoadingRow({ texts, classes = [], isHeader = false }: { texts: string[]; classes?: string[]; isHeader?: boolean }) {
  const Cell = isHeader ? "th" : "td";
  return (
    <tr>
      {texts.map((text, index) => (
        <Cell key={index} className={classes[index]}>
          <LoadingText>{text}</LoadingText>
        </Cell>
      ))}
    </tr>
  );
}

/** The columns that a narrow screen leaves out. */
const MEETING_CLASSES = ["", "desktop-cell", "", "desktop-cell", "", "desktop-cell"];

function LoadingMeetings() {
  return (
    <section className="card" id="meeting-card">
      <h2>Reunião por reunião</h2>
      <LoadingNote>{DAY_CAPTION}</LoadingNote>
      <HiddenTable id="meeting-table" className="grid copom-grid">
        <thead>
          <LoadingRow isHeader texts={["Reunião", "Decisão", "Focus", "Faixa", "DI (estimativa)", "DI − Focus"]} classes={MEETING_CLASSES} />
        </thead>
        <tbody>
          {Array.from({ length: MEETING_ROWS }, (_, index) => (
            <LoadingRow key={index} texts={[SAMPLE_MEETING, "Cortar 0,25", "10,00", "10,00 a 11,00", "11,11", "+99"]} classes={MEETING_CLASSES} />
          ))}
        </tbody>
      </HiddenTable>
      <LoadingNote>{SPLIT_MEDIAN_NOTE}</LoadingNote>
      <LoadingNote>Em 2028, sem data de reunião divulgada: o DI fica sem dado. A ordem das reuniões do Focus não indica uma data.</LoadingNote>
    </section>
  );
}

function LoadingChances() {
  return (
    <ChancesFrame
      notes={CHANCE_NOTES.map((note) => (
        <LoadingText key={note}>{note}</LoadingText>
      ))}
    >
      {Array.from({ length: SHOWN_MEETINGS }, (_, index) => (
        <section className="chance-card" key={index}>
          <h3>
            <LoadingText>{SAMPLE_MEETING}</LoadingText>
          </h3>
          <HiddenTable>
            <thead>
              <LoadingRow isHeader texts={["Decisão", "21/12/26", "19/11/26"]} />
            </thead>
            <tbody>
              {SAMPLE_DECISIONS.map((decision) => (
                <tr key={decision}>
                  <td>
                    <LoadingText>{decision}</LoadingText>
                    <span className="loading-chance" />
                  </td>
                  <td>
                    <LoadingText>88,8%</LoadingText>
                  </td>
                  <td>
                    <LoadingText>22,2%</LoadingText>
                  </td>
                </tr>
              ))}
            </tbody>
          </HiddenTable>
          <LoadingNote>Sem negócio em 21/12/26. Soma 99,9%.</LoadingNote>
          <LoadingNote>Comparação: 123.456 contratos em 19/11/26. Soma 99,9%.</LoadingNote>
        </section>
      ))}
    </ChancesFrame>
  );
}

function LoadingChanceHistory() {
  return (
    <section className="card">
      <div className="copom-heading">
        <h2>
          <LoadingText>Como a chance mudou · 27/01/2027</LoadingText>
        </h2>
        <LoadingControls>
          <LoadingOptions label="" options={[SAMPLE_MEETING, "17/03/2027", "28/04/2027"]} />
        </LoadingControls>
      </div>
      <LoadingNote>{CHANCE_HISTORY_NOTE}</LoadingNote>
      <LoadingNote>Cortar Manter Subir</LoadingNote>
      <LoadingPlot height={CHANCE_PLOT_HEIGHT} />
    </section>
  );
}

function LoadingMeetingHistories() {
  return (
    <div className="copom-more">
      <section className="card">
        <h2>História de uma reunião</h2>
        <LoadingControls>
          <LoadingOptions label="Reunião" options={COPOM_PERIOD_NAMES} />
        </LoadingControls>
        <LoadingNote>Focus: Última 10,25% · 18/12/2026 Menor 10,00% Maior 11,00% Variação +100 pontos-base</LoadingNote>
        <LoadingNote>Focus DI (estimativa) Faixa do Focus</LoadingNote>
        <LoadingNote>08/12/2027. Faixa: menor e maior resposta do Focus. DI começa no primeiro pregão disponível; dias sem liquidez deixam espaços.</LoadingNote>
        <LoadingPlot height={HISTORY_PLOT_HEIGHTS.wide} phoneHeight={HISTORY_PLOT_HEIGHTS.stacked} />
        <LoadingNote>Marcas no pé: Copom. Mudança da Selic em pontos-base.</LoadingNote>
      </section>
      <section className="card">
        <h2>Véspera de cada decisão</h2>
        <LoadingNote>A mediana do Focus coincidiu com a Selic decidida em 7 das 8 reuniões disponíveis até o dia escolhido.</LoadingNote>
        <HiddenTable id="past-table" className="grid copom-grid">
          <thead>
            <LoadingRow isHeader texts={EVE_HEADERS} />
          </thead>
          <tbody>
            {Array.from({ length: EVE_ROWS }, (_, index) => (
              <LoadingRow key={index} texts={["09/12/26", "Cortou 0,25", "10,00", "10,00", "88,8%"]} />
            ))}
          </tbody>
        </HiddenTable>
        <LoadingNote>Focus e opções: último dia com dado antes de cada decisão.</LoadingNote>
      </section>
    </div>
  );
}

function LoadingCalculations() {
  return (
    <section className="card calculation">
      <h2>Como calculamos</h2>
      <div className="calculation-columns">
        {SAMPLE_CALCULATIONS.map((note) => (
          <p key={note}>
            <LoadingText>{note}</LoadingText>
          </p>
        ))}
      </div>
    </section>
  );
}

function LoadingPath() {
  return (
    <SelicPathFrame notes={[<LoadingText key="above">{PATH_NOTES[0]}</LoadingText>, <LoadingText key="below">{PATH_NOTES[1]}</LoadingText>]}>
      <LoadingControls>
        <LoadingOptions label="" options={["Selic decidida", "Focus", "Faixa do Focus", "DI (estimativa)"]} />
      </LoadingControls>
      <LoadingPlot height={USUAL_PATH_PLOT} phoneHeight={440} />
    </SelicPathFrame>
  );
}

/** The page while the server reads the day: the titles are ready, and grey bars stand for everything that depends on the data. */
export function CopomLoading() {
  return (
    <RateScreen
      current="copom"
      closing={<LoadingText>Focus de 18/12/2026: pesquisa do Banco Central com o mercado. DI futuro e opções da B3 de 21/12/2026.</LoadingText>}
      reading={
        <LoadingText>
          Para a reunião de 27 de janeiro de 2027, as opções dão 88,8% de chance de manter a Selic em 10,00%. O Focus espera o próximo corte em agosto de 2027 e 10,25% no fim daquele ano; há 1 mês,
          esperava 10,50%. O DI embute 11,11% (estimativa) para a mesma reunião de dezembro, 99 pontos-base acima do Focus.
        </LoadingText>
      }
      loadingMessage="Carregando as previsões"
    >
      <LoadingNumbers figures={SAMPLE_FIGURES} />
      <p className="meta units">
        <LoadingText>Copom: comitê do Banco Central que decide a Selic, a taxa básica. Taxas em % ao ano; 1 ponto-base é 0,01 ponto percentual.</LoadingText>
      </p>
      <div id="copom-results">
        <div className="copom-main">
          <div className="path-area card">
            <LoadingControls id="copom-controls">
              <LoadingDay />
              <LoadingOptions id="copom-views" label="Vista" options={COPOM_VIEW_OPTIONS.map(([, name]) => name)} />
              <LoadingOptions label="Comparar chances com" options={COPOM_DISTANCES.map(([, name]) => name)} />
            </LoadingControls>
            <LoadingPath />
          </div>
          <LoadingMeetings />
        </div>
        <LoadingChances />
        <LoadingChanceHistory />
        <LoadingMeetingHistories />
        <LoadingCalculations />
      </div>
    </RateScreen>
  );
}
