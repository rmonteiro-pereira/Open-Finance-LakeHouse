"use client";

import { Fragment, type ReactNode } from "react";
import type { CopomDay } from "../domain/copom-day";
import { copomNotes } from "../domain/copom-notes";
import { COPOM_DISTANCES, COPOM_PERIOD_NAMES } from "../domain/copom-query";
import { evesNote, evesSummary, type DecisionEve } from "../domain/decision-eves";
import type { DayMeetingRow } from "../domain/meetings-table";
import type { SummaryItem } from "../domain/rate-history";
import { CalculationNotes } from "./calculation-notes";
import { CHANCE_HISTORY_NOTE, CHANCE_LEGEND, CHANCE_PLOT_HEIGHT } from "./chance-history-card";
import { CHANCE_NOTES, ChanceKeySample, ChancesFrame } from "./chances-card";
import { COPOM_VIEW_OPTIONS } from "./copom-controls";
import { LEAST_PATH_PLOT, TEXTS_AROUND_PLOT, USUAL_PATH_PLOT } from "./copom-main";
import { EVE_HEADERS, EveRow } from "./decision-eves-card";
import { HistorySummary } from "./history-summary";
import { LineLegend } from "./line-legend";
import { HISTORY_PLOT_HEIGHTS, MEETING_LEGEND } from "./meeting-history-card";
import { DAY_CAPTION, DayHeader, DayRow, SPLIT_MEDIAN_NOTE } from "./meetings-card";
import {
  LoadingBlock,
  LoadingButtons,
  LoadingChips,
  LoadingControls,
  LoadingDay,
  LoadingDecisionKey,
  LoadingHeader,
  LoadingNote,
  LoadingNumbers,
  LoadingOptions,
  LoadingPlot,
  LoadingSelect,
  LoadingText,
} from "./rate-loading";
import { RateScreen } from "./rate-screen";
import { NoComparedDays, PATH_CHIPS, PATH_NOTES, SelicPathFrame } from "./selic-path-card";
import { STACKED_PATH_PLOT } from "./selic-path-chart";

/** The sample texts set the size of each bar. Every rate, chance and count in this file is invented, and none comes from B3 or from the Focus survey. None of their digits reaches the page. */
const SAMPLE_FIGURES = [
  { name: "Selic hoje", value: "10,00%", notes: ["1 semana 0 · 1 mês 0", "Decidida em 09/12/2026."] },
  { name: "Próxima reunião", value: "27/01/2027", notes: ["Em 37 dias.", "Data do calendário do Banco Central."] },
  { name: "Decisão mais provável", value: "Manter", notes: ["88,8% de chance pelas opções.", "1 semana +1,1 · 1 mês +22,2 pontos percentuais"] },
  { name: "Focus · fim de 2027", value: "10,25%", notes: ["1 semana −50 · 1 mês −50", "Mediana da Selic após a última reunião do ano."] },
  { name: "DI (estimativa) · fim de 2027", value: "11,11%", notes: ["1 semana −1 · 1 mês −222", "Selic estimada nos contratos, com prêmio de risco."] },
];
/**
 * What a day at the end of a year lists: the meetings of the next year with their dates, and those of the year after without.
 * Focus drops each meeting once it is held, so check these numbers a few times a year.
 */
const DATED_ROWS = 8;
const UNDATED_ROWS = 8;
/** The rows whose median falls between two decisions, which take one line more on a phone. */
const SPLIT_ROWS = [13, 14];
const SHOWN_MEETINGS = ["27/01/2027", "17/03/2027", "28/04/2027"];
const EVE_ROWS = 8;
/** The row of a wrong forecast, which has a word under its number. */
const MISSED_EVE_ROW = 1;

const SAMPLE_MEETINGS = Array.from({ length: DATED_ROWS + UNDATED_ROWS }, (_, index): DayMeetingRow => {
  const isDated = index < DATED_ROWS;
  return {
    key: String(index),
    name: isDated ? SHOWN_MEETINGS[0] : `${index - DATED_ROWS + 1}ª de 2028`,
    decision: SPLIT_ROWS.includes(index) ? "Entre manter e cortar 0,25" : "Cortar 0,25",
    hasDecision: true,
    median: "10,00",
    range: "10,00 a 11,00",
    hasRange: true,
    di: isDated ? "11,11" : "sem dado",
    hasDi: isDated,
    difference: isDated ? "+99" : "sem dado",
  };
});
/** What the page says of the trades of each meeting shown, on the chosen day and on the earlier one. */
const SAMPLE_TRADES = [
  ["Sem negócio em 21/12/26. Soma 99,9%.", "Comparação: 123.456 contratos em 19/11/26. Soma 99,9%."],
  ["Sem negócio em 21/12/26. Soma 99,9%.", "Comparação: Sem negócio em 19/11/26. Soma 99,9%."],
  ["Sem negócio em 21/12/26. Soma 99,9%.", "Comparação: sem dado"],
];
const SAMPLE_DECISIONS = ["Cortar 0,50", "Cortar 0,25", "Manter", "Subir 0,25", "Subir 0,50", "Subir 0,75", "Outras decisões"];
const SAMPLE_SUMMARY: SummaryItem[] = [
  { label: "Focus: Última", value: "10,25%", date: "18/12/2026" },
  { label: "Menor", value: "10,00%" },
  { label: "Maior", value: "11,00%" },
  { label: "Variação", value: "+100", unit: "pontos-base" },
];
const SAMPLE_EVES = Array.from({ length: EVE_ROWS }, (_, index): DecisionEve => {
  const median = index === MISSED_EVE_ROW ? 10.25 : 10;
  return { meeting: String(index), date: "2026-12-09", target: 10, change: -25, median, chance: 88.8, chanceMissing: null };
});
const SAMPLE_OUTLOOK = { meeting: "R1/2027", date: "2027-01-27", di: 11.11, diMissing: null, cut: 0, keep: 88.8, hike: 11.1, total: 99.9, contracts: 0, chanceMissing: null };
const SAMPLE_DAY: CopomDay = { day: "2026-12-21", surveyDay: "2026-12-18", hasFailed: false, forecasts: [], focusUnavailable: false, outlooks: [SAMPLE_OUTLOOK], prices: [], largestFitError: 0.789 };
const SAMPLE_CALCULATIONS = copomNotes({
  shown: SAMPLE_DAY,
  gap: 0.11,
  surveys: ["2025-11-17", "2026-12-18"].map((day) => ({ day, publishedDay: day })),
  // The note counts these days, so their number has as many digits as that of a release.
  tradeDays: Array.from({ length: 111 }, () => SAMPLE_DAY.day),
});

/** A table that keeps its place and is told to nobody. */
function HiddenTable({ id, className, children }: { id?: string; className?: string; children: ReactNode }) {
  return (
    <table id={id} className={`loading-content ${className ?? ""}`.trim()} aria-hidden="true" inert>
      {children}
    </table>
  );
}

function LoadingMeetings() {
  return (
    <section className="card" id="meeting-card">
      <h2>Reunião por reunião</h2>
      <LoadingNote>{DAY_CAPTION}</LoadingNote>
      <HiddenTable id="meeting-table" className="grid copom-grid">
        <DayHeader Text={LoadingText} />
        <tbody>
          {SAMPLE_MEETINGS.map((row) => (
            <DayRow key={row.key} row={row} Text={LoadingText} />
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
      notes={[
        <LoadingText key="explanation">{CHANCE_NOTES[0]}</LoadingText>,
        <Fragment key="key">
          <ChanceKeySample /> <LoadingText>{CHANCE_NOTES[1]}</LoadingText>
        </Fragment>,
      ]}
    >
      {SHOWN_MEETINGS.map((meeting, index) => (
        <section className="chance-card" key={meeting}>
          <h3>
            <LoadingText>{meeting}</LoadingText>
          </h3>
          <HiddenTable>
            <LoadingHeader names={["Decisão", "21/12/26", "19/11/26"]} />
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
          {SAMPLE_TRADES[index].map((trade) => (
            <LoadingNote key={trade}>{trade}</LoadingNote>
          ))}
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
        <LoadingBlock className="options" id="chance-meetings">
          <LoadingButtons names={SHOWN_MEETINGS} />
        </LoadingBlock>
      </div>
      <LoadingNote>{CHANCE_HISTORY_NOTE}</LoadingNote>
      <LoadingBlock className="legend">
        <LineLegend entries={CHANCE_LEGEND} Text={LoadingText} />
      </LoadingBlock>
      <LoadingPlot height={CHANCE_PLOT_HEIGHT} />
    </section>
  );
}

function LoadingMeetingHistories() {
  return (
    <div className="copom-more">
      <section className="card">
        <h2>História de uma reunião</h2>
        <LoadingBlock className="copom-history-controls">
          <span>
            <LoadingText>Reunião</LoadingText>
          </span>
          <LoadingSelect options={SAMPLE_MEETINGS.map(({ name }) => name)} />
          <div className="options" id="copom-periods">
            <LoadingButtons names={COPOM_PERIOD_NAMES} />
          </div>
        </LoadingBlock>
        <HistorySummary id="meeting-summary" items={SAMPLE_SUMMARY} emptyText="" Text={LoadingText} />
        <LoadingBlock className="legend">
          <LineLegend entries={MEETING_LEGEND} Text={LoadingText} />
        </LoadingBlock>
        <LoadingNote>08/12/2027. Faixa: menor e maior resposta do Focus. DI começa no primeiro pregão disponível; dias sem liquidez deixam espaços.</LoadingNote>
        <LoadingPlot height={HISTORY_PLOT_HEIGHTS.wide} mediumHeight={HISTORY_PLOT_HEIGHTS.stacked} phoneHeight={HISTORY_PLOT_HEIGHTS.stacked} />
        <LoadingDecisionKey />
      </section>
      <section className="card">
        <h2>Véspera de cada decisão</h2>
        <LoadingNote>{evesSummary(SAMPLE_EVES, null)}</LoadingNote>
        <HiddenTable id="past-table" className="grid copom-grid">
          <LoadingHeader names={EVE_HEADERS} />
          <tbody>
            {SAMPLE_EVES.map((eve) => (
              <EveRow key={eve.meeting} eve={eve} Text={LoadingText} />
            ))}
          </tbody>
        </HiddenTable>
        <LoadingNote>{evesNote(SAMPLE_EVES, true)}</LoadingNote>
      </section>
    </div>
  );
}

/** On a phone the rule of the DI fills three of its five lines to less than two pixels. */
function LoadingRule({ children }: { children: string }) {
  return <LoadingText keepsDigitWidths>{children}</LoadingText>;
}

function LoadingPath() {
  return (
    <SelicPathFrame notes={[<LoadingText key="above">{PATH_NOTES[0]}</LoadingText>, <LoadingText key="below">{PATH_NOTES[1]}</LoadingText>]}>
      <LoadingChips id="copom-tags" chips={PATH_CHIPS} />
      <NoComparedDays />
      <LoadingPlot height={USUAL_PATH_PLOT} mediumHeight={STACKED_PATH_PLOT} phoneHeight={STACKED_PATH_PLOT} leastHeight={LEAST_PATH_PLOT} textsHeight={TEXTS_AROUND_PLOT} />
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
        <CalculationNotes notes={SAMPLE_CALCULATIONS} Text={LoadingRule} />
      </div>
    </RateScreen>
  );
}
