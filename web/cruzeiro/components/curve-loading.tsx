"use client";

import { PERIODS_BY_SOURCE } from "../domain/curve-history";
import { calculationNotes, type FuturesCoverage } from "../domain/curve-notes";
import { SLOPE_NAMES, SLOPES, type SlopeName } from "../domain/curve-slope";
import { SOURCE_TEXTS } from "../domain/curve-source-texts";
import { CURVE_LABELS, CURVE_NAMES, CURVE_SOURCES } from "../domain/rate-curve";
import type { SummaryItem } from "../domain/rate-history";
import { CalculationNotes } from "./calculation-notes";
import { CurveCard } from "./curve-card";
import { CARD_BORDER, HISTORY_PLOT_HEIGHTS, LEAST_SLOPE_PLOT } from "./curve-card-heights";
import { MAIN_PLOT_HEIGHTS } from "./curve-chart";
import { DAY_FIELD_IDS } from "./curve-controls";
import { PHONE_FORWARD_HEIGHT } from "./histories-row";
import { HistorySummary } from "./history-summary";
import { LineLegend } from "./line-legend";
import { LineSwatch } from "./line-swatch";
import { LoadingBlock, LoadingButtons, LoadingChips, LoadingDay, LoadingDecisionKey, LoadingHeader, LoadingNote, LoadingOptions, LoadingPlot, LoadingText } from "./rate-loading";
import { RateNumbers } from "./rate-numbers";
import { RateScreen } from "./rate-screen";
import { CurveText, type DigitStyle } from "./rate-text";
import { SLOPE_PLOT_HEIGHT } from "./slope-row";

/** The source of the approved loading design. The page itself opens on the Tesouro until the snapshot carries B3's futures. */
const OPENING_SOURCE = "di";

/*
 * The sample texts set the size and the line breaks of each bar. Every rate, change and count in this file is invented, and none comes from B3 or from the Tesouro.
 * None of their digits reaches the page.
 */
const SAMPLE_DAY = "21/12/26";
const SAMPLE_RATE = "11,11%";
const SAMPLE_REAL_RATE = "5,55%";
const SAMPLE_FIGURES = [
  { name: "Juro de 2 anos", value: SAMPLE_RATE, changes: "1 dia +1 · 1 mês −111", note: `Taxa fixa por ano para emprestar de ${SAMPLE_DAY} até dez/28.` },
  { name: "Juro de 5 anos", value: SAMPLE_RATE, changes: "1 dia 0 · 1 mês −111", note: "Quanto o mercado pede por ano para manter a taxa fixa por cinco anos." },
  { name: "Juro real de 5 anos", value: SAMPLE_REAL_RATE, changes: "1 dia −1 · 1 mês −11", note: "O que sobra por ano acima da inflação (IPCA)." },
  { name: "Inflação implícita de 5 anos", value: SAMPLE_REAL_RATE, changes: "1 dia +1 · 1 mês −111", note: "A inflação que iguala o prefixado ao juro real." },
  { name: "Inclinação: 5 menos 2 anos", value: "+11", unit: "pontos-base", changes: "1 dia −1 · 1 mês +1", note: "Quanto o prazo de 5 anos paga a mais que o de 2." },
];

const TERMS = ["1 ano", "2 anos", "3 anos", "4 anos", "5 anos", "7 anos", "10 anos"];
/** The real curve seldom reaches the first term, and a cell without data has one line instead of two. */
const TERM_WITHOUT_REAL_RATE = TERMS[0];

const HEADLINE_SLOPE: SlopeName = "2-5";
/** The slopes of each row on the day and a day, a month and a year before. A negative one also says that the curve is inverted. */
const SAMPLE_SLOPES: Record<SlopeName, string[]> = {
  "1-2": ["−11", "−11", "+11", "−11"],
  "2-5": ["+11", "+11", "+11", "+11"],
  "5-10": ["+1", "+11", "−1", "+1"],
};

const SLOPE_SUMMARY: SummaryItem[] = [
  { label: "Última", value: "+11 pontos-base", date: "21/12/2026" },
  { label: "Menor", value: "−11 pontos-base" },
  { label: "Maior", value: "+11 pontos-base" },
  { label: "Variação", value: "−2 pontos-base" },
];
const RATE_SUMMARY: SummaryItem[] = [
  { label: "Última", value: SAMPLE_RATE, date: "21/12/2026" },
  { label: "Menor", value: SAMPLE_RATE },
  { label: "Maior", value: SAMPLE_RATE },
  { label: "Variação", value: "+2 pontos-base" },
];

/** A typical number of contracts with enough trades for the curve, whose buttons take two rows on a laptop and four on a phone. */
const SAMPLE_MATURITIES = ["abr/27", "jul/27", "out/27", "jan/28", "abr/28", "jul/28", "jan/29", "jul/29", "jan/30", "jan/31", "jan/32", "jan/33", "jan/35", "jan/37"];

/** B3 lists a little over forty DI contracts on a day, and the page shows them in three tables. */
const CONTRACT_TABLES = 3;
const CONTRACTS_PER_TABLE = 14;
const SAMPLE_CONTRACT = ["DI1M28 · jun/28", SAMPLE_RATE, "+1", "111.111"];

/** How many days there are sets only the number of digits. The first and the last tell the note that 24 and 31 December have no file. */
const SAMPLE_COVERAGE: FuturesCoverage = { days: ["2025-12-19", ...Array.from({ length: 98 }, () => "2026-06-30"), "2026-12-21"], daysWithoutReal: 2 };
const SAMPLE_CALCULATIONS = calculationNotes(SAMPLE_COVERAGE, ["2026-12-18"]);

/** Side by side the first card decides the height of its row, and has the pixel that `CARD_BORDER` explains. */
const [HISTORY_PLOT, FORWARD_PLOT] = HISTORY_PLOT_HEIGHTS;

/** The style sheet hides the line of a sample and leaves its box. */
const LINE_SAMPLE = <LineSwatch color="--d-grid" />;
/** The day, the day compared and the Selic target. */
const FORWARD_LEGEND = [SAMPLE_DAY, "19/11/26", `Selic meta ${SAMPLE_RATE}`].map((name) => ({ name, sample: LINE_SAMPLE }));

/** A bar that breaks its lines as the texts of the curve page do. */
function LoadingWords({ children, digits }: { children: string; digits?: DigitStyle }) {
  return (
    <LoadingText Words={CurveText} digits={digits}>
      {children}
    </LoadingText>
  );
}

/** A small line of text under a title or a chart of the curve page. */
function LoadingCaption({ children }: { children: string }) {
  return <LoadingNote Words={CurveText}>{children}</LoadingNote>;
}

function LoadingFigures() {
  const figures = SAMPLE_FIGURES.map(({ name, value, unit, changes, note }) => {
    const number = <LoadingWords>{value}</LoadingWords>;
    const numberWithUnit = unit && (
      <span className="slope-value">
        {number}
        <em>
          <LoadingWords>{unit}</LoadingWords>
        </em>
      </span>
    );
    return { name: <LoadingWords>{name}</LoadingWords>, value: numberWithUnit || number, changes: <LoadingWords>{changes}</LoadingWords>, notes: [<LoadingWords key="note">{note}</LoadingWords>] };
  });
  return (
    <>
      <RateNumbers figures={figures} />
      <p className="meta units">
        <LoadingWords>Variações em pontos-base: 100 pontos-base equivalem a 1 ponto percentual.</LoadingWords>
      </p>
    </>
  );
}

function LoadingPageControls({ place }: { place: "wide" | "narrow" }) {
  return (
    <LoadingBlock className={`controls ${place}-controls`}>
      <LoadingOptions label="Fonte" options={CURVE_SOURCES.map((source) => SOURCE_TEXTS[source].name)} />
      <LoadingDay id={DAY_FIELD_IDS[place]} />
      <LoadingOptions label="Vista" options={["Três curvas, um dia", "Uma curva, várias datas"]} />
    </LoadingBlock>
  );
}

function LoadingCurves() {
  const chips = CURVE_NAMES.map((curve) => ({ label: CURVE_LABELS[curve], sample: LINE_SAMPLE }));
  const chart = (
    <>
      <h2>
        <LoadingWords digits="tabular">Três curvas em 21/12/2026</LoadingWords>
      </h2>
      <div id="curve-toolbar">
        <LoadingChips id="curve-controls" chips={chips} />
      </div>
      <LoadingPlot height={MAIN_PLOT_HEIGHTS.usual} phoneHeight={MAIN_PLOT_HEIGHTS.phone} />
    </>
  );
  return (
    <div className="curve-main">
      <CurveCard chart={chart} narrowControls={<LoadingPageControls place="narrow" />}>
        <LoadingCaption>A distância entre a prefixada e o juro real é, quase toda, a inflação implícita.</LoadingCaption>
        <LoadingCaption>Clique em um ponto para ver a história do vencimento. No teclado, use as setas e Enter.</LoadingCaption>
      </CurveCard>
      <LoadingTerms />
    </div>
  );
}

/** A rate or a term with the smaller line under it. */
function LoadingTermCell({ text, detail }: { text: string; detail?: string }) {
  return (
    <td>
      <LoadingText>{text}</LoadingText>
      {detail && (
        <small>
          <LoadingWords>{detail}</LoadingWords>
        </small>
      )}
    </td>
  );
}

function LoadingRealRate({ term }: { term: string }) {
  return term === TERM_WITHOUT_REAL_RATE ? <LoadingTermCell text="sem dado" /> : <LoadingTermCell text={SAMPLE_REAL_RATE} detail="−1" />;
}

function LoadingTerms() {
  return (
    <section className="card">
      <h2>Taxas por prazo</h2>
      <LoadingCaption>% ao ano. Abaixo da taxa, variação em 1 dia em pontos-base.</LoadingCaption>
      <table id="curve-table" className="grid loading-content" data-mode="three" aria-hidden="true" inert>
        <thead>
          <tr>
            {["Prazo", "Prefixada", "Juro real"].map((name) => (
              <th key={name}>
                <LoadingText>{name}</LoadingText>
              </th>
            ))}
            <th>
              <LoadingText>Inflação</LoadingText>
              <br />
              <LoadingText>implícita</LoadingText>
            </th>
          </tr>
        </thead>
        <tbody>
          {TERMS.map((term) => (
            <tr key={term}>
              <LoadingTermCell text={term} detail={SAMPLE_DAY} />
              <LoadingTermCell text={SAMPLE_RATE} detail="+1" />
              <LoadingRealRate term={term} />
              <LoadingRealRate term={term} />
            </tr>
          ))}
        </tbody>
      </table>
      <LoadingCaption>{SOURCE_TEXTS[OPENING_SOURCE].missingTerm}</LoadingCaption>
    </section>
  );
}

function LoadingSlopeRow({ name }: { name: SlopeName }) {
  return (
    <tr data-selected={name === HEADLINE_SLOPE || undefined}>
      <td>
        <button type="button" disabled>
          <LoadingText>{SLOPES[name].title}</LoadingText>
        </button>
      </td>
      {SAMPLE_SLOPES[name].map((slope, index) => (
        <td key={index}>
          <LoadingText>{slope}</LoadingText>
          {slope.startsWith("−") && (
            <span className="inverted">
              <LoadingText>invertida</LoadingText>
            </span>
          )}
        </td>
      ))}
      <td>
        <LoadingText>{SLOPES[name].meaning}</LoadingText>
      </td>
    </tr>
  );
}

function LoadingSlopes() {
  return (
    <section className="card">
      <h2>Inclinação da curva</h2>
      <LoadingCaption>Taxa longa menos curta. Negativa: curva invertida, com juros menores no prazo longo.</LoadingCaption>
      <div id="slopes" className="loading-content" aria-hidden="true" inert>
        <table className="grid">
          <thead>
            <tr>
              {["Trecho", SAMPLE_DAY, "Há 1 dia", "Há 1 mês", "Há 1 ano", "O que mede"].map((header) => (
                <th key={header}>
                  <LoadingWords>{header}</LoadingWords>
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {SLOPE_NAMES.map((name) => (
              <LoadingSlopeRow key={name} name={name} />
            ))}
          </tbody>
        </table>
        <LoadingCaption>Valores em pontos-base. Escolha um trecho para acompanhar sua história.</LoadingCaption>
      </div>
    </section>
  );
}

function LoadingSlopesRow() {
  return (
    <div className="curve-more slope-layout">
      <LoadingSlopes />
      <section className="card">
        <h2>Histórico da inclinação</h2>
        <HistorySummary items={SLOPE_SUMMARY} emptyText="" Text={LoadingText} />
        <LoadingPlot height={SLOPE_PLOT_HEIGHT} leastHeight={LEAST_SLOPE_PLOT} />
        <LoadingDecisionKey sample={<span className="inversion-key loading-content" aria-hidden="true" />} opening="curva invertida. " Text={LoadingWords} />
      </section>
    </div>
  );
}

function LoadingMaturityHistory() {
  return (
    <section className="card">
      <h2>
        <LoadingWords digits="tabular">História de um vencimento: prefixada, jan/29</LoadingWords>
      </h2>
      <LoadingBlock className="options" id="maturities">
        <LoadingButtons names={SAMPLE_MATURITIES} />
      </LoadingBlock>
      <LoadingBlock className="options" id="periods">
        <LoadingButtons names={PERIODS_BY_SOURCE[OPENING_SOURCE]} />
      </LoadingBlock>
      <HistorySummary items={RATE_SUMMARY} emptyText="" Text={LoadingText} />
      <LoadingPlot height={HISTORY_PLOT + CARD_BORDER} mediumHeight={HISTORY_PLOT} phoneHeight={HISTORY_PLOT} fillsCard />
      <LoadingCaption>Taxa cotada neste vencimento ao longo do tempo; não é rendimento passado. Dias sem dado deixam um espaço na linha.</LoadingCaption>
    </section>
  );
}

function LoadingForwards() {
  return (
    <section className="card">
      <h2>Juros a termo</h2>
      <LoadingCaption>{`O juro embutido de um vencimento ao seguinte, em % ao ano.${SOURCE_TEXTS[OPENING_SOURCE].forwardNote}`}</LoadingCaption>
      <LoadingBlock className="legend" id="forward-legend">
        <LineLegend entries={FORWARD_LEGEND} Text={LoadingWords} />
      </LoadingBlock>
      <LoadingPlot height={FORWARD_PLOT} phoneHeight={PHONE_FORWARD_HEIGHT} fillsCard />
      <LoadingCaption>{`Selic meta: ${SAMPLE_RATE}, decidida em 09/12/2026 (Banco Central). É o objetivo do Copom para a taxa básica.`}</LoadingCaption>
    </section>
  );
}

function LoadingContractTable() {
  return (
    <table className="contracts">
      <LoadingHeader names={["Contrato / prazo", "Taxa", "1 dia", "Negociados"]} />
      <tbody>
        {Array.from({ length: CONTRACTS_PER_TABLE }, (_, row) => (
          <tr key={row}>
            {SAMPLE_CONTRACT.map((text, column) => (
              <td key={column}>
                <LoadingText>{text}</LoadingText>
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function LoadingContracts() {
  return (
    <section className="card" id="all-contracts">
      <h2>Todos os contratos de DI do dia</h2>
      <LoadingBlock className="contract-columns">
        {Array.from({ length: CONTRACT_TABLES }, (_, index) => (
          <LoadingContractTable key={index} />
        ))}
      </LoadingBlock>
    </section>
  );
}

const SAMPLE_READING =
  `Em 1 mês, o juro prefixado caiu em todos os vencimentos. O maior movimento foi em jul/28: de ${SAMPLE_RATE} para ${SAMPLE_RATE}, queda de 111 pontos-base. ` +
  "O prazo de 5 anos está acima do de 2 anos em 11 pontos-base.";

/** The page while the server reads the day: the titles are ready, and grey bars stand for everything that depends on the data. */
export function CurveLoading() {
  return (
    <RateScreen
      current="curva"
      source={OPENING_SOURCE}
      closing={<LoadingWords>{SOURCE_TEXTS[OPENING_SOURCE].closing("2026-12-21")}</LoadingWords>}
      reading={<LoadingWords digits="tabular">{SAMPLE_READING}</LoadingWords>}
      loadingMessage="Carregando as taxas"
    >
      <LoadingFigures />
      <LoadingPageControls place="wide" />
      <div id="results">
        <LoadingCurves />
        <LoadingSlopesRow />
        <div className="curve-more">
          <LoadingMaturityHistory />
          <LoadingForwards />
        </div>
        <LoadingContracts />
        <CalculationNotes notes={SAMPLE_CALCULATIONS} Text={LoadingText} />
      </div>
    </RateScreen>
  );
}
