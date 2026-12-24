"use client";

import { useState, type ComponentProps, type ReactNode } from "react";
import { FORECAST_KINDS, FORECAST_NAMES, type ForecastKind } from "../domain/copom-query";
import type { DayPath, ManyPaths } from "../domain/selic-path";
import { ComparedDaysChips } from "./compared-days-chips";
import { LineSwatch } from "./line-swatch";
import { RateText } from "./rate-text";
import { SELIC_LINE_STYLES } from "./selic-line-styles";
import { DayPathChart, ManyPathsChart, PATH_PARTS, type PathPart } from "./selic-path-chart";
import { ToggleChips } from "./toggle-chips";
import { useUrlField } from "./url-controls";
import { useMeetingChoice } from "./use-meeting-choice";

/** The row of the days compared, which one day leaves empty. The approved page keeps it, and its space over the chart, in both views. */
export function NoComparedDays() {
  return <div id="copom-date-controls" className="curve-tags" />;
}

const PART_NAMES: Record<PathPart, string> = { decided: "Selic decidida", focus: FORECAST_NAMES.focus, band: "Faixa do Focus", di: FORECAST_NAMES.di };

/** A sample of the area between the lowest and the highest answer. */
export function FocusBandSample() {
  return <span className="focus-band" aria-hidden="true" />;
}

/** What the reader can turn on and off, in the order of the buttons. */
export const PATH_CHIPS = PATH_PARTS.map((part) => ({
  value: part,
  label: PART_NAMES[part],
  sample: part === "band" ? <FocusBandSample /> : <LineSwatch {...SELIC_LINE_STYLES[part].swatch} />,
}));

type ChartProps = { height: number; chosenMeeting: string };
/** What the card shows: both forecasts on one day, or one of them on several days. */
export type SelicPathProps = { chosenMeeting: string } & ({ view: "one"; path: DayPath } | { view: "many"; kind: ForecastKind; paths: ManyPaths; compared: ComponentProps<typeof ComparedDaysChips> });

/** Takes the place of the chart when there is no line to draw. */
function NoLine({ children }: { children: string }) {
  return (
    <div className="plot" id="path-plot">
      {children}
    </div>
  );
}

/** Why some forecasts are not on the chart. It stays in the page while empty, so that a new reason is announced. */
function PathReason({ reasons }: { reasons: string[] }) {
  return (
    <p id="path-reason" className="meta" role="status">
      {reasons.length > 0 && <RateText>{reasons.join(" ")}</RateText>}
    </p>
  );
}

function DayPathPart({ path, ...chart }: { path: DayPath } & ChartProps) {
  const [parts, setParts] = useState<PathPart[]>([...PATH_PARTS]);
  const onChooseMeeting = useMeetingChoice();
  function togglePart(value: string) {
    setParts((current) => PATH_PARTS.filter((part) => (part === value ? !current.includes(part) : current.includes(part))));
  }
  const chips = PATH_CHIPS.map((chip) => ({ ...chip, pressed: parts.includes(chip.value) }));
  const reasons = FORECAST_KINDS.filter((kind) => parts.includes(kind) && path.missing[kind]).map((kind) => `${FORECAST_NAMES[kind]}: ${path.missing[kind]}`);
  const hasLine = (["decided", "focus", "di"] as const).some((part) => parts.includes(part) && path[part].length > 0);
  return (
    <>
      <ToggleChips label="Linhas do gráfico" id="copom-tags" chips={chips} onToggle={togglePart} />
      <PathReason reasons={reasons} />
      <NoComparedDays />
      {hasLine ? (
        <div id="path-plot">
          <DayPathChart path={path} parts={parts} onChooseMeeting={onChooseMeeting} {...chart} />
        </div>
      ) : (
        <NoLine>Nenhuma linha com dado está ligada. Ligue Selic decidida, Focus ou DI.</NoLine>
      )}
    </>
  );
}

function ManyPathsPart({ kind, paths, compared, ...chart }: Omit<Extract<SelicPathProps, { view: "many" }>, "view"> & ChartProps) {
  const update = useUrlField();
  const onChooseMeeting = useMeetingChoice();
  const chips = FORECAST_KINDS.map((value) => ({ value, label: FORECAST_NAMES[value], pressed: value === kind }));
  const hasLine = paths.lines.some(({ points }) => points.length > 0);
  return (
    <>
      <ToggleChips label="Previsão" id="copom-tags" chips={chips} onToggle={(value) => update("kind", value)} />
      <PathReason reasons={paths.missing} />
      <ComparedDaysChips {...compared} />
      {hasLine ? (
        <div id="path-plot">
          <ManyPathsChart paths={paths} kind={kind} onChooseMeeting={onChooseMeeting} {...chart} />
        </div>
      ) : (
        <NoLine>{`Sem dado: nenhuma das datas tem previsão do ${FORECAST_NAMES[kind]}.`}</NoLine>
      )}
    </>
  );
}

/** The text around the chart, which is the same in both views and while the page loads. */
export function SelicPathFrame({ children, notes }: { children: ReactNode; notes: [above: ReactNode, below: ReactNode] }) {
  const [above, below] = notes;
  return (
    <section className="card path-card" id="path-card">
      <h2>Caminho da Selic</h2>
      <p className="meta">{above}</p>
      {children}
      <p className="meta path-note">{below}</p>
    </section>
  );
}

export const PATH_NOTES: [string, string] = [
  "Focus: pesquisa do Banco Central com o mercado; mediana é a resposta do meio e faixa vai da menor à maior resposta.",
  "DI futuro: contratos que fixam o juro até uma data; a estimativa por reunião inclui prêmio de risco, a compensação pela incerteza.",
];

/** The Selic already decided and the forecasts for each meeting ahead. A click on a meeting chooses the one whose history is shown. */
export function SelicPathCard({ height, ...shown }: SelicPathProps & { height: number }) {
  return (
    <SelicPathFrame notes={PATH_NOTES}>
      {shown.view === "one" ? <DayPathPart path={shown.path} height={height} chosenMeeting={shown.chosenMeeting} /> : <ManyPathsPart {...shown} height={height} />}
    </SelicPathFrame>
  );
}
