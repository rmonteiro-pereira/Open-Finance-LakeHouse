import type { CSSProperties, ReactNode } from "react";
import type { RateFigure } from "../domain/rate-figure";
import { RateNumbers } from "./rate-numbers";

/** A grey bar with the size and line breaks of the text it stands for. Digits are replaced, so no number reaches the page before the data. */
export function LoadingText({ children }: { children: string }) {
  return (
    <span className="loading-bar" aria-hidden="true">
      {children.replace(/\d/g, "n")}
    </span>
  );
}

/** A small line of text while it loads. */
export function LoadingNote({ children }: { children: string }) {
  return (
    <p className="meta">
      <LoadingText>{children}</LoadingText>
    </p>
  );
}

/** A grey block with the height of a chart, which may differ on the phone. */
export function LoadingPlot({ height, phoneHeight = height }: { height: number; phoneHeight?: number }) {
  const style = { "--loading-plot-height": `${height}px`, "--loading-plot-phone-height": `${phoneHeight}px` } as CSSProperties;
  return <span className="loading-bar loading-plot" aria-hidden="true" style={style} />;
}

/** The strip of five numbers while it loads. The sample texts set the size of each bar. */
export function LoadingNumbers({ figures }: { figures: RateFigure[] }) {
  return (
    <RateNumbers
      figures={figures.map(({ name, value, changes, notes }) => ({
        name: <LoadingText>{name}</LoadingText>,
        value: <LoadingText>{value}</LoadingText>,
        changes: changes && <LoadingText>{changes}</LoadingText>,
        notes: notes.map((note) => <LoadingText key={note}>{note}</LoadingText>),
      }))}
    />
  );
}

/** Row of controls that keeps its place while the page loads and cannot be reached by keyboard or screen reader. */
export function LoadingControls({ id, children }: { id?: string; children: ReactNode }) {
  return (
    <div className="controls loading-content" id={id} aria-hidden="true" inert>
      {children}
    </div>
  );
}

/** The day control inside `LoadingControls`. A page that shows it in two places gives the second another id, as `DayControl` does. */
export function LoadingDay({ id = "day" }: { id?: string }) {
  return (
    <div className="control">
      <span>
        <LoadingText>Dia</LoadingText>
      </span>
      <LoadingButton>←</LoadingButton>
      <input id={id} type="text" disabled />
      <LoadingButton>→</LoadingButton>
      <LoadingButton>Último dia</LoadingButton>
    </div>
  );
}

/** A named row of options inside `LoadingControls`. The id is that of the same row on the loaded page. */
export function LoadingOptions({ label, options, id }: { label: string; options: string[]; id?: string }) {
  return (
    <div className="control">
      <span>
        <LoadingText>{label}</LoadingText>
      </span>
      <div className="options" id={id}>
        {options.map((option) => (
          <LoadingButton key={option}>{option}</LoadingButton>
        ))}
      </div>
    </div>
  );
}

/** The chips of a chart while it loads, with the size of the loaded ones. */
export function LoadingChips({ id, chips }: { id: string; chips: { label: string; sample?: ReactNode }[] }) {
  return (
    <div className="curve-tags loading-content" id={id} aria-hidden="true" inert>
      {chips.map(({ label, sample }) => (
        <LoadingButton key={label} sample={sample}>
          {label}
        </LoadingButton>
      ))}
    </div>
  );
}

function LoadingButton({ sample, children }: { sample?: ReactNode; children: string }) {
  return (
    <button type="button" disabled>
      {sample}
      <LoadingText>{children}</LoadingText>
    </button>
  );
}
