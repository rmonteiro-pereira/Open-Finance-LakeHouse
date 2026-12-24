import type { CSSProperties, ReactNode } from "react";
import type { RateFigure } from "../domain/rate-figure";
import { RateNumbers } from "./rate-numbers";
import { RateText, withoutDigits, type CurveText } from "./rate-text";

type LoadingTextProps = {
  children: string;
  /** Keeps the words of the page whole, as on the loaded one. */
  Text?: typeof RateText | typeof CurveText;
};

/** A grey bar with the size and line breaks of the text it stands for. Digits are replaced, so no number reaches the page before the data. */
export function LoadingText({ children, Text = RateText }: LoadingTextProps) {
  return (
    <span className="loading-bar" aria-hidden="true">
      <Text hidesDigits>{children}</Text>
    </span>
  );
}

/** A small line of text while it loads. */
export function LoadingNote({ children, Text }: LoadingTextProps) {
  return (
    <p className="meta">
      <LoadingText Text={Text}>{children}</LoadingText>
    </p>
  );
}

type LoadingPlotProps = {
  height: number;
  phoneHeight?: number;
  /** Takes the room left in a card that is taller than its own content, as a chart does that ends with the card beside it. */
  fillsCard?: boolean;
};

/** A grey block with the height of a chart, which may differ on the phone. */
export function LoadingPlot({ height, phoneHeight = height, fillsCard }: LoadingPlotProps) {
  const style = { "--loading-plot-height": `${height}px`, "--loading-plot-phone-height": `${phoneHeight}px`, flexGrow: fillsCard ? 1 : undefined } as CSSProperties;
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

/** A block of the loaded page, by its class, that keeps its place while the page loads. Only its bars show, and it cannot be reached by keyboard or screen reader. */
export function LoadingBlock({ className, id, children }: { className: string; id?: string; children: ReactNode }) {
  return (
    <div className={`${className} loading-content`} id={id} aria-hidden="true" inert>
      {children}
    </div>
  );
}

/** Row of controls that keeps its place while the page loads. */
export function LoadingControls({ id, children }: { id?: string; children: ReactNode }) {
  return (
    <LoadingBlock className="controls" id={id}>
      {children}
    </LoadingBlock>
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
      <LoadingButton id={id === "day" ? "last" : `${id}-last`}>Último dia</LoadingButton>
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
        <LoadingButtons names={options} />
      </div>
    </div>
  );
}

/** Buttons side by side, for a row that the page names by itself. */
export function LoadingButtons({ names }: { names: readonly string[] }) {
  return names.map((name) => <LoadingButton key={name}>{name}</LoadingButton>);
}

/** The select of the browser, which is as wide as its longest option. */
export function LoadingSelect({ id, options }: { id?: string; options: string[] }) {
  return (
    <select id={id} disabled>
      {options.map((option) => (
        <option key={option}>{withoutDigits(option)}</option>
      ))}
    </select>
  );
}

/** The chips of a chart while it loads, with the size of the loaded ones. */
export function LoadingChips({ id, chips }: { id: string; chips: { label: string; sample?: ReactNode }[] }) {
  return (
    <LoadingBlock className="curve-tags" id={id}>
      {chips.map(({ label, sample }) => (
        <LoadingButton key={label} sample={sample}>
          {label}
        </LoadingButton>
      ))}
    </LoadingBlock>
  );
}

function LoadingButton({ id, sample, children }: { id?: string; sample?: ReactNode; children: string }) {
  return (
    <button type="button" id={id} disabled>
      {sample}
      <LoadingText>{children}</LoadingText>
    </button>
  );
}

/** The headers of a table with one line of text in each. */
export function LoadingHeader({ names }: { names: string[] }) {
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
