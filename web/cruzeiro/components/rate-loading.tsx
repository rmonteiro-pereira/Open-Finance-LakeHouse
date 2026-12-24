import type { ComponentProps, CSSProperties, ReactNode } from "react";
import type { RateFigure } from "../domain/rate-figure";
import { DecisionKey } from "./chart";
import { RateNumbers } from "./rate-numbers";
import { RateText, withHiddenDigits, type CurveText, type HiddenDigits } from "./rate-text";

type LoadingTextProps = {
  children: string;
  /** Keeps the words of the page whole, as on the loaded one. */
  Words?: typeof RateText | typeof CurveText;
  /** The style of the digits of the loaded text, which then keep their width. */
  digits?: HiddenDigits;
};

/** A grey bar with the size and line breaks of the text it stands for. Digits are replaced, so no number reaches the page before the data. */
export function LoadingText({ children, Words = RateText, digits }: LoadingTextProps) {
  return (
    <span className="loading-bar" aria-hidden="true">
      <Words hidesDigits={digits ?? true}>{children}</Words>
    </span>
  );
}

/** A small line of text while it loads. */
export function LoadingNote({ children, Words, digits }: LoadingTextProps) {
  return (
    <p className="meta">
      <LoadingText Words={Words} digits={digits}>
        {children}
      </LoadingText>
    </p>
  );
}

/** The key of the decisions of the Copom. A loading page has no drawing to say which of its two texts fits, so `rate-pages.css` and the sheet of each page name the windows where it shows signs. */
export function LoadingDecisionKey({ sample, opening, Text = LoadingText }: ComponentProps<typeof DecisionKey>) {
  return <DecisionKey sample={sample} opening={opening} Text={Text} />;
}

/** The heights of the loaded chart, in the windows where it has them. */
type LoadingPlotProps = {
  /** In a window over 1100 px wide, and in every one without a height of its own. */
  height: number;
  /** From 600 to 1100 px. */
  mediumHeight?: number;
  /** Under 600 px. */
  phoneHeight?: number;
  /** The least height beside another card, for a chart whose style follows that card. */
  leastHeight?: number;
  /** What the texts of the card take from its height, for a chart whose style follows the card. */
  textsHeight?: number;
  /** Takes the room left in a card that is taller than its own content, as a chart does that ends with the card beside it. */
  fillsCard?: boolean;
};

function pixels(length: number | undefined): string | undefined {
  return length === undefined ? undefined : `${length}px`;
}

/** A grey block with the height of a chart in every window. */
export function LoadingPlot({ height, mediumHeight = height, phoneHeight = height, leastHeight, textsHeight, fillsCard }: LoadingPlotProps) {
  const style = {
    "--loading-plot-height": pixels(height),
    "--loading-plot-medium-height": pixels(mediumHeight),
    "--loading-plot-phone-height": pixels(phoneHeight),
    "--loading-plot-least-height": pixels(leastHeight),
    "--loading-plot-texts-height": pixels(textsHeight),
    flexGrow: fillsCard ? 1 : undefined,
  } as CSSProperties;
  return <span className="loading-bar loading-plot" aria-hidden="true" style={style} />;
}

/** The strip of five numbers while it loads. The sample texts set the size of each bar. */
export function LoadingNumbers({ figures }: { figures: RateFigure[] }) {
  return (
    <RateNumbers
      figures={figures.map(({ name, value, changes, notes }) => ({
        name: <LoadingText digits="tabular">{name}</LoadingText>,
        value: <LoadingText>{value}</LoadingText>,
        changes: changes && <LoadingText digits="proportional">{changes}</LoadingText>,
        notes: notes.map((note) => (
          <LoadingText key={note} digits="proportional">
            {note}
          </LoadingText>
        )),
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
export function LoadingButtons({ names, digits }: { names: readonly string[]; digits?: HiddenDigits }) {
  return names.map((name) => (
    <LoadingButton key={name} digits={digits}>
      {name}
    </LoadingButton>
  ));
}

type LoadingSelectProps = {
  id?: string;
  options: string[];
  /** The options are public names that are right. The browser then sizes the list by them, and they are no text of the page. */
  areTrueNames?: boolean;
};

/** The select of the browser, which is as wide as its longest option. It takes the tabular digits of the page, unless its options are true names. */
export function LoadingSelect({ id, options, areTrueNames }: LoadingSelectProps) {
  return (
    <select id={id} disabled>
      {options.map((option, index) => (areTrueNames ? <option key={index} label={option} /> : <option key={index}>{withHiddenDigits(option, "tabular")}</option>))}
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

/** A button is as wide as its text, so each digit keeps its width and the buttons after it stay in place. */
function LoadingButton({ id, sample, digits = "proportional", children }: { id?: string; sample?: ReactNode; digits?: HiddenDigits; children: string }) {
  return (
    <button type="button" id={id} disabled>
      {sample}
      <LoadingText digits={digits}>{children}</LoadingText>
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
