import type { CurveView } from "../domain/curve-query";
import { SOURCE_TEXTS } from "../domain/curve-source-texts";
import { CURVE_SOURCES, type CurveSource } from "../domain/rate-curve";
import { DayControl } from "./day-control";
import { RateOptions } from "./rate-options";

const VIEW_OPTIONS: [CurveView, string][] = [
  ["three", "Três curvas, um dia"],
  ["many", "Uma curva, várias datas"],
];

const SOURCE_OPTIONS = CURVE_SOURCES.map((source): [CurveSource, string] => [source, SOURCE_TEXTS[source].name]);
/** Each source has its own days and its own bonds or contracts, so another one opens on its last day. */
const FIELDS_OF_A_SOURCE = ["day", "pinned", "curve"];

/** The id of the date field in each place where the controls stand. */
export const DAY_FIELD_IDS = { wide: "day", narrow: "day-under-chart" };

type CurveControlsProps = {
  source: CurveSource;
  view: CurveView;
  /** Above the results on a wide screen, or under the chart on a narrow one. */
  place: "wide" | "narrow";
  /** A source without any published day has no day and no view to choose, only another source. */
  hasDays: boolean;
};

/** The source, the day and the view. The page writes them in two places, and the style sheet shows one, so that nothing moves when the page becomes interactive. */
export function CurveControls({ source, view, place, hasDays }: CurveControlsProps) {
  return (
    <div className={`controls ${place}-controls`}>
      <div className="control">
        <span>Fonte</span>
        <RateOptions field="source" label="Fonte" value={source} options={SOURCE_OPTIONS} clears={FIELDS_OF_A_SOURCE} />
      </div>
      {hasDays && <DayControl fieldName="Dia da curva" placeholder="dd/mm/aaaa" id={DAY_FIELD_IDS[place]} />}
      {hasDays && (
        <div className="control">
          <span>Vista</span>
          <RateOptions field="view" label="Vista" value={view} options={VIEW_OPTIONS} />
        </div>
      )}
    </div>
  );
}
