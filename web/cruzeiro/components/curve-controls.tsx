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

/** Where the controls stand: above the results on a wide screen, under the chart on a narrow one, or above on both when there is no chart. */
type Place = "wide" | "narrow" | "both";
const PLACE_CLASSES: Record<Place, string> = { wide: "controls wide-controls", narrow: "controls narrow-controls", both: "controls" };

/** The source, the day and the view. The page writes them in two places, and the style sheet shows one, so that nothing moves when the page becomes interactive. */
export function CurveControls({ source, view, place }: { source: CurveSource; view: CurveView; place: Place }) {
  return (
    <div className={PLACE_CLASSES[place]}>
      <div className="control">
        <span>Fonte</span>
        <RateOptions field="source" label="Fonte" value={source} options={SOURCE_OPTIONS} clears={FIELDS_OF_A_SOURCE} />
      </div>
      <DayControl fieldName="Dia da curva" placeholder="dd/mm/aaaa" id={place === "narrow" ? "day-under-chart" : "day"} />
      <div className="control">
        <span>Vista</span>
        <RateOptions field="view" label="Vista" value={view} options={VIEW_OPTIONS} />
      </div>
    </div>
  );
}
