import type { CurveView } from "../domain/curve-query";
import { DayControl } from "./day-control";
import { RateOptions } from "./rate-options";

const VIEW_OPTIONS: [CurveView, string][] = [
  ["three", "Três curvas, um dia"],
  ["many", "Uma curva, várias datas"],
];

/** Where the controls stand: above the results on a wide screen, under the chart on a narrow one, or above on both when there is no chart. */
type Place = "wide" | "narrow" | "both";
const PLACE_CLASSES: Record<Place, string> = { wide: "controls wide-controls", narrow: "controls narrow-controls", both: "controls" };

/** The day and the view. The page writes them in two places, and the style sheet shows one, so that nothing moves when the page becomes interactive. */
export function CurveControls({ view, place }: { view: CurveView; place: Place }) {
  return (
    <div className={PLACE_CLASSES[place]}>
      <DayControl fieldName="Dia da curva" placeholder="dd/mm/aaaa" id={place === "narrow" ? "day-under-chart" : "day"} />
      <div className="control">
        <span>Vista</span>
        <RateOptions field="view" label="Vista" value={view} options={VIEW_OPTIONS} />
      </div>
    </div>
  );
}
