import { COPOM_DISTANCES, type CopomChoices, type CopomView } from "../domain/copom-query";
import { DayControl } from "./day-control";
import { RateOptions } from "./rate-options";

export const COPOM_VIEW_OPTIONS: [CopomView, string][] = [
  ["one", "Focus e DI, um dia"],
  ["many", "Uma previsão, várias datas"],
];

/** The day, the view, and the day that the chances are compared with. */
export function CopomControls({ view, chanceDistance }: Pick<CopomChoices, "view" | "chanceDistance">) {
  return (
    <div className="controls" id="copom-controls">
      <DayControl fieldName="Dia das previsões" />
      <div className="control">
        <span>Vista</span>
        <RateOptions id="copom-views" field="view" label="Vista" value={view} options={COPOM_VIEW_OPTIONS} />
      </div>
      <div className="control">
        <span>Comparar chances com</span>
        <RateOptions field="chances" label="Comparar chances com" value={chanceDistance} options={COPOM_DISTANCES} />
      </div>
    </div>
  );
}
