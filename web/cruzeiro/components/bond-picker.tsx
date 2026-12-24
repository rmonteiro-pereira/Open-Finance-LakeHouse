"use client";

import { useState } from "react";
import { listWith, listWithout } from "../domain/rate-page-query";
import { MAX_COMPARED_BONDS, MAX_OTHER_BONDS } from "../domain/treasury-bonds-query";
import { NativeChoice } from "./native-choice";
import { useUrlField } from "./url-controls";

const ADD_BUTTON_ID = "add";
const LIMIT_NOTE_ID = "limit";

/** What the box says when every bond of the type is on the chart. */
const NO_OTHER_BOND: [key: string, name: string][] = [["", "sem outro título"]];

/** Adds one more bond of the same type to the chart of rates, and says why when no other fits. */
export function BondPicker({ choices, comparedCount }: { choices: [key: string, name: string][]; comparedCount: number }) {
  const update = useUrlField();
  const [pickedKey, setPickedKey] = useState("");
  // A bond that was just added leaves the list, and then the first one left is offered.
  const offered = choices.length ? choices : NO_OTHER_BOND;
  const [key] = offered.find(([choice]) => choice === pickedKey) ?? offered[0];
  const isFull = comparedCount >= MAX_COMPARED_BONDS;
  const isUnavailable = isFull || !choices.length;
  function addPicked() {
    if (!isUnavailable) update("others", (requested) => listWith(requested, "others", key, MAX_OTHER_BONDS));
  }
  return (
    <div className="control" id="history-comparison">
      <div>Comparar com outro título</div>
      <NativeChoice id="add-bond" label="Comparar com outro título" value={key} options={offered} onChange={setPickedKey} disabled={isUnavailable} />
      {/* The button stays reachable when nothing fits, so that adding the last bond does not drop the keyboard focus. */}
      <button type="button" id={ADD_BUTTON_ID} aria-disabled={isUnavailable || undefined} data-unavailable={isUnavailable || undefined} aria-describedby={LIMIT_NOTE_ID} onClick={addPicked}>
        Adicionar
      </button>
      <span className="meta" id={LIMIT_NOTE_ID} role="status">
        {isFull ? "Máximo de quatro títulos. Tire um para acrescentar outro." : "Até quatro títulos do mesmo tipo."}
      </span>
    </div>
  );
}

/** Takes one bond out of the chart of rates. Its card goes away with this button, so the focus moves to the picker, where the bond can be added again. */
export function RemoveBondButton({ bondKey, name }: { bondKey: string; name: string }) {
  const update = useUrlField();
  function removeBond() {
    update("others", (requested) => listWithout(requested, "others", bondKey));
    document.getElementById(ADD_BUTTON_ID)?.focus();
  }
  return (
    <button type="button" aria-label={`Tirar ${name}`} onClick={removeBond}>
      Tirar
    </button>
  );
}
