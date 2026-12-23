"use client";

import { useState } from "react";
import { MAX_COMPARED_BONDS, othersWith, othersWithout } from "../domain/treasury-bonds-query";
import { Choice } from "./choice";
import { useUrlField } from "./url-controls";

/** Adds one more bond of the same type to the chart of rates, and says why when no other fits. */
export function BondPicker({ choices, comparedCount }: { choices: [key: string, name: string][]; comparedCount: number }) {
  const update = useUrlField();
  const [pickedKey, setPickedKey] = useState("");
  // A bond that was just added leaves the list, and then the first one left is offered.
  const [key, name] = choices.find(([choice]) => choice === pickedKey) ?? choices[0] ?? ["", "sem outro título"];
  const isFull = comparedCount >= MAX_COMPARED_BONDS;
  const isUnavailable = isFull || !choices.length;
  return (
    <div className="control" id="history-comparison">
      <div>Comparar com outro título</div>
      <Choice label="Comparar com outro título" value={key} options={choices} onChange={setPickedKey} triggerText={name} disabled={isUnavailable} />
      <button type="button" id="add" disabled={isUnavailable} onClick={() => update("others", (requested) => othersWith(requested, key))}>
        Adicionar
      </button>
      <span className="meta" id="limit" role="status">
        {isFull ? "Máximo de quatro títulos. Tire um para acrescentar outro." : "Até quatro títulos do mesmo tipo."}
      </span>
    </div>
  );
}

/** Takes one bond out of the chart of rates. */
export function RemoveBondButton({ bondKey, name }: { bondKey: string; name: string }) {
  const update = useUrlField();
  return (
    <button type="button" aria-label={`Tirar ${name}`} onClick={() => update("others", (requested) => othersWithout(requested, bondKey))}>
      Tirar
    </button>
  );
}
