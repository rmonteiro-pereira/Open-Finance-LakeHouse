"use client";

import { useCallback, useState, type ReactNode } from "react";
import { matchesSearch, type SearchableEntry } from "../domain/search-match";
import type { ComparedSeries } from "../domain/comparison";
import { ChartPlot } from "./chart-plot";
import { useUrlField } from "./url-controls";

/** Comparison search and removal update the selected keys in the URL. */
export function ComparisonSearch({ options, selected }: { options: SearchableEntry[]; selected: string[] }) {
  const [query, setQuery] = useState("");
  const update = useUrlField();
  const found = options.filter((item) => !selected.includes(item.key) && matchesSearch(item, query));
  function add(key: string) {
    update("selected", [...selected, key].join(","));
    setQuery("");
  }
  return (
    <div>
      <label className="search comparison-search">
        <input aria-label="Adicionar série à comparação" placeholder="Adicionar série à comparação" value={query} onChange={(event) => setQuery(event.target.value)} />
        <kbd>/</kbd>
      </label>
      {query && (
        <div className="card" role="region" aria-label="Séries encontradas">
          {found.map((item) => (
            <button className="btn" key={item.key} onClick={() => add(item.key)}>
              {item.label}
            </button>
          ))}
          {!found.length && <p>Nenhuma série encontrada.</p>}
        </div>
      )}
    </div>
  );
}
/** Remove a selected series without saving any personal state. */
export function RemoveComparison({ seriesKey, name, selected }: { seriesKey: string; name: string; selected: string[] }) {
  const update = useUrlField();
  function remove() {
    update("selected", selected.filter((key) => key !== seriesKey).join(",") || "none");
  }
  return (
    <button className="x" aria-label={`Retirar ${name}`} onClick={remove}>
      ×
    </button>
  );
}
/** URL-backed mode keeps the exact approved segmented control. */
export function ComparisonMode({ value }: { value: string }) {
  const update = useUrlField();
  function keyboard(event: React.KeyboardEvent, mode: string) {
    if (["Enter", " "].includes(event.key)) {
      event.preventDefault();
      update("mode", mode);
    }
  }
  return (
    <div className="seg">
      {["Base 100", "Variação %"].map((mode) => (
        <span key={mode} role="button" tabIndex={0} data-mode={mode} data-on={value === mode ? "" : undefined} onClick={() => update("mode", mode)} onKeyDown={(event) => keyboard(event, mode)}>
          {mode}
        </span>
      ))}
    </div>
  );
}

/** Toggle the approved series highlight while retaining it in the shared URL. */
export function HighlightComparison({ seriesKey, active, children }: { seriesKey: string; active: boolean; children: ReactNode }) {
  const update = useUrlField();
  function highlight() {
    update("highlight", active ? "" : seriesKey);
  }
  function keyboard(event: React.KeyboardEvent) {
    if (!["Enter", " "].includes(event.key)) return;
    event.preventDefault();
    highlight();
  }
  return (
    <div role="button" tabIndex={0} data-focus={seriesKey} aria-pressed={active} onClick={highlight} onKeyDown={keyboard}>
      {children}
    </div>
  );
}

/** Keep a fixed plot box until the selected comparison can be drawn. */
export function ComparisonChart({ items, mode, highlight, firstDrawing }: { items: ComparedSeries[]; mode: string; highlight: string; firstDrawing?: string }) {
  const load = useCallback(async () => {
    const { drawComparison } = await import("./comparison-chart");
    return (host: HTMLDivElement) => drawComparison(host, items, mode, highlight);
  }, [items, mode, highlight]);
  return <ChartPlot className="plot" data-chart="comparison" data-reserve load={load} firstDrawing={firstDrawing} />;
}

export function ComparisonRisk({ items }: { items: ComparedSeries[] }) {
  const load = useCallback(async () => {
    const { drawComparisonRisk } = await import("./comparison-chart");
    return (host: HTMLDivElement) => drawComparisonRisk(host, items);
  }, [items]);
  if (!items.some((item) => item.total !== null && item.volatility !== null)) {
    return <div className="plot" data-chart="risk">dados insuficientes</div>;
  }
  return <ChartPlot className="plot" data-chart="risk" data-reserve load={load} />;
}
