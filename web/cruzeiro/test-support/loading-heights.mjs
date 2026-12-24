// The charts of a loading page have the heights of the loaded ones, so nothing below them moves when the data arrives.
import { expect } from "bun:test";
import { windowMeasures } from "../components/chart-settings";

/** `charts` has the properties of the loaded charts, in the order of the page. Over 1100 px a chart may follow the card beside it, which only a browser can measure. */
export function expectLoadingHeights(loadingHtml, charts) {
  const styles = [...loadingHtml.matchAll(/loading-plot"[^>]*style="([^"]*)"/g)].map(([, style]) => style);
  const heightsOf = (kind) => styles.map((style) => Number(style.match(new RegExp(`--loading-plot-${kind}-height:(\\d+)px`))[1]));
  for (const kind of ["medium", "phone"]) expect([kind, heightsOf(kind)]).toEqual([kind, charts.map((chart) => windowMeasures(chart, kind).height)]);
}
