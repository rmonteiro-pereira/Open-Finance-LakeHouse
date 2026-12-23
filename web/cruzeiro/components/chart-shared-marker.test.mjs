import { expect, test } from "bun:test";
import { onTestPage, PageElement } from "../test-support/page-elements.mjs";
import { drawSeriesChart } from "./chart-rendering";
import { chartSettings } from "./chart-settings";
import { createSharedMarker } from "./chart-shared-marker";

const days = ["2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18"];

/** The rate and the price of one bond, with different margins. */
function drawn(sharedMarker, { width = 600, left = 54, points = days.map((day, index) => [day, 12 + index]) } = {}, plot = new PageElement("div", width)) {
  const line = { key: "taxa", name: "Taxa", unit: "percent", points };
  const settings = chartSettings({ title: "Título", lines: [line], measures: { margins: { left, right: 18 } }, annotations: { endLabels: { placement: "none" } } });
  const endLink = drawSeriesChart(plot, settings, { sharedMarker });
  const [svg, tip] = plot.children;
  const [pointerLine, marker] = svg.children.slice(-2);
  return { plot, tip, pointerLine, marker, endLink };
}

function press(plot, key) {
  plot.onkeydown({ key, preventDefault() {} });
}

function visibility({ attributes }) {
  return attributes.visibility;
}

/** Where a day is between the first and the last one, from the margins of the chart. */
function placeOf(index, { width = 600, left = 54 } = {}) {
  return left + (index / (days.length - 1)) * (width - 18 - left);
}

test("reading one chart marks the same date in the other, at its own place", () => {
  onTestPage(() => {
    const shared = createSharedMarker();
    const rate = drawn(shared);
    const price = drawn(shared, { width: 400, left: 76 });
    press(rate.plot, "Home");
    press(rate.plot, "ArrowRight");
    expect(visibility(price.marker)).toBe("visible");
    expect(Number(price.marker.attributes.x1)).toBeCloseTo(placeOf(1, { width: 400, left: 76 }), 6);
    expect(price.tip.hidden).toBe(true);
    expect(visibility(rate.marker)).toBe("hidden");
    press(price.plot, "End");
    expect(Number(rate.marker.attributes.x1)).toBeCloseTo(placeOf(4), 6);
  });
});

test("the marker of the other chart hides when the reading ends, and at a date the other chart does not have", () => {
  onTestPage(() => {
    const shared = createSharedMarker();
    const rate = drawn(shared);
    const price = drawn(shared, { points: days.slice(2).map((day) => [day, 900]) });
    press(rate.plot, "End");
    expect(visibility(price.marker)).toBe("visible");
    press(rate.plot, "Home");
    expect(visibility(price.marker)).toBe("hidden");
    press(rate.plot, "End");
    rate.plot.onblur();
    expect(visibility(price.marker)).toBe("hidden");
  });
});

test("a chart that is drawn again goes on following, and one that is gone does not", () => {
  onTestPage(() => {
    const shared = createSharedMarker();
    const rate = drawn(shared);
    const price = drawn(shared);
    const again = drawn(shared, {}, price.plot);
    price.endLink();
    press(rate.plot, "End");
    expect(visibility(again.marker)).toBe("visible");
    expect(visibility(price.marker)).toBe("hidden");
    again.endLink();
    press(rate.plot, "Home");
    expect(Number(again.marker.attributes.x1)).toBeCloseTo(placeOf(4), 6);
  });
});

test("a chart that goes away while it is read takes its mark out of the others", () => {
  onTestPage(() => {
    const shared = createSharedMarker();
    const rate = drawn(shared);
    const price = drawn(shared);
    press(rate.plot, "End");
    rate.endLink();
    expect(visibility(price.marker)).toBe("hidden");
  });
});

test("the chart that is read hides the mark it had from another one, and keeps its own date when the other stops being read", () => {
  onTestPage(() => {
    const shared = createSharedMarker();
    const rate = drawn(shared);
    const price = drawn(shared);
    press(rate.plot, "End");
    expect(visibility(price.marker)).toBe("visible");
    press(price.plot, "Home");
    expect(visibility(price.marker)).toBe("hidden");
    expect(Number(rate.marker.attributes.x1)).toBeCloseTo(placeOf(0), 6);
    rate.plot.onblur();
    expect(visibility(rate.marker)).toBe("visible");
  });
});

test("a chart without a shared marker has no link to end and no further line", () => {
  onTestPage(() => {
    const { endLink, marker, pointerLine } = drawn(undefined);
    expect(endLink).toBeUndefined();
    expect(marker.attributes.visibility).toBe("hidden");
    expect(pointerLine.attributes.visibility).toBeUndefined();
  });
});
