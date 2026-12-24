// The effects of a chart in the order in which React runs them, without a browser. Every timer waits here, so what happens before one happens before the browser paints.
import { expect, mock } from "bun:test";

const timers = [];
globalThis.window = { setTimeout: (run) => timers.push(run) };
/** Runs the paints that wait for their turn, and those that they add. */
function runTimers() {
  while (timers.length) timers.shift()();
}
let nearViewport = () => {};
globalThis.IntersectionObserver = class {
  constructor(callback) {
    this.callback = callback;
  }
  observe() {
    nearViewport = () => this.callback([{ isIntersecting: true, intersectionRect: { width: 600 } }]);
  }
  disconnect() {
    nearViewport = () => {};
  }
};
globalThis.ResizeObserver = class {
  observe() {}
  disconnect() {}
};

const refs = [];
const effects = { layout: [], passive: [] };
let place;
function useRef(value) {
  return (refs[place.ref++] ??= { current: value });
}
/** Runs an effect again when one of its dependencies changes, after the end of the one before. */
function effectOf(kind) {
  return (run, dependencies) => {
    const index = place[kind]++;
    const last = effects[kind][index];
    if (last && dependencies.every((value, at) => value === last.dependencies[at])) return;
    place.due[kind].push(() => {
      last?.end?.();
      effects[kind][index] = { dependencies, end: run() };
    });
  };
}
mock.module("react", () => ({ useRef, useState: (value) => [value], useLayoutEffect: effectOf("layout"), useEffect: effectOf("passive") }));
const { useVisiblePlot } = await import("../components/chart-plot");

const plot = { clientWidth: 600, children: [] };
const drawn = [];
/** A renderer in memory, which draws one shape in the place of the one before. */
function rendererOf(name) {
  return async () => (element) => {
    drawn.push(name);
    element.children = [{ name, style: {} }];
  };
}
/** One drawing of the page. `measureNeighbours` runs where the cards around the chart measure each other. */
function ChartPage(load, reservedHeights, measureNeighbours = () => {}) {
  place = { ref: 0, layout: 0, passive: 0, due: { layout: [], passive: [] } };
  useVisiblePlot(load, true, reservedHeights).current = plot;
  for (const run of place.due.layout) run();
  measureNeighbours();
  for (const run of place.due.passive) run();
}
const promisesDone = () => new Promise((resolve) => setImmediate(resolve));
const isInFlow = () => plot.children.every(({ style }) => style.position !== "absolute");

ChartPage(rendererOf("nineteen bonds"), "1290");
nearViewport();
await promisesDone();
expect(drawn).toEqual([]);
runTimers();
expect(drawn).toEqual(["nineteen bonds"]);

// The new rows come first, still with the old height. The cards are measured, and the chart gets its new height in the same turn.
ChartPage(rendererOf("eleven bonds, old height"), "1290", () => expect(isInFlow()).toBe(true));
ChartPage(rendererOf("eleven bonds"), "876", () => expect(isInFlow()).toBe(false));
await promisesDone();
expect(drawn).toEqual(["nineteen bonds", "eleven bonds"]);
expect(isInFlow()).toBe(true);
expect(timers).toHaveLength(0);

// A chart that keeps its height still waits for its turn, as on the other pages.
ChartPage(rendererOf("another day"), "876", () => expect(isInFlow()).toBe(true));
nearViewport();
await promisesDone();
expect(drawn).toHaveLength(2);
runTimers();
expect(drawn.at(-1)).toBe("another day");
