import { expect, test } from "bun:test";
import { changeBarsDrawing } from "./chart-bars";

const settings = { dateDomain: ["2027-01-01", "2031-01-01"], margins: { left: 52, right: 12 }, title: "Variação · pontos-base", subtitle: "contra 21/11/26" };
const changes = [
  ["2027-01-01", 40],
  ["2029-01-01", -20],
  ["2031-01-01", 0],
];

function drawingOf(values, width = 841) {
  return changeBarsDrawing(width, { ...settings, changes: values });
}

function shapes(drawing, tag, matches = {}) {
  return drawing.children.filter((item) => item.tag === tag && Object.entries(matches).every(([name, value]) => item.attributes[name] === value));
}

function changeTexts(drawing) {
  return shapes(drawing, "text", { "font-size": 10 });
}

/** The top and bottom of each bar, from the corners of its path. */
function barEnds(drawing) {
  return shapes(drawing, "path").map((path) => {
    const heights = [...path.attributes.d.matchAll(/[ML][\d.]+ ([\d.]+)/g)].map((match) => Number(match[1]));
    return [Math.min(...heights), Math.max(...heights)];
  });
}

test("each bar goes from zero to its change and has the change written beyond its end", () => {
  const drawing = drawingOf(changes);
  const [zero] = shapes(drawing, "line", { stroke: "var(--d-axis)" });
  const zeroY = zero.attributes.y1;
  const [rise, cut, same] = barEnds(drawing);
  expect(rise[1]).toBeCloseTo(zeroY, 9);
  expect(cut[0]).toBeCloseTo(zeroY, 9);
  expect(rise[1] - rise[0]).toBeCloseTo(2 * (cut[1] - cut[0]), 9);
  expect(same[1] - same[0]).toBeCloseTo(1, 9);
  const texts = changeTexts(drawing);
  expect(texts.map((text) => text.text)).toEqual(["+40", "−20", "0"]);
  expect(texts[0].attributes.y).toBeLessThan(rise[0]);
  expect(texts[1].attributes.y).toBeGreaterThan(cut[1]);
  expect(texts.map((text) => text.attributes.x)).toEqual([52, expect.any(Number), 829]);
});

test("changes of near dates never touch, and the drawing grows to hold them", () => {
  const near = Array.from({ length: 12 }, (_, index) => [`2027-${String(index + 1).padStart(2, "0")}-01`, index % 2 ? -100 - index : 100 + index]);
  for (const width of [332, 841]) {
    const drawing = drawingOf(near, width);
    const texts = changeTexts(drawing);
    texts.forEach((text, index) => {
      const touching = texts.slice(index + 1).filter((other) => {
        const besideX = Math.abs(other.attributes.x - text.attributes.x) < (other.text.length + text.text.length) * 3;
        return besideX && Math.abs(other.attributes.y - text.attributes.y) < 12;
      });
      expect(touching).toEqual([]);
      expect(text.attributes.y).toBeGreaterThanOrEqual(52 - 1e-9);
      expect(text.attributes.y).toBeLessThan(drawing.attributes.height);
    });
  }
});

test("one bar, or bars without any change, are drawn at real positions", () => {
  for (const values of [[["2027-01-01", 12]], [["2027-01-01", 0], ["2029-01-01", 0]]]) {
    const drawing = drawingOf(values);
    expect(JSON.stringify(drawing)).not.toMatch(/NaN|null|Infinity/);
    expect(drawing.attributes.height).toBe(210);
  }
});

test("the drawing tells its changes to people who hear it", () => {
  expect(drawingOf(changes).attributes["aria-label"]).toBe("Variação · pontos-base, contra 21/11/26. jan/27: +40, jan/29: −20, jan/31: 0");
});
