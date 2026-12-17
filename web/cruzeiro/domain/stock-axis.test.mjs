import { expect, test } from "bun:test";
import { TAG_CLEARANCE_PIXELS, axisLabels } from "./stock-axis";

const format = (price) => price.toFixed(2).replace(".", ",");
const rowOf = (price) => 400 - price * 5;

test("a tick under the last-price tag is left empty and the others stay", () => {
  expect(axisLabels([30, 40, 50, 60], 38.91, rowOf, format)).toEqual(["30,00", "", "50,00", "60,00"]);
});

test("a tick just outside the tag's reach is kept", () => {
  const lastClose = 40 + (TAG_CLEARANCE_PIXELS + 1) / 5;
  expect(axisLabels([40], lastClose, rowOf, format)).toEqual(["40,00"]);
});

test("before the axis has a layout every label is kept", () => {
  expect(axisLabels([30, 40], 38.91, () => null, format)).toEqual(["30,00", "40,00"]);
});
