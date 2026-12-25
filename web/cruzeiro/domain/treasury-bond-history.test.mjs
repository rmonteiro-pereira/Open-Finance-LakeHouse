import { expect, test } from "bun:test";
import { decodeBondHistory, encodeBondHistory } from "./treasury-bond-history";

test("bond history keeps every rate, price and missing history on its original day", () => {
  const history = { days: ["2026-12-24", "2026-12-28", "2027-01-04"], rates: [[7.25, null, 7.5], null, [Math.PI, 7, 7.25]], prices: [800, 801.23, null] };
  expect(decodeBondHistory(encodeBondHistory(history))).toEqual(history);
});
