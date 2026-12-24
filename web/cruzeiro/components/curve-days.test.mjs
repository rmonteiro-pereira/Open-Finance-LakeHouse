import { expect, test } from "bun:test";
import { addressesAfterClicks, buttonKeys } from "../test-support/browser-address.mjs";
import { CurveDays } from "./curve-days";

/** One day of a curve without any rate, so that only the controls are drawn. */
function curveOf(curve, chosenKey) {
  return { curve, chosenKey, lines: [{ day: "2030-12-20", points: [] }], distances: [], pinned: [], missing: "", emptyReason: "Sem dado.", tableNote: "" };
}

test("the buttons of the curves stay the same when another curve shows another bond, so the one in use keeps the focus", () => {
  const nominal = buttonKeys(CurveDays, curveOf("nominal", "LTN:2032-01-01"));
  expect(nominal.length).toBeGreaterThan(3);
  expect(buttonKeys(CurveDays, curveOf("real", "NTN-B Principal:2035-05-15"))).toEqual(nominal);
  expect(buttonKeys(CurveDays, curveOf("real", ""))).toEqual(nominal);
});

test("another curve asks for the bond on screen too, and the curve on screen asks for nothing", () => {
  const chosen = curveOf("real", "NTN-B Principal:2035-05-15");
  const query = { view: "many", curve: "real,NTN-B Principal:2035-05-15" };
  const [address, ...others] = addressesAfterClicks(CurveDays, chosen, ["Inflação implícita"], { query });
  expect(new URLSearchParams(address.split("?")[1]).get("curve")).toBe("implied,NTN-B Principal:2035-05-15");
  expect(others).toEqual([]);
  expect(addressesAfterClicks(CurveDays, chosen, ["Juro real"], { query })).toEqual([]);
});
