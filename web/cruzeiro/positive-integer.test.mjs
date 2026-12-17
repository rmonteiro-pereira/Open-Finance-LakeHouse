import { expect, test } from "bun:test";
import { positiveInteger } from "./positive-integer.mjs";

test("an unset setting uses the fallback", () => {
  expect(positiveInteger("CACHE", 600, {})).toBe(600);
});

test("a whole number above zero is used", () => {
  expect(positiveInteger("CACHE", 600, { CACHE: "40" })).toBe(40);
});

test("empty, zero, negative, decimal and non-numeric text are refused by name", () => {
  for (const text of ["", "0", "-5", "1.5", "ten", "40s"]) {
    expect(() => positiveInteger("CACHE", 600, { CACHE: text })).toThrow(/CACHE must be a whole number above zero/);
  }
});
