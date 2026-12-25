import { expect, test } from "bun:test";
import { decodeDecimalColumn, encodeDecimalColumn } from "./decimal-columns";

test("published columns preserve decimals, null positions, negative values and unscalable precision", () => {
  for (const values of [
    [],
    [null],
    [-0, 0],
    [null, 0, 12.34, 12.35, null, -1.25, 0],
    [Math.PI, 1 / 3, Number.MAX_VALUE, -0, Number.MAX_SAFE_INTEGER, -Number.MAX_SAFE_INTEGER],
    Array.from({ length: 100 }, (_, index) => (700 + index) / 100),
  ]) {
    const result = decodeDecimalColumn(encodeDecimalColumn(values));
    expect(result).toEqual(values);
    expect(result.map((value, index) => Object.is(value, values[index]))).not.toContain(false);
  }
});

test("decimal differences share an exact integer unit while preserving their first offset", () => {
  const values = Array.from({ length: 1250 }, (_, index) => (index % 17 === 0 ? null : Number((4.12345678 + (index % 101) / 100).toFixed(8))));
  const encoded = encodeDecimalColumn(values);
  expect(typeof encoded).toBe("string");
  expect(encoded.length).toBeLessThan(4000);
  expect(decodeDecimalColumn(encoded)).toEqual(values);
});
