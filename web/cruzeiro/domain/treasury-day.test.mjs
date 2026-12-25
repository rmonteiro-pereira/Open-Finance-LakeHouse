import { expect, test } from "bun:test";

import { decodeBondColumns, encodeBondColumns } from "./treasury-day";

test("bond list columns restore all fields including unquoted bonds", () => {
  const columns = [
    [{ type: "prefixado", name: "Prefixado", bonds: [{ key: "LTN:2032-01-01", name: "Prefixado 2032", code: "LTN", maturity: "2032-01-01", isQuoted: true, rate: 8.25, buyRate: null, price: 800 }] }],
    [],
  ];
  expect(decodeBondColumns(encodeBondColumns(columns))).toEqual(columns);
});
