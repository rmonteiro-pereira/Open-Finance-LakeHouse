import { z } from "zod";
import type { Mart } from "../../server/snapshot";

/** A date column of a published table, which the Parquet reader gives as a Date. */
export const publishedDate = z.preprocess((value) => (value instanceof Date ? value.toISOString().slice(0, 10) : value), z.iso.date());

/** Whether a table is built from exactly these series, in any order. */
function hasInputs({ inputs = [] }: Mart, expected: string[]): boolean {
  return inputs.length === expected.length && expected.every((input) => inputs.includes(input));
}

/** Accept rows that the publisher released for the site alone: derived, no download, and from exactly these series. */
export function isSiteSlice(mart: Mart, name: string, ...sources: string[]): boolean {
  return mart.name === name && mart.redistribution === "derived" && mart.download === false && hasInputs(mart, sources);
}

/** Accept a table only when it is open, downloadable and built from exactly these series, in any order. */
export function isOpenMart(mart: Mart, name: string, inputs: string[]): boolean {
  return mart.name === name && mart.redistribution === "open" && mart.download === true && hasInputs(mart, inputs);
}

/** How the site reads one published table: which licence it must have, the columns it asks for, and the check of each row. */
export type PublishedTable<Row> = {
  isPublished: (mart: Mart) => boolean;
  columns: string[];
  parse: (rows: Record<string, unknown>[]) => Row[];
};

/** Equality predicate pushed into the Parquet scan before any row objects are built. */
export type RowFilter = { column: "date" | "bond_key" | "trade_date" | "symbol" | "survey_date" | "meeting"; value: string | Date };

/** Physical matches within a projected column, including Parquet dates decoded as Date objects. */
export function matchingRows(values: ArrayLike<unknown>, expected: string | Date): number[] {
  const indexes: number[] = [];
  const target = expected instanceof Date ? expected.getTime() : expected;
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    const comparable = value instanceof Date ? value.getTime() : value;
    if (comparable === target) indexes.push(index);
  }
  return indexes;
}
