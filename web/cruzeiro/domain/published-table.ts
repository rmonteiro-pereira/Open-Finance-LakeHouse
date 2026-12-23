import { z } from "zod";
import type { Mart } from "../../server/snapshot";

/** A date column of a published table, which the Parquet reader gives as a Date. */
export const publishedDate = z.preprocess((value) => (value instanceof Date ? value.toISOString().slice(0, 10) : value), z.iso.date());

/** Accept rows that the publisher released for the site alone: derived, no download, and from one series. */
export function isSiteSlice(mart: Mart, name: string, source: string): boolean {
  return mart.name === name && mart.redistribution === "derived" && mart.download === false && mart.inputs?.length === 1 && mart.inputs[0] === source;
}

/** Accept a table only when it is open, downloadable and built from exactly these series, in any order. */
export function isOpenMart(mart: Mart, name: string, inputs: string[]): boolean {
  const published = mart.inputs ?? [];
  return mart.name === name && mart.redistribution === "open" && mart.download === true && published.length === inputs.length && inputs.every((input) => published.includes(input));
}

/** How the site reads one published table: which licence it must have, the columns it asks for, and the check of each row. */
export type PublishedTable<Row> = {
  isPublished: (mart: Mart) => boolean;
  columns: string[];
  parse: (rows: Record<string, unknown>[]) => Row[];
};

/** Equality predicate pushed into the Parquet scan before any row objects are built. */
export type RowFilter = { column: "date" | "bond_key" | "trade_date" | "symbol"; value: string | Date };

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
