import { z } from "zod";
import type { Mart } from "../../server/snapshot";

/** A date column of a published table, which the Parquet reader gives as a Date. */
export const publishedDate = z.preprocess((value) => (value instanceof Date ? value.toISOString().slice(0, 10) : value), z.iso.date());

/** Accept a table only when it is open, downloadable and built from exactly these series, in any order. */
export function isOpenMart(mart: Mart, name: string, inputs: string[]): boolean {
  const published = mart.inputs ?? [];
  return mart.name === name && mart.redistribution === "open" && mart.download === true && published.length === inputs.length && inputs.every((input) => published.includes(input));
}
