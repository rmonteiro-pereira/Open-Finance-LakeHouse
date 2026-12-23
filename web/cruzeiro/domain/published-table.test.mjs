import { expect, test } from "bun:test";
import { isOpenMart, isSiteSlice, matchingRows, publishedDate } from "./published-table";

const mart = { name: "mart_a", redistribution: "open", download: true, inputs: ["one", "two"] };

test("an open table is accepted only with its own name, licence and inputs", () => {
  expect(isOpenMart(mart, "mart_a", ["two", "one"])).toBe(true);
  for (const change of [{ name: "mart_b" }, { redistribution: "derived" }, { download: false }, { inputs: ["one"] }, { inputs: ["one", "two", "three"] }, { inputs: undefined }]) {
    expect(isOpenMart({ ...mart, ...change }, "mart_a", ["one", "two"])).toBe(false);
  }
});

test("a site slice is accepted only when it cannot be downloaded and has exactly its own sources", () => {
  const slice = { name: "slice_a", redistribution: "derived", download: false, inputs: ["one"] };
  expect(isSiteSlice(slice, "slice_a", "one")).toBe(true);
  for (const change of [{ name: "slice_b" }, { redistribution: "open" }, { download: true }, { inputs: ["two"] }, { inputs: ["one", "two"] }, { inputs: undefined }]) {
    expect(isSiteSlice({ ...slice, ...change }, "slice_a", "one")).toBe(false);
  }
});

test("a site slice computed from several series names all of them", () => {
  const slice = { name: "slice_a", redistribution: "derived", download: false, inputs: ["two", "one"] };
  expect(isSiteSlice(slice, "slice_a", "one", "two")).toBe(true);
  expect(isSiteSlice(slice, "slice_a", "one")).toBe(false);
  expect(isSiteSlice(slice, "slice_a", "one", "three")).toBe(false);
});

test("a published date is read from a Date or a text, and nothing else", () => {
  expect(publishedDate.parse(new Date("2026-12-18"))).toBe("2026-12-18");
  expect(publishedDate.parse("2026-12-18")).toBe("2026-12-18");
  expect(() => publishedDate.parse("18/12/2026")).toThrow();
  expect(() => publishedDate.parse(null)).toThrow();
});

test("the rows with one value are found by text and by date", () => {
  const days = [new Date("2026-12-16"), new Date("2026-12-18"), new Date("2026-12-16")];
  expect(matchingRows(["one", "two", "one"], "one")).toEqual([0, 2]);
  expect(matchingRows(days, new Date("2026-12-16"))).toEqual([0, 2]);
  expect(matchingRows(days, new Date("1990-01-01"))).toEqual([]);
});
