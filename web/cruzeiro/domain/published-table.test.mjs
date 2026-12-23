import { expect, test } from "bun:test";
import { isOpenMart, isSiteSlice, publishedDate } from "./published-table";

const mart = { name: "mart_a", redistribution: "open", download: true, inputs: ["one", "two"] };

test("an open table is accepted only with its own name, licence and inputs", () => {
  expect(isOpenMart(mart, "mart_a", ["two", "one"])).toBe(true);
  for (const change of [{ name: "mart_b" }, { redistribution: "derived" }, { download: false }, { inputs: ["one"] }, { inputs: ["one", "two", "three"] }, { inputs: undefined }]) {
    expect(isOpenMart({ ...mart, ...change }, "mart_a", ["one", "two"])).toBe(false);
  }
});

test("a site slice is accepted only when it cannot be downloaded and has a single source", () => {
  const slice = { name: "slice_a", redistribution: "derived", download: false, inputs: ["one"] };
  expect(isSiteSlice(slice, "slice_a", "one")).toBe(true);
  for (const change of [{ name: "slice_b" }, { redistribution: "open" }, { download: true }, { inputs: ["two"] }, { inputs: ["one", "two"] }, { inputs: undefined }]) {
    expect(isSiteSlice({ ...slice, ...change }, "slice_a", "one")).toBe(false);
  }
});

test("a published date is read from a Date or a text, and nothing else", () => {
  expect(publishedDate.parse(new Date("2026-12-18"))).toBe("2026-12-18");
  expect(publishedDate.parse("2026-12-18")).toBe("2026-12-18");
  expect(() => publishedDate.parse("18/12/2026")).toThrow();
  expect(() => publishedDate.parse(null)).toThrow();
});
