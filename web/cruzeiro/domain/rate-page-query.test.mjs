import { expect, test } from "bun:test";
import {
  choiceListValue,
  closedDayNotice,
  comparedDays,
  parseChoice,
  parseChoiceList,
  parsePinnedDays,
  publishedDayBefore,
  readTypedDay,
  selectDay,
  toggledChoices,
} from "./rate-page-query";

// 25 December and the weekends are missing, as in a market calendar. 24 December is missing too, which no weekday rule would guess.
const publishedDays = ["2025-12-19", "2025-12-22", "2025-12-23", "2025-12-26", "2025-12-29"];
const select = (day) => selectDay({ day }, publishedDays);

test("an absent, invalid or repeated day shows the last published one", () => {
  for (const day of [undefined, "", "ontem", "2025-02-30", "2025-13-01", "22/12/2025", "2025-12-22T00:00", ["2025-12-22", "2025-12-23"]]) {
    expect(select(day)).toMatchObject({ day: "2025-12-29", requested: "2025-12-29", hasData: true });
  }
});

test("a published day is shown with its neighbours", () => {
  expect(select("2025-12-23")).toEqual({
    day: "2025-12-23",
    requested: "2025-12-23",
    hasData: true,
    first: "2025-12-19",
    last: "2025-12-29",
    previous: "2025-12-22",
    next: "2025-12-26",
  });
});

test("the arrows stop at the first and at the last day", () => {
  expect(select("2025-12-19").previous).toBe("2025-12-19");
  expect(select("2025-12-29").next).toBe("2025-12-29");
});

test("a holiday shows the published day before it, and says so", () => {
  const holiday = select("2025-12-25");
  expect(holiday).toMatchObject({ day: "2025-12-23", requested: "2025-12-25", hasData: true, previous: "2025-12-22", next: "2025-12-26" });
  expect(closedDayNotice(holiday)).toBe("Sem cotação em 25/12/2025. Mostramos o dia anterior com dado: 23/12/2025.");
  expect(closedDayNotice(select("2025-12-23"))).toBe("");
});

test("a day after the last published one shows the last one, and says so", () => {
  expect(closedDayNotice(select("2026-01-05"))).toBe("Sem cotação em 05/01/2026. Mostramos o dia anterior com dado: 29/12/2025.");
});

test("a day before the first has no data and both arrows lead to the first", () => {
  const early = select("2025-03-10");
  expect(early).toMatchObject({ day: "2025-03-10", hasData: false, previous: "2025-12-19", next: "2025-12-19" });
  expect(closedDayNotice(early)).toBe("");
});

test("without published days there is nothing to select", () => {
  expect(selectDay({}, [])).toBeNull();
});

test("a typed date is read in both orders and refused when it does not exist", () => {
  const selection = select("2025-12-25");
  expect(readTypedDay(" 22/12/2025 ", selection)).toEqual({ kind: "move", day: "2025-12-22" });
  expect(readTypedDay("2025-12-22", selection)).toEqual({ kind: "move", day: "2025-12-22" });
  expect(readTypedDay("25/12/2025", selection)).toEqual({ kind: "unchanged" });
  for (const text of ["", "31/02/2025", "1/2/2025", "22/12", "22/12/25", "amanhã"]) expect(readTypedDay(text, selection)).toEqual({ kind: "invalid" });
});

test("an unknown choice falls back to the default", () => {
  expect(parseChoice({ view: "many" }, "view", ["three", "many"], "three")).toBe("many");
  expect(parseChoice({ view: "filme" }, "view", ["three", "many"], "three")).toBe("three");
  expect(parseChoice({}, "view", ["three", "many"], "three")).toBe("three");
});

test("a list keeps the order of the choices, drops unknown ones and remembers that all are off", () => {
  const read = (compare) => parseChoiceList({ compare }, "compare", ["1", "7", "30", "365"], ["30", "365"]);
  expect(read("365,7,9,365")).toEqual(["365", "7"]);
  expect(read(undefined)).toEqual(["30", "365"]);
  expect(read("9")).toEqual(["30", "365"]);
  expect(read(choiceListValue([]))).toEqual([]);
  expect(read(choiceListValue(["7", "1"]))).toEqual(["7", "1"]);
});

test("toggling adds a choice at the end or removes it", () => {
  expect(toggledChoices(["30", "365"], "7")).toEqual(["30", "365", "7"]);
  expect(toggledChoices(["30", "365"], "30")).toEqual(["365"]);
});

test("only published days stay pinned", () => {
  expect(parsePinnedDays({ pinned: "2025-12-22,2025-12-25,2025-12-22,x" }, publishedDays)).toEqual(["2025-12-22"]);
  expect(parsePinnedDays({}, publishedDays)).toEqual([]);
});

test("a distance counts calendar days and lands on a published day", () => {
  expect(publishedDayBefore("2025-12-29", 1, publishedDays)).toBe("2025-12-26");
  expect(publishedDayBefore("2025-12-29", 5, publishedDays)).toBe("2025-12-23");
  expect(publishedDayBefore("2025-12-29", 30, publishedDays)).toBeUndefined();
});

test("a comparison draws each day once and never more than five", () => {
  expect(comparedDays("2025-12-29", [1, 2, 30], ["2025-12-26", "2025-12-19"], publishedDays)).toEqual(["2025-12-29", "2025-12-26", "2025-12-19"]);
  const manyDays = Array.from({ length: 9 }, (_, index) => `2025-12-0${index + 1}`);
  expect(comparedDays("2025-12-09", [1, 2, 3], ["2025-12-01", "2025-12-02"], manyDays)).toEqual(["2025-12-09", "2025-12-08", "2025-12-07", "2025-12-06", "2025-12-01"]);
});
