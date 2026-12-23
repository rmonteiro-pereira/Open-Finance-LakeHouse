import { expect, test } from "bun:test";
import {
  changeDayField,
  closedDayNotice,
  comparedDays,
  COMPARISON_LIMIT_REASONS,
  dayAddress,
  dayFieldFor,
  neighbouringDay,
  parseChoice,
  parseChoiceList,
  parsePinnedDays,
  listWith,
  listWithout,
  publishedDayBefore,
  ratePageQuery,
  readTypedDay,
  selectDay,
  shownDay,
  toggledChoice,
} from "./rate-page-query";

// 25 December and the weekends are missing, as in a market calendar. 24 December is missing too, which no weekday rule would guess.
const publishedDays = ["2025-12-19", "2025-12-22", "2025-12-23", "2025-12-26", "2025-12-29"];
const select = (day) => selectDay({ day }, publishedDays);

test("an absent, invalid or repeated day shows the last published one", () => {
  for (const day of [undefined, "", "ontem", "2025-02-30", "2025-13-01", "22/12/2025", "2025-12-22T00:00", ["2025-12-22", "2025-12-23"]]) {
    expect(select(day)).toMatchObject({ day: "2025-12-29", requested: "2025-12-29", hasData: true });
  }
});

test("a published day is shown with the days around it", () => {
  expect(select("2025-12-23")).toEqual({ day: "2025-12-23", requested: "2025-12-23", hasData: true, first: "2025-12-19", last: "2025-12-29", nearby: publishedDays });
});

test("a holiday shows the published day before it, and says so", () => {
  const holiday = select("2025-12-25");
  expect(holiday).toMatchObject({ day: "2025-12-23", requested: "2025-12-25", hasData: true });
  expect(closedDayNotice(holiday)).toBe("Sem cotação em 25/12/2025. Mostramos o dia anterior com dado: 23/12/2025.");
  expect(closedDayNotice(select("2025-12-23"))).toBe("");
});

test("a day after the last published one shows the last one, and says so", () => {
  expect(closedDayNotice(select("2026-01-05"))).toBe("Sem cotação em 05/01/2026. Mostramos o dia anterior com dado: 29/12/2025.");
});

test("a day before the first has no day to show, only the requested one", () => {
  const early = select("2025-03-10");
  expect(early.hasData).toBe(false);
  expect(early).not.toHaveProperty("day");
  expect(shownDay(early)).toBe("2025-03-10");
  expect(closedDayNotice(early)).toBe("");
});

test("the arrows step over closed days and stop at both ends", () => {
  const step = (day, direction) => neighbouringDay(select(day), { day }, direction);
  expect([step("2025-12-23", -1), step("2025-12-23", 1)]).toEqual(["2025-12-22", "2025-12-26"]);
  expect([step("2025-12-25", -1), step("2025-12-25", 1)]).toEqual(["2025-12-22", "2025-12-26"]);
  expect(step("2025-12-19", -1)).toBe("2025-12-19");
  expect(step("2025-12-29", 1)).toBe("2025-12-29");
  expect([step("2025-03-10", -1), step("2025-03-10", 1)]).toEqual(["2025-12-19", "2025-12-19"]);
});

test("an arrow counts from the last requested day and gives up when it is too far to know", () => {
  const manyDays = Array.from({ length: 28 }, (_, index) => `2026-02-${String(index + 1).padStart(2, "0")}`);
  const middle = selectDay({ day: "2026-02-14" }, manyDays);
  expect([middle.nearby[0], middle.nearby.at(-1)]).toEqual(["2026-02-04", "2026-02-24"]);
  expect(neighbouringDay(middle, { day: "2026-02-13" }, -1)).toBe("2026-02-12");
  expect(neighbouringDay(middle, { day: "2026-02-04" }, -1)).toBeNull();
  expect(neighbouringDay(middle, { day: "2026-02-04" }, 1)).toBe("2026-02-05");
  expect(neighbouringDay(middle, { day: "2026-02-24" }, 1)).toBeNull();
  expect(neighbouringDay(middle, { day: "2026-02-02" }, 1)).toBeNull();
  expect(neighbouringDay(middle, { day: "2026-02-26" }, -1)).toBeNull();
});

test("the last day needs no value in the address, and the requested day asks for nothing", () => {
  expect(dayAddress("2025-12-22", {}, "2025-12-29")).toBe("2025-12-22");
  expect(dayAddress("2025-12-29", { day: "2025-12-22" }, "2025-12-29")).toBe("");
  expect(dayAddress("2025-12-29", {}, "2025-12-29")).toBeNull();
  expect(dayAddress("2025-12-22", { day: "2025-12-22" }, "2025-12-29")).toBeNull();
});

test("without published days there is nothing to select", () => {
  expect(selectDay({}, [])).toBeNull();
});

test("a typed date is read in both orders and refused when it does not exist", () => {
  expect(readTypedDay(" 22/12/2025 ")).toBe("2025-12-22");
  expect(readTypedDay("2025-12-22")).toBe("2025-12-22");
  for (const text of ["", "31/02/2025", "1/2/2025", "22/12", "22/12/25", "amanhã"]) expect(readTypedDay(text)).toBeNull();
});

const typeText = (field, text) => changeDayField(field, { type: "typed", text }).field;
const leaveField = (field, day) => changeDayField(field, { type: "left", selection: select(day) });
const arrive = (field, day, isAnotherDay) => changeDayField(field, { type: "arrived", selection: select(day), isAnotherDay }).field;

test("typing asks for nothing until Enter, and leaving the field after it does not ask again", () => {
  const typed = typeText(dayFieldFor("2025-12-29"), "22/12/2025");
  expect(typed).toEqual({ text: "22/12/2025", isUnread: true, isInvalid: false });
  const afterEnter = leaveField(typed);
  expect(afterEnter).toEqual({ field: { text: "22/12/2025", isUnread: false, isInvalid: false }, askedDay: "2025-12-22" });
  expect(leaveField(afterEnter.field)).toEqual({ field: afterEnter.field, askedDay: null });
});

test("a closed day typed again goes back to the day on screen", () => {
  const { field } = leaveField(typeText(dayFieldFor("2025-12-23"), "25/12/2025"), "2025-12-25");
  expect(field.text).toBe("23/12/2025");
});

test("an invalid date stays in the field with its message until it is corrected or the day changes", () => {
  const refused = leaveField(typeText(dayFieldFor("2025-12-29"), "31/02/2025"));
  expect(refused).toEqual({ field: { text: "31/02/2025", isUnread: false, isInvalid: true }, askedDay: null });
  expect(arrive(refused.field, undefined, false)).toEqual(refused.field);
  expect(arrive(refused.field, "2025-12-22", true)).toEqual(dayFieldFor("2025-12-22"));
  expect(leaveField(typeText(refused.field, "22/12/2025")).field.isInvalid).toBe(false);
});

test("the field follows the day that arrives, unless a date is being typed", () => {
  const asked = changeDayField(dayFieldFor("2025-12-29"), { type: "asked", day: "2025-12-25" });
  expect(asked).toEqual({ field: dayFieldFor("2025-12-25"), askedDay: "2025-12-25" });
  expect(arrive(asked.field, "2025-12-25", true).text).toBe("23/12/2025");
  // Going back before the answer ends on the day that was already on screen.
  expect(arrive(asked.field, undefined, false).text).toBe("29/12/2025");
  const typing = typeText(asked.field, "19/1");
  expect(arrive(typing, "2025-12-25", true)).toEqual(typing);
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
  expect(read("none")).toEqual([]);
});

test("toggling adds a choice at the end, removes it, and records that all are off", () => {
  expect(toggledChoice({ compare: "30,365" }, "compare", "7")).toBe("30,365,7");
  expect(toggledChoice({ compare: "30,365" }, "compare", "30")).toBe("365");
  expect(toggledChoice({ compare: "30" }, "compare", "30")).toBe("none");
  expect(toggledChoice({ compare: "none" }, "compare", "7")).toBe("7");
});

test("a value enters a list once and up to the limit, and taking it out never puts it back", () => {
  const withDay = (pinned) => listWith({ pinned }, "pinned", "2025-12-22", 5);
  expect(withDay(undefined)).toBe("2025-12-22");
  expect(withDay("none")).toBe("2025-12-22");
  expect(withDay("2025-12-19")).toBe("2025-12-19,2025-12-22");
  expect(withDay("2025-12-22")).toBeNull();
  expect(withDay("a,b,c,d")).toBe("a,b,c,d,2025-12-22");
  expect(withDay("a,b,c,d,e")).toBeNull();
  const withoutDay = (pinned) => listWithout({ pinned }, "pinned", "2025-12-22");
  expect(withoutDay("2025-12-19,2025-12-22")).toBe("2025-12-19");
  expect(withoutDay("2025-12-22")).toBe("");
  expect(withoutDay(undefined)).toBeNull();
});

test("the canonical address leaves out the last day and no pins, and writes every choice", () => {
  expect(ratePageQuery(select(undefined), [], { view: "three", compare: [] })).toEqual({ view: "three", compare: "none" });
  expect(ratePageQuery(select("2025-12-25"), ["2025-12-19"], { compare: ["30", "7"] })).toEqual({ compare: "30,7", day: "2025-12-25", pinned: "2025-12-19" });
});

test("the limit sentences name the limit in words", () => {
  expect(COMPARISON_LIMIT_REASONS.lines).toBe("Máximo de cinco linhas. Tire uma data para acrescentar outra.");
  expect(COMPARISON_LIMIT_REASONS.days).toBe("Máximo de cinco datas. Tire uma para acrescentar outra.");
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
