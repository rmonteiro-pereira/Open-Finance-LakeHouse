import { expect, test } from "bun:test";
import { isCopomDecisionMart, parseCopomDecisions } from "./copom-decision-rows";
import { decisionCoverageNote, decisionMarks, meetingWithoutRate, selicInForce, selicOnDay, selicLevelSentence, selicMeetingSentence, TARGET_NOT_PUBLISHED } from "./copom-decisions";

const decisions = parseCopomDecisions([
  { meeting: "R8/2026", meeting_date: new Date("2026-12-09"), effective_date: new Date("2026-12-10"), selic_target: 13.75, previous_target: 13.75, in_force_since: new Date("2026-09-17") },
  { meeting: "R6/2026", meeting_date: new Date("2026-09-16"), effective_date: new Date("2026-09-17"), selic_target: 13.75, previous_target: 14, in_force_since: new Date("2026-09-17") },
  { meeting: "R1/2020", meeting_date: "2020-02-05", effective_date: "2020-02-06", selic_target: 4.25, previous_target: null, in_force_since: null },
]);
const targetOn = (day, copom = { decisions, meetingDates: [] }) => selicLevelSentence(selicOnDay(copom, day));
const meetingOn = (day, copom = { decisions, meetingDates: [] }) => selicMeetingSentence(selicOnDay(copom, day));

test("the Selic target is dated from the start of its level, not from the last meeting", () => {
  expect(targetOn("2026-12-18")).toBe("Selic meta: 13,75% desde 17/09/2026, objetivo do Copom para a taxa básica.");
  expect(targetOn("2026-09-17")).toContain("13,75% desde 17/09/2026");
});

test("a decision does not count on the day of the meeting, before it is in force", () => {
  expect(targetOn("2026-09-16")).toBe("Selic meta: 4,25%, objetivo do Copom para a taxa básica.");
  expect(targetOn("2020-02-05")).toBe("Selic meta: sem dado de decisão anterior neste arquivo.");
  expect(targetOn("2026-12-18", { decisions: [], meetingDates: [] })).toBe("Selic meta: sem dado de decisão anterior neste arquivo.");
});

test("the other sentence names the meeting that decided the rate in force, even when it only kept the level", () => {
  const sentence = (rate, meeting) => `Selic meta: ${rate}, decidida em ${meeting} (Banco Central). É o objetivo do Copom para a taxa básica.`;
  expect(meetingOn("2026-12-10")).toBe(sentence("13,75%", "09/12/2026"));
  // On the day of a meeting the decision before it is still in force.
  expect(meetingOn("2026-12-09")).toBe(sentence("13,75%", "16/09/2026"));
  expect(meetingOn("2026-09-16")).toBe(sentence("4,25%", "05/02/2020"));
  expect(meetingOn("2026-12-18", { decisions, meetingDates: null })).toBe(`${sentence("13,75%", "09/12/2026")} Não foi possível verificar agora se há uma decisão mais recente.`);
  // Without a known rate both sentences give the same reason.
  expect(meetingOn("2020-02-05")).toBe("Selic meta: sem dado de decisão anterior neste arquivo.");
  expect(meetingOn("2026-12-18", { decisions: null, meetingDates: [] })).toBe("Selic meta: sem dado. As decisões do Copom não estão disponíveis agora.");
});

test("the first meeting held after the last known decision is the one without a rate", () => {
  const dates = ["2027-03-17", null, "2026-12-09", "2027-01-27", "2026-09-16"];
  expect(meetingWithoutRate(decisions, dates, "2027-01-28")).toBe("2027-01-27");
  expect(meetingWithoutRate(decisions, dates, "2027-04-01")).toBe("2027-01-27");
  // On its own day the meeting has not decided anything yet.
  expect(meetingWithoutRate(decisions, dates, "2027-01-27")).toBeNull();
  expect(meetingWithoutRate([], dates, "2027-04-01")).toBeNull();
});

test("after a meeting without a rate the Selic in force is not known, and the old one does not stand in for it", () => {
  const rateOn = (day, undecided) => selicInForce(decisions, undecided, day).decision?.selic_target;
  expect(rateOn("2027-01-27", "2027-01-27")).toBe(13.75);
  expect(selicInForce(decisions, "2027-01-27", "2027-01-28")).toEqual({ decision: null, missingReason: TARGET_NOT_PUBLISHED });
  expect(rateOn("2027-01-28", null)).toBe(13.75);
  expect(selicInForce(decisions, null, "2020-02-05").missingReason).toContain("não têm dado para este dia");
});

test("the pages without expectations find the late rate in the meeting dates, and say when the decisions could not be read", () => {
  const copom = { decisions, meetingDates: ["2026-12-09", "2027-01-27", "2027-03-17"] };
  expect(targetOn("2027-01-27", copom)).toContain("13,75%");
  expect(targetOn("2027-01-28", copom)).toBe(`Selic meta: sem dado. ${TARGET_NOT_PUBLISHED}`);
  expect(targetOn("2027-01-28", { decisions: null, meetingDates: [] })).toBe("Selic meta: sem dado. As decisões do Copom não estão disponíveis agora.");
});

test("a rate that may be outdated is shown with a warning, and only when no later decision proves it", () => {
  const unchecked = { decisions, meetingDates: null };
  expect(targetOn("2026-12-18", unchecked)).toBe("Selic meta: 13,75% desde 17/09/2026, objetivo do Copom para a taxa básica. Não foi possível verificar agora se há uma decisão mais recente.");
  // The next known decision says until when this one was in force.
  expect(targetOn("2026-11-18", unchecked)).toBe("Selic meta: 13,75% desde 17/09/2026, objetivo do Copom para a taxa básica.");
  expect(targetOn("2020-02-05", unchecked)).toBe("Selic meta: sem dado de decisão anterior neste arquivo.");
  expect(targetOn("2026-12-18", { decisions: null, meetingDates: null })).toBe("Selic meta: sem dado. As decisões do Copom não estão disponíveis agora.");
});

test("a chart marks the decisions between its dates on their first day in force", () => {
  expect(decisionMarks(decisions, "2026-09-17", "2026-12-10")).toEqual([
    { date: "2026-09-17", change: -25, detail: "Copom: Selic meta 13,75%, −25 pontos-base." },
    { date: "2026-12-10", change: 0, detail: "Copom: Selic meta 13,75%, 0 pontos-base." },
  ]);
  expect(decisionMarks(decisions, "2026-09-18", "2026-12-09")).toEqual([]);
  expect(decisionMarks(decisions, "2020-01-01", "2020-12-31")).toEqual([]);
  expect(decisionMarks(null, "2026-09-17", "2026-12-10")).toEqual([]);
});

test("a chart that starts before the first known decision says so, and is silent when none is missing", () => {
  expect(decisionCoverageNote(decisions, "2020-02-05")).toBe("Decisões do Copom: sem dado antes de 06/02/2020.");
  expect(decisionCoverageNote(decisions, "2020-02-06")).toBe("");
  expect(decisionCoverageNote([], "2026-01-01")).toBe("Decisões do Copom: sem dado.");
  expect(decisionCoverageNote(null, "2026-01-01")).toBe("As decisões do Copom não estão disponíveis agora.");
});

test("the decisions are read only from the open table of the central bank's target", () => {
  const mart = { name: "mart_copom_decisions", redistribution: "open", download: true, inputs: ["selic_meta"] };
  expect(isCopomDecisionMart(mart)).toBe(true);
  for (const change of [{ redistribution: "derived" }, { download: false }, { inputs: ["selic_meta", "b3_oi"] }, { name: "mart_fx" }]) expect(isCopomDecisionMart({ ...mart, ...change })).toBe(false);
  expect(() => parseCopomDecisions([{ meeting: "R8/2026", meeting_date: "2026-12-09", effective_date: "2026-12-10", selic_target: "13.75", previous_target: null, in_force_since: null }])).toThrow();
});

test("decision transport restores the visible marks and excludes decisions outside the period", async () => {
  const { encodeDecisionMarks, decodeDecisionMarks, decisionMarks } = await import("./copom-decisions");
  const decisions = [
    { effective_date: "2024-02-29", selic_target: 8, previous_target: 8 },
    { effective_date: "2024-12-31", selic_target: 7.75, previous_target: 8 },
    { effective_date: "2025-02-12", selic_target: 8.25, previous_target: 7.75 },
  ];
  for (const rows of [null, [], decisions.slice(0, 1), decisions]) {
    for (const firstDay of ["2024-01-01", "2024-12-01", "2026-01-01"]) {
      expect(decodeDecisionMarks(encodeDecisionMarks(rows, firstDay, "2025-01-01"))).toEqual(decisionMarks(rows, firstDay, "2025-01-01"));
    }
  }
});
