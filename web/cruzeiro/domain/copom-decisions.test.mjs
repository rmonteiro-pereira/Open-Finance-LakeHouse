import { expect, test } from "bun:test";
import { decisionCoverageNote, decisionMarks, isCopomDecisionMart, parseCopomDecisions, selicTargetSentence } from "./copom-decisions";

const decisions = parseCopomDecisions([
  { effective_date: new Date("2026-12-10"), selic_target: 13.75, previous_target: 13.75, in_force_since: new Date("2026-09-17") },
  { effective_date: new Date("2026-09-17"), selic_target: 13.75, previous_target: 14, in_force_since: new Date("2026-09-17") },
  { effective_date: "2020-02-06", selic_target: 4.25, previous_target: null, in_force_since: null },
]);

test("the Selic target is dated from the start of its level, not from the last meeting", () => {
  expect(selicTargetSentence(decisions, "2026-12-18")).toBe("Selic meta: 13,75% desde 17/09/2026, objetivo do Copom para a taxa básica.");
  expect(selicTargetSentence(decisions, "2026-09-17")).toContain("13,75% desde 17/09/2026");
});

test("a decision does not count on the day of the meeting, before it is in force", () => {
  expect(selicTargetSentence(decisions, "2026-09-16")).toBe("Selic meta: 4,25%, objetivo do Copom para a taxa básica.");
  expect(selicTargetSentence(decisions, "2020-02-05")).toBe("Selic meta: sem dado de decisão anterior neste arquivo.");
  expect(selicTargetSentence([], "2026-12-18")).toBe("Selic meta: sem dado de decisão anterior neste arquivo.");
});

test("a chart marks the decisions between its dates on their first day in force", () => {
  expect(decisionMarks(decisions, "2026-09-17", "2026-12-10")).toEqual([
    { date: "2026-09-17", change: -25, detail: "Copom: Selic meta 13,75%, −25 pontos-base." },
    { date: "2026-12-10", change: 0, detail: "Copom: Selic meta 13,75%, 0 pontos-base." },
  ]);
  expect(decisionMarks(decisions, "2026-09-18", "2026-12-09")).toEqual([]);
  expect(decisionMarks(decisions, "2020-01-01", "2020-12-31")).toEqual([]);
});

test("a chart that starts before the first known decision says so, and is silent when none is missing", () => {
  expect(decisionCoverageNote(decisions, "2020-02-05")).toBe("Decisões do Copom: sem dado antes de 06/02/2020.");
  expect(decisionCoverageNote(decisions, "2020-02-06")).toBe("");
  expect(decisionCoverageNote([], "2026-01-01")).toBe("Decisões do Copom: sem dado.");
});

test("the decisions are read only from the open table of the central bank's target", () => {
  const mart = { name: "mart_copom_decisions", redistribution: "open", download: true, inputs: ["selic_meta"] };
  expect(isCopomDecisionMart(mart)).toBe(true);
  for (const change of [{ redistribution: "derived" }, { download: false }, { inputs: ["selic_meta", "b3_oi"] }, { name: "mart_fx" }]) expect(isCopomDecisionMart({ ...mart, ...change })).toBe(false);
  expect(() => parseCopomDecisions([{ effective_date: "2026-12-10", selic_target: "13.75", previous_target: null, in_force_since: null }])).toThrow();
});
