// The site's own functions give the answers of the approved Copom page, on the rows that test-support/copom-fixture.mjs wrote.
import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { meetingName, meetingsAhead, yearEndMeeting } from "./copom-day";
import { copomFigures } from "./copom-figures";
import { copomOpeningSentence } from "./copom-reading";
import { chanceCards, chanceMeetings, chanceText } from "./decision-chances";
import { evesBefore, evesSummary, missedDecision } from "./decision-eves";
import { takenDecisionText } from "./decision-text";
import { meetingHistory, meetingSummary } from "./meeting-history";
import { comparedMeetingRows, dayMeetingRows } from "./meetings-table";
import { dayWithoutChances } from "./missing-expectations";
import { number, shortDateLabel } from "./numbers";
import { comparedMeetings } from "./selic-path";

/**
 * The approved page names the end of 2027 and lists 2028 on every day. The site takes both years from the day shown.
 * They are the same on every day of 2026, so only the days of 2025 are left out where a headline or the list matters.
 */
const hasApprovedYears = ({ day }) => day >= "2026";
const DISTANCE_NAMES = { 7: "1 semana", 30: "1 mês" };
// Another file, such as one from the page's own rows, is compared by naming it here. Those rows stay out of the repository.
const file = process.env.COPOM_FIXTURE ?? new URL("./copom-fixture.json", import.meta.url);
const { publishedDays, decisions, eves, headline, days, cases } = JSON.parse(readFileSync(file, "utf8"));

/** The site calls every DI rate of a meeting an estimate, which the approved page says only in a note. */
function approvedText(text) {
  return text.replaceAll("DI (estimativa)", "DI").replaceAll("% (estimativa)", "%");
}
/** The approved page writes "em 1 das 1 reuniões" for a single meeting. The site has a sentence for it. */
function oneMeetingInWords(summary) {
  return summary
    .replace("coincidiu com a Selic decidida em 0 das 1 reuniões disponíveis", "não coincidiu com a Selic decidida na única reunião disponível")
    .replace("em 1 das 1 reuniões disponíveis", "na única reunião disponível");
}
/** Texts one after the other, as the fixture has the cells of the approved page. Empty cells leave no mark there. */
function cells(texts) {
  return `|${texts.filter((text) => text !== "").join("|")}|`;
}
function selicOn(day) {
  const { selic_target: rate, meeting_date: meetingDate } = decisions.findLast(({ effective_date }) => effective_date <= day);
  return { rate, meetingDate };
}
function factsOn({ day, before }) {
  const shown = days[day];
  const meetings = meetingsAhead(shown);
  return { shown, meetings, selic: selicOn(day), earlier: (distance) => days[before[distance]] };
}

test("the opening sentence and the five numbers of every day", () => {
  for (const answer of cases.filter(hasApprovedYears)) {
    const { shown, meetings, selic, earlier } = factsOn(answer);
    for (const [distance, { opening }] of Object.entries(answer.comparisons)) {
      const facts = { shown, meetings, selic: selic.rate, yearEnd: yearEndMeeting(answer.day), earlier: earlier(distance), distance: DISTANCE_NAMES[distance] };
      expect(approvedText(copomOpeningSentence(facts))).toBe(opening);
    }
    const dayBefore = (distance) => (answer.before[distance] ? { copom: earlier(distance), selic: selicOn(answer.before[distance]) } : {});
    const figures = copomFigures({ shown: { copom: shown, selic }, weekBefore: dayBefore(7), monthBefore: dayBefore(30), next: meetings[0], yearEnd: yearEndMeeting(answer.day) });
    expect(cells(figures.flatMap(({ name, value, notes }) => [approvedText(name), value, ...notes]))).toBe(answer.figures);
  }
});

test("the table of the meetings, on one day and on several", () => {
  for (const answer of cases.filter(hasApprovedYears)) {
    const { shown, meetings, selic } = factsOn(answer);
    const dayCells = dayMeetingRows(shown, meetings, selic.rate).flatMap((row) => [
      row.name,
      row.decision,
      row.decision,
      row.median,
      row.range,
      row.range,
      row.di,
      row.hasDi ? row.difference : "",
      row.difference,
    ]);
    expect(cells(dayCells)).toBe(answer.table);
    for (const [kind, { days: comparedDays, table }] of Object.entries(answer.compared)) {
      const compared = comparedDays.map((day) => days[day]);
      const rows = comparedMeetingRows(kind, compared, comparedMeetings(kind, compared, meetings), selic.rate);
      expect(cells(rows.flatMap((row) => [row.name, row.decision, ...row.cells.flatMap(({ rate, change }) => [rate, change])]))).toBe(table);
    }
  }
});

test("the chances of the next meetings against an earlier day", () => {
  for (const answer of cases) {
    const { shown, meetings, earlier } = factsOn(answer);
    const priced = chanceMeetings(shown, meetings);
    const missing = dayWithoutChances(shown);
    for (const [distance, { chances }] of Object.entries(answer.comparisons)) {
      const before = earlier(distance);
      const header = ["Decisão", shortDateLabel(shown.day), before ? shortDateLabel(before.day) : "Antes"];
      const texts = chanceCards(shown, before, priced).flatMap((card) => [
        meetingName(card.meeting),
        ...header,
        ...card.rows.flatMap((row) => [row.name, chanceText(row.chance), chanceText(row.earlier)]),
        card.trade,
        `Comparação: ${card.earlierTrade}`,
      ]);
      expect(cells(missing ? [missing, `Reuniões: ${priced.map(meetingName).join(", ")}.`] : texts)).toBe(chances);
    }
  }
});

test("the eves of the past decisions", () => {
  for (const answer of cases) {
    const past = evesBefore(eves, answer.day);
    expect(evesSummary(past)).toBe(oneMeetingInWords(answer.eves.summary));
    const texts = past.flatMap((eve) => [shortDateLabel(eve.date), takenDecisionText(eve.change), number(eve.target), number(eve.median), missedDecision(eve) ? "errou" : "", chanceText(eve.chance)]);
    if (past.length) expect(cells(texts)).toBe(answer.eves.table);
  }
});

test("the numbers above the history of the last meeting", () => {
  const record = { forecasts: headline, outlooks: [] };
  for (const { day, history } of cases) {
    for (const [period, text] of Object.entries(history)) {
      const items = meetingSummary(meetingHistory(record, publishedDays, day, period));
      const written = items.map(({ label, value, unit, date }) => [label, value, unit, date && `· ${date}`].filter(Boolean).join(" ")).join(" ");
      expect(written || "Focus: sem dado desta reunião no período.").toBe(text);
    }
  }
});
