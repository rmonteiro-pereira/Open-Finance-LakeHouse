import { expect, test } from "bun:test";
import { copomDay, decision, forecast, outlook, price, pricedOutlook, UNPUBLISHED } from "../test-support/copom-days.mjs";
import { meetingName, meetingsAhead, shortMeetingName, surveyPublishedBy } from "./copom-day";
import { TARGET_NOT_PUBLISHED } from "./copom-decisions";
import { copomFigures } from "./copom-figures";
import { copomNotes, targetGap } from "./copom-notes";
import { chosenChanceMeeting, chosenMeeting, copomPageQuery, readCopomChoices } from "./copom-query";
import { copomOpeningSentence } from "./copom-reading";
import { chanceCards, chanceMeetings, likeliestDecision } from "./decision-chances";
import { decisionEves, evesBefore, evesNote, evesSummary, missedDecision } from "./decision-eves";
import { decisionText, takenDecisionText } from "./decision-text";
import { chanceHistory, meetingHistory, meetingHistoryNote, meetingSummary } from "./meeting-history";
import { comparedMeetingRows, dayMeetingRows, hasSplitMedian, missingDiNotes } from "./meetings-table";
import { chanceReason, dayWithoutChances, dayWithoutDi, diReason, FOCUS_UNAVAILABLE } from "./missing-expectations";
import { selectDay } from "./rate-page-query";
import { comparedMeetings, dayPath, manyPaths } from "./selic-path";

const NEXT = { key: "R1/2031", date: "2031-01-29" };
const YEAR_END = "R2/2031";
const shown = copomDay("2030-12-23", {
  surveyDay: "2030-12-20",
  forecasts: [forecast("R8/2030", "2030-12-11", 10), forecast("R1/2031", "2031-01-29", 10), forecast("R2/2031", "2031-03-19", 9.625, { lowest: 8, highest: 10.5 }), forecast("R1/2032", null, 9.25)],
  outlooks: [pricedOutlook("R1/2031", "2031-01-29", 10.0349), pricedOutlook("R2/2031", "2031-03-19", 9.7)],
  prices: [price("R1/2031", -25, 20), price("R1/2031", 0, 70), price("R1/2031", 25, 9), price("R2/2031", 0, 0), price("R2/2031", 100, 0.6), price("R2/2031", 125, 0.7)],
});
const meetings = meetingsAhead(shown);

test("a day lists the meetings from its own day on, and completes the years after the calendar", () => {
  expect(meetings.map(({ key }) => key)).toEqual(["R1/2031", "R2/2031", ...Array.from({ length: 8 }, (_, index) => `R${index + 1}/2032`)]);
  expect(meetings.slice(1, 3).map(meetingName)).toEqual(["19/03/2031", "1ª de 2032"]);
  expect(meetings.slice(1, 3).map(shortMeetingName)).toEqual(["mar/31", "1ª/32"]);
  const onMeetingDay = copomDay("2030-12-11", { forecasts: shown.forecasts });
  expect(meetingsAhead(onMeetingDay)[0].key).toBe("R8/2030");
  // A year that B3's table already lists without dates is complete, and is not filled again.
  const unannounced = copomDay("2030-05-02", { outlooks: [outlook("R4/2030", "2030-06-19"), outlook("R1/2031", null, UNPUBLISHED)] });
  expect(
    meetingsAhead(unannounced)
      .map(({ key }) => key)
      .filter((key) => !key.endsWith("/2032")),
  ).toEqual(["R4/2030", "R1/2031"]);
});

test("a day has the last survey already published, and not the one of the day", () => {
  const surveys = [
    { day: "2030-12-13", publishedDay: "2030-12-16" },
    { day: "2030-12-16", publishedDay: "2030-12-23" },
    { day: "2030-12-20", publishedDay: "2030-12-23" },
  ];
  expect(surveyPublishedBy(surveys, "2030-12-20").day).toBe("2030-12-13");
  expect(surveyPublishedBy(surveys, "2030-12-23").day).toBe("2030-12-20");
  expect(surveyPublishedBy(surveys, "2030-12-15")).toBeUndefined();
});

test("a change of the Selic is written as a decision, and one in the middle as two", () => {
  expect([0, -25, 50, -100, null].map(decisionText)).toEqual(["Manter", "Cortar 0,25", "Subir 0,50", "Cortar 1,00", "sem dado"]);
  expect(decisionText(-12.5)).toBe("Entre manter e cortar 0,25");
  expect(decisionText(37.5)).toBe("Entre subir 0,25 e subir 0,50");
  expect([0, -25, 75, null].map(takenDecisionText)).toEqual(["Manteve", "Cortou 0,25", "Subiu 0,75", "sem dado"]);
});

test("the figures say the numbers, how they moved and what they are", () => {
  const selic = { rate: 10, meetingDate: "2030-12-11" };
  const weekBefore = { copom: copomDay("2030-12-16", { forecasts: [forecast("R2/2031", "2031-03-19", 9.75)], outlooks: shown.outlooks, prices: [price("R1/2031", 0, 65.55)] }), selic };
  const figures = copomFigures({ shown: { copom: shown, selic }, weekBefore, monthBefore: { selic: { rate: 10.25, meetingDate: "2030-10-30" } }, next: NEXT, yearEnd: YEAR_END });
  expect(figures).toEqual([
    { name: "Selic hoje", value: "10,00%", notes: ["1 semana 0 · 1 mês −25", "Decidida em 11/12/2030."] },
    { name: "Próxima reunião", value: "29/01/2031", notes: ["Em 37 dias.", "Data do calendário do Banco Central."] },
    { name: "Decisão mais provável", value: "Manter", notes: ["70,0% de chance pelas opções.", "1 semana +4,5 · 1 mês sem dado pontos percentuais"] },
    { name: "Focus · fim de 2031", value: "9,63%", notes: ["1 semana −13 · 1 mês sem dado", "Mediana da Selic após a última reunião do ano."] },
    { name: "DI (estimativa) · fim de 2031", value: "9,70%", notes: ["1 semana 0 · 1 mês sem dado", "Selic estimada nos contratos, com prêmio de risco."] },
  ]);
});

test("the next meeting is counted in days, one in the singular", () => {
  const nextNotes = (day) => copomFigures({ shown: { copom: copomDay(day), selic: null, selicMissing: "" }, weekBefore: {}, monthBefore: {}, next: NEXT, yearEnd: YEAR_END })[1].notes[0];
  expect(["2031-01-29", "2031-01-28", "2031-01-27"].map(nextNotes)).toEqual(["É hoje.", "Em 1 dia.", "Em 2 dias."]);
});

test("the opening sentence reads the options, the survey and the DI futures", () => {
  const earlier = copomDay("2030-11-22", { forecasts: [forecast("R2/2031", "2031-03-19", 9.5)] });
  const facts = { shown, selic: 10, meetings, yearEnd: YEAR_END, earlier, distance: "1 mês" };
  expect(copomOpeningSentence(facts)).toBe(
    "Para a reunião de 29 de janeiro de 2031, as opções dão 70,0% de chance de manter a Selic em 10,00%. O Focus espera o próximo corte em março de 2031 e 9,63% no fim daquele ano; há 1 mês, esperava 9,50%. O DI embute 9,70% (estimativa) para a mesma reunião de dezembro, 8 pontos-base acima do Focus.",
  );
  const cut = { ...shown, prices: [price("R1/2031", -50, 60)] };
  const sentence = copomOpeningSentence({ ...facts, shown: cut, earlier: undefined });
  expect(sentence).toContain("de chance de cortar a Selic em 0,50 pontos percentuais.");
  expect(sentence).toContain("a comparação não tem dado.");
  expect(sentence).not.toMatch(/[{}]/);
});

test("the opening sentence says what is missing on the day", () => {
  const withoutOptions = copomDay("2030-12-23", { outlooks: [outlook("R1/2031", "2031-01-29", { diMissing: "no_usable_contract", chanceMissing: "no_options" })] });
  const facts = { shown: withoutOptions, selic: 10, meetings, yearEnd: YEAR_END, distance: "1 semana" };
  expect(copomOpeningSentence(facts)).toBe(
    "O arquivo da B3 deste dia veio sem as opções de Copom, então não há chance para a reunião de 29 de janeiro de 2031. O Focus não tem previsão para o fim de 2031; a comparação não tem dado. O DI não tem dado para a reunião de dezembro.",
  );
  expect(copomOpeningSentence({ ...facts, shown: copomDay("2030-12-23") })).toStartWith("As opções de Copom da B3 não estão disponíveis agora, então não há chance");
  const flat = { ...shown, forecasts: [forecast("R1/2031", "2031-01-29", 9.9), forecast("R2/2031", "2031-03-19", 9.7)] };
  expect(copomOpeningSentence({ ...facts, shown: flat })).toContain("O Focus não espera corte nas reuniões disponíveis e 9,70% no fim de 2031;");
  expect(copomOpeningSentence({ ...facts, shown: flat })).toContain("reunião de dezembro, igual ao Focus após o arredondamento.");
});

test("a survey that could not be read is not said to be silent", () => {
  const withoutFocus = { ...shown, surveyDay: null, focusUnavailable: true, forecasts: [] };
  const sentence = copomOpeningSentence({ shown: withoutFocus, selic: 10, meetings, yearEnd: YEAR_END, distance: "1 mês" });
  expect(sentence).toContain("10,00%. O Focus não está disponível agora. O DI embute 9,70% (estimativa)");
  expect(dayPath(withoutFocus, meetings, [], null).missing.focus).toBe("sem dado. O Focus não está disponível agora.");
  const figures = copomFigures({ shown: { copom: withoutFocus, selic: null, selicMissing: "" }, weekBefore: {}, monthBefore: {}, next: NEXT, yearEnd: YEAR_END });
  expect(figures[3].notes[1]).toBe("O Focus não está disponível agora.");
});

test("every stored reason has a sentence, and an unknown one still leaves words", () => {
  const stored = ["calendar_not_published", "no_usable_contract", "past_last_contract", "poor_fit", "target_not_published"];
  expect(new Set(stored.map(diReason)).size).toBe(stored.length);
  const chances = ["calendar_not_published", "no_options", "no_option_price", "no_price_for_decision", "no_trade_date_before"];
  expect(new Set(chances.map(chanceReason)).size).toBe(chances.length);
  for (const sentence of [...stored.map(diReason), ...chances.map(chanceReason)]) expect(sentence).not.toBe(diReason("a_new_reason"));
  expect(diReason("a_new_reason")).toBe(chanceReason(null));
});

test("a day says why no meeting has an estimate or a chance", () => {
  const without = (changes) => copomDay("2030-05-02", { outlooks: [outlook("R4/2030", "2030-06-19", changes), outlook("R1/2031", null, UNPUBLISHED)] });
  expect(dayWithoutDi(without({ diMissing: "poor_fit" }))).toBe(diReason("poor_fit"));
  expect(dayWithoutDi(copomDay("2030-05-02"))).toContain("não está disponível agora");
  expect(dayWithoutDi(shown)).toBeNull();
  expect(dayWithoutChances(without({ chanceMissing: "no_options" }))).toBe("O arquivo da B3 deste dia veio sem as opções de Copom.");
  expect(dayWithoutChances(without({ chanceMissing: "no_option_price" }))).toContain("não publicou preço de referência");
  expect(dayWithoutChances(shown)).toBeNull();
  // The table with the sums is there, and the one with the prices could not be read.
  expect(dayWithoutChances({ ...shown, prices: [] })).toBe("As opções de Copom da B3 não estão disponíveis agora.");
});

test("the table of a day has the expected decision, the range and the difference between the two forecasts", () => {
  const [first, second, third] = dayMeetingRows(shown, meetings, 10);
  expect(first).toEqual({
    key: "R1/2031",
    name: "29/01/2031",
    decision: "Manter",
    hasDecision: true,
    median: "10,00",
    range: "9,00 a 11,00",
    hasRange: true,
    di: "10,03",
    hasDi: true,
    difference: "+3",
  });
  expect(second).toMatchObject({ decision: "Entre cortar 0,25 e cortar 0,50", range: "8,00 a 10,50", difference: "+8" });
  expect(third).toMatchObject({ name: "1ª de 2032", di: "sem dado", hasDi: false, difference: "sem dado" });
  expect(hasSplitMedian(shown, meetings, 10)).toBe(true);
  expect(hasSplitMedian(shown, meetings.slice(0, 1), 10)).toBe(false);
});

test("the table of several days says how each rate moved up to the chosen day", () => {
  const earlier = copomDay("2030-12-16", { forecasts: [forecast("R1/2031", "2031-01-29", 10.25)] });
  const [first, second] = comparedMeetingRows("focus", [shown, earlier], meetings, 10);
  expect(first.cells).toEqual([
    { rate: "10,00", change: "" },
    { rate: "10,25", change: "−25" },
  ]);
  expect(second.cells[1]).toEqual({ rate: "sem dado", change: "sem dado" });
  expect(comparedMeetings("di", [shown, earlier], meetings).map(({ key }) => key)).toEqual(["R1/2031", "R2/2031"]);
  expect(comparedMeetings("focus", [shown, earlier], meetings)).toBe(meetings);
});

test("the notes under the table tell an unpublished calendar from a year without dates and from a meeting past the contracts", () => {
  const outlooks = [pricedOutlook("R4/2030", "2030-06-19", 10), outlook("R5/2030", "2030-07-31", { diMissing: "past_last_contract" }), outlook("R1/2031", null, UNPUBLISHED)];
  const day = copomDay("2030-05-02", { outlooks });
  expect(missingDiNotes(day, meetingsAhead(day))).toEqual([
    "Em 2031, calendário ainda não publicado: o DI fica sem dado.",
    "Em 2032, sem data de reunião divulgada: o DI fica sem dado. A ordem das reuniões do Focus não indica uma data.",
    "DI de 31/07/2030: Sem contrato líquido neste intervalo.",
  ]);
});

const DECISIONS = [decision("R7/2030", "2030-10-30", "2030-10-31", 10.25, 10.5), decision("R8/2030", "2030-12-11", "2030-12-12", 10, 10.25), decision("R1/2031", "2031-01-29", "2031-01-30", 9.75, 10)];

test("the path joins the decisions in force to what is expected of each meeting", () => {
  const path = dayPath(shown, meetings, DECISIONS, 10);
  expect(path.decided).toEqual([
    ["2030-10-31", 10.25],
    ["2030-12-12", 10],
    ["today", 10],
  ]);
  expect(path.focus.slice(0, 3)).toEqual([
    ["today", 10],
    ["R1/2031", 10],
    ["R2/2031", 9.625],
  ]);
  // Both edges of the range start at the known rate and move on the meeting that they belong to.
  expect(path.range.slice(0, 3)).toEqual([
    ["today", 10, 10],
    ["R1/2031", 9, 11],
    ["R2/2031", 8, 10.5],
  ]);
  expect(path.pastPlaces).toEqual([{ key: "2030-10-31" }, { key: "2030-12-12" }]);
  expect(path.missing).toEqual({});
  // On the evening of the meeting the old rate is still in force.
  expect(dayPath(copomDay("2030-12-11"), [], DECISIONS, 10.25).decided.at(-1)).toEqual(["today", 10.25]);
});

test("a forecast without any meeting has no line, and says why", () => {
  const day = copomDay("2030-12-23", { forecasts: shown.forecasts, outlooks: [outlook("R1/2031", "2031-01-29", { diMissing: "no_usable_contract" })] });
  const path = dayPath(day, meetings, DECISIONS, 10);
  expect(path.di).toEqual([]);
  expect(path.missing).toEqual({ di: "sem dado. Nenhum contrato atinge a liquidez mínima para o ajuste neste dia." });
  const paths = manyPaths("di", [shown, day], meetings);
  expect(paths.lines.map(({ points }) => points.length)).toEqual([2, 0]);
  expect(paths.missing).toEqual(["23/12/30: sem dado. Nenhum contrato atinge a liquidez mínima para o ajuste neste dia."]);
});

test("every card lists the same decisions, and the unusual ones share a row", () => {
  const priced = chanceMeetings(shown, meetings);
  expect(priced.map(({ key }) => key)).toEqual(["R1/2031", "R2/2031"]);
  const [first, second] = chanceCards(shown, undefined, priced);
  expect(first.rows).toEqual([
    { name: "Cortar 0,25", chance: 20, earlier: null },
    { name: "Manter", chance: 70, earlier: null },
    { name: "Subir 0,25", chance: 9, earlier: null },
    { name: "Outras decisões", chance: null, earlier: null },
  ]);
  // A price of zero was published, and is not a missing one. The sum is not adjusted to 100.
  expect(second.rows.map(({ chance }) => chance)).toEqual([null, 0, null, 1.3]);
  expect(first.trade).toBe("12 contratos em 23/12/30. Soma 99,0%.");
  expect(first.earlierTrade).toBe("sem dado");
  const quiet = copomDay("2030-12-20", { outlooks: [pricedOutlook("R1/2031", "2031-01-29", 10, { contracts: 0 }), outlook("R2/2031", "2031-03-19", { chanceMissing: "no_option_price" })] });
  expect(chanceCards(shown, quiet, priced).map(({ earlierTrade }) => earlierTrade)).toEqual([
    "Sem negócio em 20/12/30. Soma 99,0%.",
    "sem dado. A B3 não publicou preço de referência para as opções desta reunião.",
  ]);
  expect(chanceMeetings(copomDay("2030-12-23"), meetings)).toEqual(meetings.slice(0, 3));
});

test("the likeliest decision needs a price above zero, and a tie goes to the smallest change", () => {
  const day = copomDay("2030-12-23", { prices: [price("R1/2031", 50, 30), price("R1/2031", -25, 30), price("R2/2031", 0, 0)] });
  expect(likeliestDecision(day, "R1/2031")).toEqual({ change: -25, chance: 30 });
  expect(likeliestDecision(day, "R2/2031")).toBeNull();
});

const record = {
  forecasts: [
    { surveyDay: "2030-11-20", publishedDay: "2030-11-25", median: 10.25, lowest: 9, highest: 11 },
    { surveyDay: "2030-12-20", publishedDay: "2030-12-23", median: 10, lowest: 9.5, highest: 10.5 },
    { surveyDay: "2030-12-23", publishedDay: "2030-12-30", median: 12, lowest: 12, highest: 12 },
  ],
  outlooks: [
    { day: "2030-12-19", di: 10.1, cut: null, keep: null, hike: null, total: null },
    { day: "2030-12-20", di: null, cut: 20, keep: 70, hike: null, total: 90 },
    { day: "2030-12-23", di: 10.2, cut: null, keep: null, hike: null, total: null },
  ],
  unavailable: { focus: false, b3: false },
};
const TRADE_DAYS = ["2030-12-19", "2030-12-20", "2030-12-23"];

test("the history has only the surveys already published, each on its own day", () => {
  const history = meetingHistory(record, TRADE_DAYS, "2030-12-23", "3M");
  expect(history).toEqual({
    days: ["2030-11-20", ...TRADE_DAYS],
    median: [10.25, null, 10, null],
    lowest: [9, null, 9.5, null],
    highest: [11, null, 10.5, null],
    di: [null, 10.1, null, 10.2],
  });
  expect(meetingSummary(history)).toEqual([
    { label: "Focus: Última", value: "10,00%", date: "20/12/2030" },
    { label: "Menor", value: "10,00%" },
    { label: "Maior", value: "10,25%" },
    { label: "Variação", value: "−25", unit: "pontos-base" },
  ]);
  expect(meetingHistory(record, TRADE_DAYS, "2030-12-20", "3M").median).toEqual([10.25, null, null]);
  expect(meetingHistory(record, TRADE_DAYS, "2030-12-23", "1M").days).toEqual(TRADE_DAYS);
  expect(meetingSummary(meetingHistory({ ...record, forecasts: [], outlooks: [] }, TRADE_DAYS, "2030-12-23", "1M"))).toEqual([]);
});

test("the note of the history says why the DI is missing", () => {
  expect(meetingHistoryNote(NEXT, "29/01/2031", { focus: false, b3: false })).toBe(
    "29/01/2031. Faixa: menor e maior resposta do Focus. A estimativa pelo DI começa quando a data da reunião é anunciada; dias sem liquidez deixam espaços.",
  );
  expect(meetingHistoryNote({ key: "R1/2032", date: null }, "1ª de 2032", { focus: false, b3: false })).toContain("o calendário de reuniões de 2032 não foi divulgado");
  expect(meetingHistoryNote(NEXT, "29/01/2031", { focus: false, b3: true })).toContain("O DI futuro da B3 não está disponível agora.");
  const withoutFocus = meetingHistoryNote(NEXT, "29/01/2031", { focus: true, b3: false });
  expect(withoutFocus).toContain("O Focus não está disponível agora. A estimativa pelo DI começa");
  expect(withoutFocus).not.toContain("resposta do Focus");
});

test("the chances start on the first day with a price, and a side without options is a gap", () => {
  expect(chanceHistory(record, "2030-12-23")).toEqual({ days: ["2030-12-20", "2030-12-23"], cut: [20, null], keep: [70, null], hike: [null, null] });
  expect(chanceHistory(record, "2030-12-19").days).toEqual([]);
});

const surveyRow = (meeting, surveyDay, publishedDay, median) => ({ meeting, surveyDay, publishedDay, median });

test("the eve has the last survey published before the day of the meeting", () => {
  const surveys = [surveyRow("R8/2030", "2030-11-29", "2030-12-02", 10), surveyRow("R8/2030", "2030-12-06", "2030-12-11", 9), surveyRow("R1/2031", "2031-01-24", "2031-01-27", 10)];
  const eves = decisionEves(DECISIONS, surveys, [{ meeting: "R8/2030", chance: 61.5, chanceMissing: null }], "2030-10-30");
  expect(eves.map(({ meeting, change, median, chance }) => [meeting, change, median, chance])).toEqual([
    ["R8/2030", -25, 10, 61.5],
    ["R1/2031", -25, 10, null],
  ]);
  expect(eves.map(missedDecision)).toEqual([false, true]);
  expect(evesBefore(eves, "2031-01-29").map(({ meeting }) => meeting)).toEqual(["R8/2030"]);
  expect(evesBefore(eves, "2031-01-30").map(({ meeting }) => meeting)).toEqual(["R1/2031", "R8/2030"]);
  expect(evesSummary(eves, null)).toBe("A mediana do Focus coincidiu com a Selic decidida em 1 das 2 reuniões disponíveis até o dia escolhido.");
  expect(evesSummary(eves.slice(1), null)).toBe("A mediana do Focus não coincidiu com a Selic decidida na única reunião disponível até o dia escolhido.");
  expect(evesSummary([], null)).toStartWith("Sem dado:");
  // A source that could not be read is not one that said nothing.
  const unread = eves.map((eve) => ({ ...eve, median: null }));
  expect(evesSummary(unread, null)).toBe("Sem dado do Focus antes destas decisões.");
  expect(evesSummary(unread, FOCUS_UNAVAILABLE)).toBe("O Focus não está disponível agora.");
  // A decision that no survey spoke of is neither right nor wrong.
  expect(missedDecision({ target: 10, median: null })).toBe(false);
  const priceless = { ...eves[1], chanceMissing: "no_price_for_decision" };
  expect(evesNote([priceless], true)).toBe("Focus e opções: último dia com dado antes de cada decisão. 29/01/31: Nenhuma opção com preço correspondia à decisão tomada.");
  expect(evesNote(eves, false)).toEndWith("As opções de Copom da B3 não estão disponíveis agora.");
});

test("the gap between target and effective rate is the last one known before the day", () => {
  const rates = [
    ["2030-12-11", 10.15],
    ["2030-12-12", 9.9],
  ];
  expect(targetGap(DECISIONS, rates, "2030-12-13")).toBe(0.1);
  expect(targetGap(DECISIONS, rates, "2030-12-12")).toBe(0.1);
  expect(targetGap(DECISIONS, rates, "2030-12-11")).toBeNull();
  expect(targetGap(DECISIONS, [], "2030-12-13")).toBeNull();
});

test("a day whose new target is not published yet does not show the old one as the Selic in force", () => {
  const missing = { diMissing: "target_not_published" };
  const day = copomDay("2031-01-30", {
    forecasts: shown.forecasts,
    outlooks: [pricedOutlook("R2/2031", "2031-03-19", null, missing), outlook("R1/2032", null, UNPUBLISHED)],
    largestFitError: null,
  });
  const reason = TARGET_NOT_PUBLISHED;
  expect(dayWithoutDi(day)).toBe(reason);
  expect(copomFigures({ shown: { copom: day, selic: null, selicMissing: reason }, weekBefore: {}, monthBefore: {}, next: NEXT, yearEnd: YEAR_END })[0].notes).toEqual([reason]);
  // The line of the decided rate stops at the last decision with a rate, and no forecast starts at an old one.
  const path = dayPath(day, meetingsAhead(day), DECISIONS.slice(0, 2), null);
  expect(path.decided.map(([place]) => place)).toEqual(["2030-10-31", "2030-12-12"]);
  expect(path.focus[0][0]).toBe("R2/2031");
  const [, , note] = copomNotes({ shown: day, gap: null, surveys: [], tradeDays: ["2031-01-30"] });
  expect(note).toEndWith(reason);
});

test("the notes describe the estimate of the day, and leave out B3 where the release does not carry it", () => {
  const surveys = [
    { day: "2030-11-20", publishedDay: "2030-11-25" },
    { day: "2030-12-20", publishedDay: "2030-12-23" },
  ];
  const notes = copomNotes({ shown, gap: 0.1, surveys, tradeDays: TRADE_DAYS });
  expect(notes).toHaveLength(6);
  expect(notes[2]).toBe(
    "DI: ajuste dos contratos com ao menos 10 mil contratos negociados, até janeiro de 2032. Mantém a taxa até a próxima reunião e suaviza os saltos seguintes. O diferencial Selic meta e efetiva é 0,10 ponto percentual. Maior erro nos contratos deste dia: 0,500 pontos-base.",
  );
  expect(notes[5]).toBe("Focus: 20/11/2030 a 20/12/2030. B3: 3 pregões, de 19/12/2030 a 23/12/2030. B3: uso não comercial; dados apenas na tela, sem download.");
  const open = copomNotes({ shown: copomDay("2030-12-23"), gap: null, surveys, tradeDays: [] });
  expect(open).toHaveLength(4);
  expect(open.join(" ")).not.toContain("B3");
  const illiquid = copomDay("2030-05-02", {
    outlooks: [outlook("R4/2030", "2030-06-19", { diMissing: "no_usable_contract" }), outlook("R1/2031", null, UNPUBLISHED)],
    largestFitError: null,
  });
  // The contracts that depend on a calendar not announced yet are left out.
  expect(copomNotes({ shown: illiquid, gap: null, surveys, tradeDays: TRADE_DAYS })[2]).toContain(
    "até janeiro de 2031. Mantém a taxa até a próxima reunião e suaviza os saltos seguintes. Sem contratos líquidos para o ajuste no dia.",
  );
  const poorFit = { ...illiquid, outlooks: [outlook("R4/2030", "2030-06-19", { diMissing: "poor_fit" })], largestFitError: 4.2 };
  expect(copomNotes({ shown: poorFit, gap: null, surveys, tradeDays: TRADE_DAYS })[2]).toContain("Maior erro nos contratos deste dia: 4,200 pontos-base. Os contratos deste dia não cabem");
});

test("unknown choices in the address fall back to the opening view", () => {
  const opening = { view: "one", kind: "focus", distances: ["7", "30"], chanceDistance: "30", period: "1A" };
  expect(readCopomChoices({})).toEqual(opening);
  expect(readCopomChoices({ view: "x", kind: "x", compare: "1", chances: "1", period: "5A" })).toEqual(opening);
  expect(readCopomChoices({ view: "many", kind: "di", compare: "none", chances: "91", period: "6M" })).toEqual({ view: "many", kind: "di", distances: [], chanceDistance: "91", period: "6M" });
});

test("the history opens on the last meeting of the known calendar, and the chances on the next one", () => {
  expect(chosenMeeting({}, meetings, YEAR_END).key).toBe(YEAR_END);
  expect(chosenMeeting({ meeting: "R1/2032" }, meetings, YEAR_END).key).toBe("R1/2032");
  expect(chosenMeeting({ meeting: "R1/2020" }, meetings.slice(0, 1), YEAR_END).key).toBe("R1/2031");
  expect(chosenChanceMeeting({ chance: "R2/2031" }, meetings).key).toBe("R2/2031");
  expect(chosenChanceMeeting({ chance: "R1/2020" }, meetings).key).toBe("R1/2031");
});

test("the canonical address holds every choice, and leaves out a meeting that the day does not have", () => {
  const selection = selectDay({ day: "2030-12-20" }, TRADE_DAYS);
  const choices = readCopomChoices({});
  const fixed = { view: "one", kind: "focus", compare: "7,30", chances: "30", period: "1A", day: "2030-12-20" };
  expect(copomPageQuery(selection, ["2030-12-19"], choices, { meeting: NEXT })).toEqual({ ...fixed, meeting: "R1/2031", pinned: "2030-12-19" });
  expect(copomPageQuery(selection, [], choices)).toEqual(fixed);
});
