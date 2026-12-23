import { expect, test } from "bun:test";
import { createElement as h } from "react";
import { closedDayNotice, selectDay } from "../domain/rate-page-query";
import { addressesAfterClicks, renderAtAddress } from "../test-support/browser-address.mjs";
import { DayControl, DayNotice, DayState, EmptyDay } from "./day-control";

const publishedDays = ["2025-12-19", "2025-12-22", "2025-12-23", "2025-12-26"];

function renderDay(day, ...children) {
  const selection = selectDay({ day }, publishedDays);
  return renderAtAddress(h(DayState, { selection, notice: closedDayNotice(selection) }, ...children));
}

test("the day control has its named arrows, the date in Brazilian order and the way back to the last day", () => {
  const html = renderDay("2025-12-22", h(DayControl, { key: "day", fieldName: "Dia da curva", placeholder: "dd/mm/aaaa" }));
  expect(html).toStartWith('<div class="control"><span>Dia</span><button type="button" aria-label="Dia anterior">←</button>');
  expect(html).toContain('aria-label="Dia da curva"');
  expect(html).toContain('placeholder="dd/mm/aaaa"');
  expect(html).toContain('value="22/12/2025"');
  expect(html).toContain('<button type="button" aria-label="Dia seguinte">→</button><button type="button" id="last">Último dia</button>');
});

test("the control of a second place has ids of its own", () => {
  const html = renderDay("2025-12-22", h(DayControl, { key: "day", fieldName: "Dia da curva", id: "day-under-chart" }));
  expect(html).toContain('<input id="day-under-chart"');
  expect(html).toContain('id="day-under-chart-last">Último dia</button>');
});

test("a closed day shows the published day before it and the reason", () => {
  const html = renderDay("2025-12-25", h(DayControl, { key: "day", fieldName: "Dia dos títulos" }), h(DayNotice, { key: "notice" }));
  expect(html).toContain('value="23/12/2025"');
  expect(html).toContain('role="status">Sem cotação em <span class="atomic">25/12/2025</span>. Mostramos o dia anterior com dado: <span class="atomic">23/12/2025</span>.</p>');
});

test("the message is empty on a published day, so it takes no space", () => {
  expect(renderDay("2025-12-22", h(DayNotice, { key: "notice" }))).toBe('<p class="meta" id="notice" role="status"></p>');
});

test("a day before the first keeps the asked date, says why and offers the first day", () => {
  const reason = "Sem dado em 10/03/2025. Os dados começam em 19/12/2025.";
  const html = renderDay("2025-03-10", h(DayControl, { key: "day", fieldName: "Dia dos títulos" }), h(EmptyDay, { key: "empty", reason }));
  expect(html).toContain('value="10/03/2025"');
  expect(html.replace(/<[^>]+>/g, "")).toContain(`${reason}Ir para o primeiro dia`);
});

function addressesFromDay(day, Control, props, ...names) {
  const selection = selectDay({ day }, publishedDays);
  const wrap = (control) => h(DayState, { selection, notice: "" }, control);
  return addressesAfterClicks(Control, props, names, { query: { source: "di", ...(day && { day }) }, wrap });
}

test("the arrows follow the published days, not the calendar", () => {
  const control = { fieldName: "Dia da curva" };
  expect(addressesFromDay("2025-12-22", DayControl, control, "Dia anterior")).toEqual(["/renda-fixa?source=di&day=2025-12-19"]);
  expect(addressesFromDay("2025-12-22", DayControl, control, "Dia seguinte")).toEqual(["/renda-fixa?source=di&day=2025-12-23"]);
  expect(addressesFromDay("2025-12-19", DayControl, control, "Dia anterior")).toEqual([]);
});

test("two quick clicks on an arrow move two days", () => {
  const addresses = addressesFromDay("2025-12-23", DayControl, { fieldName: "Dia da curva" }, "Dia anterior", "Dia anterior");
  expect(addresses.at(-1)).toBe("/renda-fixa?source=di&day=2025-12-19");
});

test("an arrow at the end of the published days is announced as unavailable", () => {
  const unavailableArrows = (day) => {
    const html = renderDay(day, h(DayControl, { key: "day", fieldName: "Dia da curva" }));
    return [...html.matchAll(/aria-label="([^"]+)" aria-disabled="true"/g)].map((match) => match[1]);
  };
  expect(unavailableArrows("2025-12-19")).toEqual(["Dia anterior"]);
  expect(unavailableArrows("2025-12-26")).toEqual(["Dia seguinte"]);
  expect(unavailableArrows("2025-12-22")).toEqual([]);
  expect(unavailableArrows("2025-03-10")).toEqual([]);
});

test("the last day leaves the address without a day, so the link follows new publications", () => {
  const control = { fieldName: "Dia da curva" };
  expect(addressesFromDay("2025-12-22", DayControl, control, "Último dia")).toEqual(["/renda-fixa?source=di"]);
  expect(addressesFromDay("2025-12-23", DayControl, control, "Dia seguinte")).toEqual(["/renda-fixa?source=di"]);
  expect(addressesFromDay(undefined, DayControl, control, "Último dia")).toEqual([]);
});

test("the empty state leads to the first day", () => {
  expect(addressesFromDay("2025-03-10", EmptyDay, { reason: "Sem dado." }, "Ir para o primeiro dia")).toEqual(["/renda-fixa?source=di&day=2025-12-19"]);
});
