import { expect, test } from "bun:test";
import { createElement as h } from "react";
import { addressesAfterPicks, renderAtAddress } from "../test-support/browser-address.mjs";
import { trackRequestedQuery } from "../domain/requested-query";
import { BondPicker } from "./bond-picker";
import { MeetingChoice } from "./meeting-choice";
import { AskedQuery, UrlContext } from "./url-controls";
import { useMeetingChoice } from "./use-meeting-choice";

const bonds = [
  ["a", "Título inventado 2040"],
  ["b", "Título inventado com um nome comprido 2045"],
];
const selectIn = (html) => /<select([^>]*)>(.*?)<\/select>/.exec(html).slice(1);
const pickerOf = (props) => selectIn(renderAtAddress(h(BondPicker, { choices: bonds, comparedCount: 1, ...props })));
const meetings = ["2031-01-29", "2031-03-19", "2031-05-07"].map((date, index) => ({ key: `R${index + 1}/2031`, date }));

test("the picker of bonds is the select of the browser, with a name and every option", () => {
  const [attributes, options] = pickerOf({});
  expect(attributes).toContain('id="add-bond" aria-label="Comparar com outro título" autoComplete="off"');
  expect(attributes).not.toMatch(/disabled|inert/);
  expect(options).toBe(`<option value="a" selected="">${bonds[0][1]}</option><option value="b">${bonds[1][1]}</option>`);
});

test("a full chart turns the picker off, and with no bond left the box says so", () => {
  expect(pickerOf({ comparedCount: 4 })[0]).toContain('disabled=""');
  const [attributes, options] = pickerOf({ choices: [] });
  expect(attributes).toContain('disabled=""');
  expect(options).toBe('<option value="" selected="">sem outro título</option>');
});

test("the list of meetings shows the one of the page and writes the pick in the address", () => {
  const props = { chosen: meetings[1], meetings, period: "Tudo" };
  const [attributes, options] = selectIn(renderAtAddress(h(MeetingChoice, props)));
  expect(attributes).toContain('aria-label="Reunião" autoComplete="off"');
  expect(options).toContain('<option value="R2/2031" selected="">19/03/2031</option>');
  const query = { day: "2030-12-20", meeting: "R2/2031" };
  const addresses = addressesAfterPicks(MeetingChoice, props, ["R3/2031", "R1/2031"], { query });
  expect(addresses.map((address) => Object.fromEntries(new URLSearchParams(address.split("?")[1])))).toEqual([
    { day: "2030-12-20", meeting: "R3/2031" },
    { day: "2030-12-20", meeting: "R1/2031" },
  ]);
  expect(addressesAfterPicks(MeetingChoice, props, ["R2/2031"], { query })).toEqual([]);
});

test("while the page loads, the list shows the meeting asked for last with any control", () => {
  const shownWith = (asked) =>
    selectIn(renderAtAddress(h(AskedQuery.Provider, { value: asked }, h(MeetingChoice, { chosen: meetings[0], meetings, period: "Tudo" }))))[1].match(/value="([^"]+)" selected/)[1];
  expect(shownWith({ meeting: "R3/2031" })).toBe("R3/2031");
  expect(shownWith(null)).toBe("R1/2031");
  // Another field was asked for, or a meeting that only the coming day has.
  expect(shownWith({ day: "2030-12-20" })).toBe("R1/2031");
  expect(shownWith({ meeting: "R8/2040" })).toBe("R1/2031");
});

test("every control that chooses a meeting tells the page what it asked for", () => {
  const asked = [];
  function ChooseTwice() {
    const chooseMeeting = useMeetingChoice();
    chooseMeeting("R2/2031");
    chooseMeeting("R3/2031");
    return null;
  }
  const state = { requested: trackRequestedQuery({ day: "2030-12-20" }), startNavigation: (_navigate, query) => asked.push(query) };
  renderAtAddress(h(UrlContext.Provider, { value: state }, h(ChooseTwice)));
  expect(asked).toEqual([
    { day: "2030-12-20", meeting: "R2/2031", page: undefined },
    { day: "2030-12-20", meeting: "R3/2031", page: undefined },
  ]);
});
