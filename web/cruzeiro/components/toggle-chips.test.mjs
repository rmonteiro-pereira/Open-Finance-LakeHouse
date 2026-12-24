import { expect, test } from "bun:test";
import { createElement as h } from "react";
import { addressesAfterClicks, renderAtAddress } from "../test-support/browser-address.mjs";
import { LineSwatch } from "./line-swatch";
import { LineLimitNote, PinDayButton, UnpinDayButton } from "./pinned-days";
import { RateOptions } from "./rate-options";
import { ToggleChips, UrlToggleChips } from "./toggle-chips";

const comparisons = { field: "compare", label: "Comparar com" };
const chips = [
  { value: "main", label: "18/12/26", pressed: true, fixed: true, spokenName: "Data principal: 18/12/2026" },
  { value: "7", label: "1 semana", pressed: false, day: "2026-12-11" },
  { value: "30", label: "1 mês", pressed: true, day: "2026-11-18" },
];

test("a row of options marks the current one and names the short texts", () => {
  const options = [
    ["1A", "1A", "1A: último ano"],
    ["5A", "5A", "5A: últimos 5 anos"],
  ];
  const html = renderAtAddress(h(RateOptions, { field: "period", label: "Período", value: "1A", id: "periods", options }));
  expect(html).toStartWith('<div class="options" id="periods" role="group" aria-label="Período">');
  expect(html).toContain('aria-pressed="true" aria-label="1A: último ano">1A</button>');
  expect(html).toContain('aria-pressed="false" aria-label="5A: últimos 5 anos">5A</button>');
});

test("an option writes only its own field and the current one asks for nothing", () => {
  const options = [
    ["di", "DI futuro"],
    ["tesouro", "Tesouro Direto"],
  ];
  const props = { field: "source", label: "Fonte", value: "di", options };
  const query = { source: "di", day: "2026-12-18" };
  expect(addressesAfterClicks(RateOptions, props, ["Tesouro Direto"], { query })).toEqual(["/renda-fixa?source=tesouro&day=2026-12-18"]);
  expect(addressesAfterClicks(RateOptions, props, ["DI futuro"], { query })).toEqual([]);
});

test("a chip shows its sample, label and short date", () => {
  const sample = h(LineSwatch, { color: "--d-c2", dash: "8 4", width: 2 });
  const html = renderAtAddress(h(ToggleChips, { label: "Curvas", onToggle: () => {}, chips: [{ ...chips[1], sample }] }));
  expect(html).toContain('stroke="var(--d-c2)" stroke-width="2" stroke-dasharray="8 4"');
  expect(html).toContain('</svg>1 semana<time dateTime="2026-12-11"><span class="atomic">11/12/26</span></time></button>');
});

test("a line without data is disabled and says so after its label", () => {
  const html = renderAtAddress(h(ToggleChips, { label: "Curvas", onToggle: () => {}, chips: [{ value: "real", label: "Juro real", note: " · sem dado", pressed: false, disabled: true }] }));
  expect(html).toContain('<button type="button" aria-pressed="false" disabled="">Juro real · sem dado</button>');
});

const comparedAfter = (compare, ...names) => {
  const addresses = addressesAfterClicks(UrlToggleChips, { ...comparisons, chips }, names, { query: { compare } });
  return addresses.map((address) => new URLSearchParams(address.split("?")[1]).get("compare"));
};

test("comparison chips turn on at the end, turn off, and remember that all are off", () => {
  expect(comparedAfter("30,365", "1 semana")).toEqual(["30,365,7"]);
  expect(comparedAfter("30,365", "1 mês")).toEqual(["365"]);
  expect(comparedAfter("30", "1 mês")).toEqual(["none"]);
});

test("two chips clicked before the page answers both count", () => {
  expect(comparedAfter("30,365", "1 semana", "1 mês").at(-1)).toBe("365,7");
});

test("a change of another field does not erase a day still waiting for the server", () => {
  function DayAndPin() {
    const dayChoice = h(RateOptions, { field: "day", label: "Dia", value: "", options: [["2026-12-11", "11/12"]] });
    return h("div", null, dayChoice, h(PinDayButton, { day: "2026-12-18", pinned: [], comparedCount: 1 }));
  }
  const addresses = addressesAfterClicks(DayAndPin, {}, ["11/12", "Fixar este dia"], { query: { source: "di" } });
  expect(addresses.at(-1)).toBe("/renda-fixa?source=di&day=2026-12-11&pinned=2026-12-18");
});

test("a quick click back to the option on screen counts", () => {
  const options = [
    ["di", "DI futuro"],
    ["tesouro", "Tesouro Direto"],
  ];
  const props = { field: "source", label: "Fonte", value: "di", options };
  const addresses = addressesAfterClicks(RateOptions, props, ["Tesouro Direto", "DI futuro"], { query: { source: "di" } });
  expect(addresses).toEqual(["/renda-fixa?source=tesouro", "/renda-fixa?source=di"]);
});

test("another source takes the fields of the old one out of the address", () => {
  const options = [
    ["di", "DI futuro"],
    ["tesouro", "Tesouro Direto"],
  ];
  const props = { field: "source", label: "Fonte", value: "di", options, clears: ["day", "pinned", "curve"] };
  const query = { source: "di", view: "many", day: "2026-05-04", pinned: "2026-04-30", curve: "real,DAPK29" };
  expect(addressesAfterClicks(RateOptions, props, ["Tesouro Direto"], { query })).toEqual(["/renda-fixa?source=tesouro&view=many"]);
});

test("the main day is announced as a chip that cannot be turned off", () => {
  const html = renderAtAddress(h(ToggleChips, { label: "Datas", chips: chips.slice(0, 1), onToggle: () => {} }));
  expect(html).toContain('aria-pressed="true" aria-label="Data principal: 18/12/2026" aria-disabled="true"><span class="atomic">18/12/26</span></button>');
});

test("a day is pinned on top of the others and never on a full chart", () => {
  const pin = { day: "2026-12-18", pinned: ["2026-12-01"], comparedCount: 4 };
  const address = addressesAfterClicks(PinDayButton, pin, ["Fixar este dia"], { query: { pinned: "2026-12-01" } })[0];
  expect(new URLSearchParams(address.split("?")[1]).get("pinned")).toBe("2026-12-01,2026-12-18");
  expect(renderAtAddress(h(PinDayButton, pin))).not.toContain("disabled");
  for (const change of [{ comparedCount: 5 }, { pinned: ["2026-12-18"] }]) {
    const unavailable = { ...pin, ...change };
    const html = renderAtAddress(h(PinDayButton, unavailable));
    expect(html).toContain('aria-disabled="true"');
    expect(html).not.toContain('disabled=""');
    expect(addressesAfterClicks(PinDayButton, unavailable, ["Fixar este dia"], { query: {} })).toEqual([]);
  }
});

test("two clicks on a pinned day take it out and do not put it back", () => {
  const props = { day: "2026-12-18", pressed: true, children: "Fixada · Tirar" };
  const addresses = addressesAfterClicks(UnpinDayButton, props, ["Tirar", "Tirar"], { query: { pinned: "2026-12-18", view: "many" } });
  expect(addresses).toEqual(["/renda-fixa?view=many"]);
});

test("the focus moves from a day that was unpinned to the button that pins", () => {
  const focused = [];
  addressesAfterClicks(UnpinDayButton, { day: "2026-12-18", children: "Tirar" }, ["Tirar"], { query: { pinned: "2026-12-18" }, focused });
  expect(focused).toEqual(["pin-day"]);
  expect(renderAtAddress(h(PinDayButton, { day: "2026-12-18", pinned: [], comparedCount: 1 }))).toContain('id="pin-day"');
});

test("a full chart says why no other line fits", () => {
  expect(renderAtAddress(h(LineLimitNote, { counting: "lines" }))).toBe('<span class="meta" role="status">Máximo de cinco linhas. Tire uma data para acrescentar outra.</span>');
});
