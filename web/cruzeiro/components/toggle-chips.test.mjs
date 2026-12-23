import { expect, test } from "bun:test";
import { createElement as h } from "react";
import { addressesAfterClick, renderAtAddress } from "../test-support/browser-address.mjs";
import { LineSwatch } from "./line-swatch";
import { LineLimitNote, PinDayButton, UnpinDayButton } from "./pinned-days";
import { ToggleChips, UrlToggleChips } from "./toggle-chips";
import { UrlOptions } from "./url-controls";

const comparisons = { field: "compare", label: "Comparar com", selected: ["30", "365"] };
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
  const html = renderAtAddress(h(UrlOptions, { field: "period", label: "Período", value: "1A", id: "periods", options }));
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
  expect(addressesAfterClick(UrlOptions, props, "Tesouro Direto", { query })).toEqual(["/renda-fixa?source=tesouro&day=2026-12-18"]);
  expect(addressesAfterClick(UrlOptions, props, "DI futuro", { query })).toEqual([]);
});

test("a chip shows its sample, label and short date", () => {
  const sample = h(LineSwatch, { color: "--d-c2", dash: "8 4", width: 2 });
  const html = renderAtAddress(h(ToggleChips, { label: "Curvas", onToggle: () => {}, chips: [{ ...chips[1], sample }] }));
  expect(html).toContain('stroke="var(--d-c2)" stroke-width="2" stroke-dasharray="8 4"');
  expect(html).toContain('</svg>1 semana<time dateTime="2026-12-11">11/12/26</time></button>');
});

test("a line without data is disabled and says so in its label", () => {
  const html = renderAtAddress(h(ToggleChips, { label: "Curvas", onToggle: () => {}, chips: [{ value: "real", label: "Juro real · sem dado", pressed: false, disabled: true }] }));
  expect(html).toContain('<button type="button" aria-pressed="false" disabled="">Juro real · sem dado</button>');
});

test("comparison chips turn on at the end, turn off, and remember that all are off", () => {
  const turnOn = addressesAfterClick(UrlToggleChips, { ...comparisons, chips }, "1 semana");
  expect(new URLSearchParams(turnOn[0].split("?")[1]).get("compare")).toBe("30,365,7");
  const turnOff = addressesAfterClick(UrlToggleChips, { ...comparisons, chips }, "1 mês");
  expect(turnOff).toEqual(["/renda-fixa?compare=365"]);
  const allOff = addressesAfterClick(UrlToggleChips, { ...comparisons, selected: ["30"], chips }, "1 mês");
  expect(allOff).toEqual(["/renda-fixa?compare=none"]);
});

test("a day is pinned once and never on a full chart", () => {
  const pin = { day: "2026-12-18", pinned: ["2026-12-01"], comparedCount: 4 };
  const address = addressesAfterClick(PinDayButton, pin, "Fixar este dia")[0];
  expect(new URLSearchParams(address.split("?")[1]).get("pinned")).toBe("2026-12-01,2026-12-18");
  expect(renderAtAddress(h(PinDayButton, pin))).not.toContain("disabled");
  expect(renderAtAddress(h(PinDayButton, { ...pin, comparedCount: 5 }))).toContain("disabled");
  expect(renderAtAddress(h(PinDayButton, { ...pin, pinned: ["2026-12-18"] }))).toContain("disabled");
});

test("taking out the only pinned day clears the field", () => {
  const props = { day: "2026-12-18", pinned: ["2026-12-18"], pressed: true, children: "Fixada · Tirar" };
  expect(addressesAfterClick(UnpinDayButton, props, "Tirar", { query: { pinned: "2026-12-18", view: "many" } })).toEqual(["/renda-fixa?view=many"]);
});

test("a full chart says why no other line fits", () => {
  const reason = (of) => renderAtAddress(h(LineLimitNote, { of })).replace(/<[^>]+>/g, "");
  expect(reason("linhas")).toBe("Máximo de cinco linhas. Tire uma data para acrescentar outra.");
  expect(reason("datas")).toBe("Máximo de cinco datas. Tire uma para acrescentar outra.");
  expect(reason("titulos")).toBe("Máximo de quatro títulos. Tire um para acrescentar outro.");
});
