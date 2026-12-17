import { expect, test } from "bun:test";
import { matchesSearch } from "./search-match";

const petrobras = { key: "acao_PETR4", label: "Petrobras PN", code: "PETR4", sourceLabel: "Ação" };
const bolsa = { key: "acao_B3SA3", label: "B3 ON", code: "B3SA3", sourceLabel: "Ação" };
const selic = { key: "selic", label: "Meta Selic", code: "SELIC", sourceLabel: "Banco Central" };

test("a stock is found by its code in any case", () => {
  expect(matchesSearch(petrobras, "PETR4")).toBe(true);
  expect(matchesSearch(petrobras, "petr4")).toBe(true);
  expect(matchesSearch(bolsa, "B3SA3")).toBe(true);
  expect(matchesSearch(bolsa, "b3sa")).toBe(true);
});

test("a stock is found by its name", () => {
  expect(matchesSearch(petrobras, "Petrobras")).toBe(true);
  expect(matchesSearch(petrobras, "petrobras pn")).toBe(true);
});

test("other entries are not matched, and a catalog series is found by its name or code", () => {
  expect(matchesSearch(bolsa, "PETR4")).toBe(false);
  expect(matchesSearch(selic, "PETR4")).toBe(false);
  expect(matchesSearch(selic, "meta")).toBe(true);
  expect(matchesSearch(selic, "selic")).toBe(true);
});
