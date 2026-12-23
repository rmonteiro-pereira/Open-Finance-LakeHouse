import { expect, test } from "bun:test";
import { queryHref } from "./query";
import { trackRequestedQuery } from "./requested-query";

test("two changes made before the first answer both reach the address", () => {
  const requested = trackRequestedQuery({ source: "di" });
  requested.request({ day: "2025-12-22" });
  expect(queryHref("/renda-fixa", requested.request({ compare: "7" }), {})).toBe("/renda-fixa?source=di&day=2025-12-22&compare=7");
});

test("the page on screen replaces the pending requests, also when it is the page of before", () => {
  const shown = { source: "di" };
  const requested = trackRequestedQuery(shown);
  requested.request({ day: "2025-12-22" });
  requested.settle(shown);
  expect(requested.request({ compare: "7" })).toEqual({ source: "di", compare: "7" });
  expect(shown).toEqual({ source: "di" });
});

test("a single change gives the same address as before, with lists, order and removed fields", () => {
  const shown = { q: "ipca", columns: ["value", "date"], page: "3", order: "name" };
  const cases = [{ order: "date", page: "" }, { columns: "value" }, { period: "1A" }, { q: "" }, { page: "" }];
  for (const changes of cases) {
    const address = queryHref("/series", trackRequestedQuery(shown).request(changes), {});
    expect(address).toBe(queryHref("/series", shown, changes));
  }
});
