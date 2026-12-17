import { expect, test } from "bun:test";
import fixture from "./account-api-fixture.json";
import { MAX_COMPARISON_NAME, catalogOnly, comparisonDetails, comparisonHref, comparisonNameProblem, followedSeriesSchema, savedComparisonSchema, storedDefinition } from "./saved";
import { deleteSavedComparison, followSeries, listSavedComparisons, saveComparison, unfollowSeries } from "./saved-client";
import { seriesCard, sparklinePoints } from "./saved-view";

function answer(status, body) {
  return new Response(body === undefined ? null : JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}
function recording(response) {
  const calls = [];
  return {
    calls,
    fetcher: async (input, init) => {
      calls.push({ input, init });
      return response;
    },
  };
}

test("the API's saved shapes pass validation", () => {
  for (const item of fixture.saved.followed.items) expect(followedSeriesSchema.safeParse(item).success).toBe(true);
  for (const item of fixture.saved.comparisons.items) expect(savedComparisonSchema.safeParse(item).success).toBe(true);
  expect(savedComparisonSchema.safeParse({ ...fixture.saved.comparisons.items[0], period: "5y" }).success).toBe(false);
});

test("the comparison screen's words map to the stored ones and back", () => {
  expect(storedDefinition("2A", "Base 100")).toEqual({ period: "2y", mode: "base_100" });
  expect(storedDefinition("Tudo", "Variação %")).toEqual({ period: "all", mode: "percent_change" });
  const item = fixture.saved.comparisons.items[0];
  expect(comparisonHref(item)).toBe("/comparar?selected=selic_meta%2Cipca%2Cinpc&period=2A&mode=Base+100");
  expect(comparisonDetails(item, "12 de dezembro de 2026")).toBe("2A · Base 100 · Salva em 12 de dezembro de 2026");
});

test("stocks are left out because the account service stores catalog series only", () => {
  expect(catalogOnly(["selic_meta", "acao_PETR4", "ipca"])).toEqual(["selic_meta", "ipca"]);
});

test("a comparison name has 1 to 120 characters that are not only spaces", () => {
  expect(comparisonNameProblem("   ")).toContain("pelo menos um caractere");
  expect(comparisonNameProblem("a".repeat(MAX_COMPARISON_NAME + 1))).toContain("120");
  expect(comparisonNameProblem("Juros e inflação")).toBeNull();
});

test("following, unfollowing, saving and deleting use the account routes", async () => {
  const follow = recording(answer(201, fixture.saved.followed.items[0]));
  expect((await followSeries(follow.fetcher, "selic_meta")).ok).toBe(true);
  expect(follow.calls[0].input).toBe("/account-api/followed-series");
  expect(JSON.parse(follow.calls[0].init.body)).toEqual({ series: "selic_meta" });
  const unfollow = recording(new Response(null, { status: 204 }));
  expect(await unfollowSeries(unfollow.fetcher, "selic_meta")).toEqual({ ok: true });
  expect(unfollow.calls[0].input).toBe("/account-api/followed-series/selic_meta");
  const save = recording(answer(201, fixture.saved.comparisons.items[0]));
  const definition = { name: "Juros e inflação", series: ["selic_meta", "ipca"], period: "2y", mode: "base_100" };
  expect((await saveComparison(save.fetcher, definition)).ok).toBe(true);
  expect(JSON.parse(save.calls[0].init.body)).toEqual(definition);
  const remove = recording(new Response(null, { status: 204 }));
  expect(await deleteSavedComparison(remove.fetcher, "9a8b7c6d")).toEqual({ ok: true });
  expect(remove.calls[0].input).toBe("/account-api/saved-comparisons/9a8b7c6d");
});

test("the limits and unknown series explain themselves", async () => {
  const full = await followSeries(recording(answer(409, fixture.problems.conflict)).fetcher, "ipca");
  expect(!full.ok && full.failure.message).toContain("Limite de 200 séries");
  const unknown = await followSeries(recording(answer(404, fixture.problems.invite_unavailable)).fetcher, "nada");
  expect(!unknown.ok && unknown.failure.message).toContain("não está no catálogo");
  const comparisons = await saveComparison(recording(answer(409, fixture.problems.conflict)).fetcher, { name: "x", series: ["a"], period: "all", mode: "base_100" });
  expect(!comparisons.ok && comparisons.failure.message).toContain("Limite de 50 comparações");
  const read = await listSavedComparisons(recording(answer(503, fixture.problems.unavailable)).fetcher);
  expect(read.kind).toBe("failed");
});

test("a followed series card carries the catalog's own numbers", () => {
  const row = {
    key: "ipca",
    label: "IPCA",
    code: "SGS 433",
    sourceLabel: "IBGE",
    unit: "percent",
    latest: ["2026-11-01", 0.31],
    annualChange: 4.5,
    trend: [
      ["2026-10-01", 0.1],
      ["2026-11-01", 0.31],
    ],
  };
  const card = seriesCard(row);
  expect(card.href).toBe("/series/ipca");
  expect(card.source).toBe("IBGE · SGS 433");
  expect(card.value).toBe("0,31%");
  expect(card.trend).toEqual([0.1, 0.31]);
  expect(sparklinePoints([1])).toBe("");
  expect(sparklinePoints(card.trend).split(" ").length).toBe(2);
});
