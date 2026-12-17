import { expect, test } from "bun:test";
import fixture from "./account-api-fixture.json";
import { followButtonText, MAX_COMPARISON_NAME, comparisonDetails, comparisonHref, comparisonNameProblem, followedSeriesSchema, savedComparisonSchema, storedDefinition } from "./saved";
import { deleteSavedComparison, followSeries, listSavedComparisons, saveComparison, unfollowSeries } from "./saved-client";
import { seriesCard, signedChange, sparklinePoints, stockCard, stockCards } from "./saved-view";
import { shortDate } from "./account";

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
  expect(!unknown.ok && unknown.failure.message).toContain("não está disponível");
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
  expect(card.change).toBe("▲ +4,50 p.p.");
  expect(card.trend).toEqual([0.1, 0.31]);
  expect(sparklinePoints([1])).toBe("");
  expect(sparklinePoints(card.trend).split(" ").length).toBe(2);
});

test("changes carry an arrow and an explicit sign", () => {
  expect(signedChange(-1.25, " p.p.")).toBe("▼ -1,25 p.p.");
  expect(signedChange(0.18, " p.p.")).toBe("▲ +0,18 p.p.");
  expect(signedChange(0, "%")).toBe("→ +0,00%");
  expect(signedChange(null, "%")).toBe("Sem base em 12 meses");
});

test("saved dates read dd/mm/yyyy", () => {
  expect(shortDate("2026-12-12T13:30:00.000000Z")).toBe("12/12/2026");
  expect(shortDate("2026-12-13T01:00:00Z")).toBe("12/12/2026");
  expect(shortDate("nope")).toBe("");
});

test("a followed stock shows its last close and the day's change and links to its page", () => {
  const summary = {
    company: { code: "PETR4", name: "Petrobras", sector: "Petróleo" },
    last: { date: "2026-12-16", open: 38, high: 39, low: 37, close: 38.5, volume: 1000, previous: 38 },
    yearLow: 30,
    yearHigh: 40,
    recent: [
      { date: "2026-12-15", open: 37, high: 38, low: 36, close: 38, volume: 1, previous: 37 },
      { date: "2026-12-16", open: 38, high: 39, low: 37, close: 38.5, volume: 1, previous: 38 },
    ],
  };
  const card = stockCard(summary);
  expect(card.key).toBe("acao_PETR4");
  expect(card.name).toBe("Petrobras");
  expect(card.href).toBe("/acoes/petr4");
  expect(card.value).toBe("R$ 38,50");
  expect(card.change).toBe("▲ +1,32%");
  expect(card.changeNote).toBe("No dia");
  expect(card.trend).toEqual([38, 38.5]);
  expect(Object.keys(stockCards([summary]))).toEqual(["acao_PETR4"]);
});

test("a stock key is accepted by follow and save like any series key", async () => {
  const follow = recording(answer(201, { series: "acao_PETR4", created_at: "2026-12-12T13:30:00.000000Z" }));
  expect((await followSeries(follow.fetcher, "acao_PETR4")).ok).toBe(true);
  expect(JSON.parse(follow.calls[0].init.body)).toEqual({ series: "acao_PETR4" });
  const definition = { name: "Petrobras e dólar", series: ["acao_PETR4", "usd_brl"], period: "1y", mode: "percent_change" };
  const save = recording(answer(201, { ...fixture.saved.comparisons.items[0], ...definition }));
  expect((await saveComparison(save.fetcher, definition)).ok).toBe(true);
  expect(JSON.parse(save.calls[0].init.body).series).toEqual(["acao_PETR4", "usd_brl"]);
});

test("the follow button is unusable until the list is known and never offers Seguir when the list cannot be read", () => {
  expect(followButtonText("unknown", "série")).toEqual({ label: "Seguir a série", usable: false });
  expect(followButtonText("not-following", "ação")).toEqual({ label: "Seguir a ação", usable: true });
  expect(followButtonText("following", "série")).toEqual({ label: "Seguindo", accessibleName: "Seguindo. Parar de seguir a série", usable: true });
  const unavailable = followButtonText("unavailable", "série");
  expect(unavailable.usable).toBe(false);
  expect(unavailable.label).toBe("Seguir indisponível");
  expect(unavailable.label).not.toMatch(/^Seguir a/);
});
