import { expect, test } from "bun:test";
import fixture from "./account-api-fixture.json";
import { cancelKey, createKey, listKeys, renewKey } from "./keys-client";
import { MAX_ACTIVE_KEYS, activeKeys, issuedKeySchema, keyFormProblem, keyPrefix, keySchema, lastUseText, limitLines, scopeChips, usageText, validityDays } from "./keys";

const now = new Date("2026-12-17T12:00:00Z");

function answer(status, body) {
  return new Response(body === undefined ? null : JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}
function recording(responses) {
  const calls = [];
  const queue = Array.isArray(responses) ? [...responses] : [responses];
  const fetcher = async (input, init) => {
    calls.push({ input, init });
    return queue.length > 1 ? queue.shift() : queue[0];
  };
  return { fetcher, calls };
}

test("the API's key shapes pass validation", () => {
  for (const item of fixture.keys.page.items) expect(keySchema.safeParse(item).success).toBe(true);
  expect(issuedKeySchema.safeParse(fixture.keys.issued).success).toBe(true);
  expect(keySchema.safeParse({ ...fixture.keys.page.items[0], scopes: ["admin"] }).success).toBe(false);
});

test("only keys that are neither canceled nor expired are active", () => {
  const keys = fixture.keys.page.items.map((item) => keySchema.parse(item));
  expect(activeKeys(keys, now).map((item) => item.name)).toEqual(["Estudos"]);
});

test("a key shows its prefix, permissions and limits but never a secret", () => {
  const key = keySchema.parse(fixture.keys.page.items[0]);
  expect(keyPrefix(key)).toBe("cz_live_AbCdEfGh0001");
  expect(scopeChips(key)).toEqual(["Ver o catálogo", "Ler valores", "Baixar arquivos"]);
  expect(limitLines(key)).toEqual(["60 por minuto", "10.000 por dia", "30 arquivos por hora"]);
  expect(JSON.stringify(key)).not.toContain("credential");
});

test("dates, usage and validity read like the approved list", () => {
  expect(lastUseText("2026-12-12T13:30:00.000000Z")).toBe("12 de dezembro de 2026, às 10h30");
  expect(lastUseText(null)).toBe("Ainda não usada");
  expect(usageText(1)).toBe("1 de 10 chaves em uso.");
  expect(MAX_ACTIVE_KEYS).toBe(10);
  expect(validityDays(keySchema.parse(fixture.keys.page.items[0]))).toBe(365);
});

test("the create form says what is missing", () => {
  expect(keyFormProblem("  ", ["catalog:read"])).toContain("nome");
  expect(keyFormProblem("Estudos", [])).toContain("permissão");
  expect(keyFormProblem("x".repeat(201), ["catalog:read"])).toContain("200");
  expect(keyFormProblem("Estudos", ["catalog:read"])).toBeNull();
});

test("listing keys reads the page and sends Accept: application/json", async () => {
  const { fetcher, calls } = recording(answer(200, fixture.keys.page));
  const read = await listKeys(fetcher);
  expect(read.kind === "items" && read.items.length).toBe(3);
  expect(calls[0].input).toBe("/account-api/keys?limit=1000");
  expect(calls[0].init.headers.Accept).toBe("application/json");
  expect(calls[0].init.credentials).toBe("same-origin");
});

test("listing follows the cursor to the last page", async () => {
  const { listFollowedSeries } = await import("./saved-client");
  const { fetcher, calls } = recording([answer(200, fixture.saved.followedFirstPage), answer(200, fixture.saved.followedSecondPage)]);
  const read = await listFollowedSeries(fetcher);
  expect(read.kind === "items" && read.items.map((item) => item.series)).toEqual(["selic_meta", "ipca"]);
  expect(calls[1].input).toBe("/account-api/followed-series?limit=1000&cursor=cursor-page-two");
});

test("creating a key sends name, permissions and validity, and returns the credential once", async () => {
  const { fetcher, calls } = recording(answer(201, fixture.keys.issued));
  const created = await createKey(fetcher, "  Planilha ", ["catalog:read"], 90);
  expect(created.ok && created.data.credential).toBe(fixture.keys.issued.credential);
  expect(calls[0].input).toBe("/account-api/keys");
  expect(JSON.parse(calls[0].init.body)).toEqual({ name: "Planilha", scopes: ["catalog:read"], validity_days: 90 });
});

test("the ten-key limit and a missing key get their own messages", async () => {
  const limit = await createKey(recording(answer(409, fixture.problems.conflict)).fetcher, "Nova", ["catalog:read"], 365);
  expect(!limit.ok && limit.failure.message).toContain("10 chaves ativas");
  const gone = await renewKey(recording(answer(404, fixture.problems.invite_unavailable)).fetcher, "AbCdEfGh0001", 24);
  expect(!gone.ok && gone.failure.message).toContain("Esta chave não está mais disponível");
});

test("renewing sends the overlap in hours and canceling deletes the key", async () => {
  const renewal = recording(answer(201, fixture.keys.issued));
  await renewKey(renewal.fetcher, "AbCdEfGh0001", 72);
  expect(renewal.calls[0].input).toBe("/account-api/keys/AbCdEfGh0001/rotate");
  expect(JSON.parse(renewal.calls[0].init.body)).toEqual({ overlap_hours: 72 });
  const cancel = recording(new Response(null, { status: 204 }));
  expect(await cancelKey(cancel.fetcher, "AbCdEfGh0001")).toEqual({ ok: true });
  expect(cancel.calls[0].init.method).toBe("DELETE");
});

test("a malformed credential answer is refused", async () => {
  const created = await createKey(recording(answer(201, { key: fixture.keys.issued.key })).fetcher, "Nova", ["catalog:read"], 365);
  expect(created.ok).toBe(false);
});
