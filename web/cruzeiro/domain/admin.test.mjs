import { expect, test } from "bun:test";
import fixture from "./account-api-fixture.json";
import { activeKeys } from "./keys";
import {
  changeApplies,
  changeBody,
  adminUserSchema,
  ageText,
  auditDirectory,
  auditDetailSchema,
  auditEventSchema,
  auditSentence,
  displayName,
  firstName,
  heldKeySchema,
  inviteLink,
  inviteSchema,
  inviteState,
  isAdmin,
  isLastOwner,
  issuedInviteSchema,
  listedPeople,
  parseCount,
  pendingRequestSchema,
  readLimits,
  retryDate,
  roleAndStatus,
  worthListing,
} from "./admin";

const now = new Date("2026-12-12T13:00:00Z");
const admin = fixture.admin;
const users = admin.users.items.map((item) => adminUserSchema.parse(item));
const invites = admin.invites.items.map((item) => inviteSchema.parse(item));
const keys = admin.keys.items.map((item) => heldKeySchema.parse(item));
const events = admin.audit.items.map((item) => auditEventSchema.parse(item));
const directory = auditDirectory(users, invites, keys);

test("the admin shapes of the API pass validation", () => {
  for (const item of admin.requests.items) expect(pendingRequestSchema.safeParse(item).success).toBe(true);
  expect(issuedInviteSchema.safeParse(admin.issued).success).toBe(true);
  expect(adminUserSchema.safeParse({ ...admin.users.items[0], role: "reader" }).success).toBe(false);
  expect(inviteSchema.safeParse({ ...admin.invites.items[0], expires_at: undefined }).success).toBe(false);
});

test("only active owners are admins", () => {
  expect(isAdmin({ ...fixture.me.owner })).toBe(true);
  expect(isAdmin(fixture.me.member)).toBe(false);
  expect(isAdmin({ ...fixture.me.owner, status: "suspended" })).toBe(false);
});

test("the people list keeps active and suspended people and finds the last owner", () => {
  expect(listedPeople(users).map((user) => firstName(user.name))).toEqual(["Ana", "Bruno", "Maria"]);
  expect(isLastOwner(users[0], users)).toBe(true);
  expect(isLastOwner(users[1], users)).toBe(false);
  expect(isLastOwner(users[0], [...users, { ...users[1], id: "x", role: "owner" }])).toBe(false);
  expect(roleAndStatus(users[0])).toBe("Titular · ativa");
  expect(roleAndStatus(users[1])).toBe("Membro · ativo");
  expect(roleAndStatus(users[2])).toBe("Membro · suspensa");
});

test("ages and the new-request date read in Portuguese", () => {
  expect(ageText("2026-12-10T13:00:00Z", now)).toBe("há 2 dias");
  expect(ageText("2026-12-11T12:00:00Z", now)).toBe("há 1 dia");
  expect(ageText("2026-12-12T09:00:00Z", now)).toBe("há 4 horas");
  expect(ageText("2026-12-12T12:30:00Z", now)).toBe("há pouco");
  expect(retryDate(now)).toBe("11 de janeiro de 2027");
});

test("invitations are open, used, expired or revoked, in the approved words", () => {
  const states = invites.map((invite) => inviteState(invite, now));
  expect(states.map((state) => state.kind)).toEqual(["used", "expired", "revoked", "open"]);
  expect(states[0].text).toBe("Usado em 12 de dezembro de 2026");
  expect(states[3].text).toBe("Aberto até 19 de dezembro de 2026");
});

test("the invite link keeps the secret in the fragment", () => {
  expect(inviteLink("https://site.example", "abc")).toBe("https://site.example/app/acesso/convite#abc");
});

test("limits are typed with thousands dots and must be within the API's ceilings", () => {
  expect(parseCount("10.000")).toBe(10000);
  expect(parseCount("abc")).toBeNull();
  expect(parseCount("")).toBeNull();
  const good = readLimits({ requests_per_minute: "60", requests_per_day: "10.000", files_per_hour: "30" });
  expect(good).toEqual({ ok: true, limits: { requests_per_minute: 60, requests_per_day: 10000, files_per_hour: 30 } });
  const tooMany = readLimits({ requests_per_minute: "601", requests_per_day: "1", files_per_hour: "1" });
  expect(!tooMany.ok && tooMany.message).toContain("1 a 600");
  expect(readLimits({ requests_per_minute: "1", requests_per_day: "100.001", files_per_hour: "1" }).ok).toBe(false);
  expect(readLimits({ requests_per_minute: "1", requests_per_day: "1", files_per_hour: "0" }).ok).toBe(false);
});

test("only unexpired, uncanceled keys are listed for administration", () => {
  expect(activeKeys(keys, now).length).toBe(1);
  expect(activeKeys([{ ...keys[0], revoked_at: "2026-12-01T00:00:00Z" }], now)).toEqual([]);
});

test("the history names people, invitations and keys where the API lets us", () => {
  expect(auditSentence(events[1], directory)).toBe("Ana revogou o convite de daniel@example.org.");
  expect(
    auditSentence(
      events.find((event) => event.actor_id.endsWith("013")),
      directory,
    ),
  ).toBe("Pessoa excluída criou uma chave.");
  expect(displayName("")).toBe("Pessoa excluída");
});

test("a request decision names the applicant and the role granted when the log has the detail", () => {
  expect(auditSentence(events[0], directory)).toBe("Ana aprovou o pedido de Bruno como Membro.");
  const refused = events.find((event) => event.action === "request.refused");
  expect(auditSentence(refused, directory)).toBe("Ana recusou o pedido de Maria.");
});

test("an account change says suspended, reactivated or the new role when the log has the detail", () => {
  const changes = events.filter((event) => event.action === "account.change");
  expect(changes.map((event) => auditSentence(event, directory))).toEqual([
    "Ana suspendeu o acesso de Maria.",
    "Ana tornou Bruno Titular.",
    "Ana reativou o acesso de Maria.",
    "Ana alterou a conta de Maria.",
  ]);
});

test("when the people list is not available the history keeps the general sentences", () => {
  const withoutPeople = auditDirectory(null, invites, keys);
  expect(auditSentence(events[0], withoutPeople)).toBe("Alguém aprovou um pedido de acesso.");
  const change = events.find((event) => event.action === "account.change" && event.detail?.status_to === "suspended");
  expect(auditSentence(change, withoutPeople)).toBe("Alguém alterou a conta de outra pessoa.");
  const unknownApplicant = { ...events[0], detail: { applicant_id: "00000000-0000-4000-8000-000000009999", role: "member" } };
  expect(auditSentence(unknownApplicant, directory)).toBe("Ana aprovou um pedido de acesso.");
});

test("the audit detail is a strict typed object", () => {
  expect(auditDetailSchema.safeParse({ applicant_id: "not-a-uuid" }).success).toBe(false);
  expect(auditDetailSchema.safeParse({ role: "reader" }).success).toBe(false);
  expect(auditDetailSchema.safeParse({ status_to: "deleted" }).success).toBe(false);
  expect(auditDetailSchema.safeParse({ unexpected: "x" }).success).toBe(false);
  expect(auditDetailSchema.safeParse({ role: "member" }).success).toBe(true);
});

test("a detail this site does not understand degrades only its own entry", () => {
  const base = events[0];
  for (const detail of [{ applicant_id: "not-a-uuid" }, { unexpected: "x" }, { role: "reader" }]) {
    const parsed = auditEventSchema.safeParse({ ...base, detail });
    expect(parsed.success).toBe(true);
    expect(parsed.data.detail).toBeNull();
    expect(auditSentence(parsed.data, directory)).toBe("Ana aprovou um pedido de acesso.");
  }
  expect(auditEventSchema.safeParse({ ...base, detail: null }).success).toBe(true);
  expect(auditEventSchema.safeParse({ ...base, detail: undefined }).success).toBe(true);
});

test("older entries without detail keep the general sentences", () => {
  expect(auditSentence({ ...events[0], detail: null }, directory)).toBe("Ana aprovou um pedido de acesso.");
  expect(auditSentence({ ...events[0], detail: undefined, action: "request.refused" }, directory)).toBe("Ana recusou um pedido de acesso.");
});

test("a failed action says it did not finish, and identity refreshes are not listed", () => {
  expect(auditSentence({ ...events[1], result: "denied" }, directory)).toContain("A ação não foi concluída.");
  expect(events.filter(worthListing).length).toBe(events.length - 1);
  expect(auditSentence({ ...events[1], action: "something.new" }, directory)).toContain("(something.new)");
});

test("admin calls use the admin routes and methods the API defines", async () => {
  const { approveRequest, changeKeyLimits, changeUser, createInvite, readAuditPage, refuseRequest, revokeInvite, cancelAnyKey } = await import("./admin-client");
  const calls = [];
  const respond = (response) => async (input, init) => {
    calls.push({ input, init });
    return response;
  };
  const empty = () => new Response(null, { status: 204 });
  const json = (status, body) => new Response(JSON.stringify(body), { status });
  expect(await approveRequest(respond(empty()), "r1")).toEqual({ ok: true });
  expect(await refuseRequest(respond(empty()), "r1")).toEqual({ ok: true });
  expect(await revokeInvite(respond(empty()), "i1")).toEqual({ ok: true });
  expect(await cancelAnyKey(respond(empty()), "AbCdEfGh0001")).toEqual({ ok: true });
  const user = await changeUser(respond(json(200, admin.users.items[1])), "u1", { role: "owner", status: "active" });
  expect(user.ok).toBe(true);
  const limits = await changeKeyLimits(respond(json(200, {})), "AbCdEfGh0001", { requests_per_minute: 1, requests_per_day: 2, files_per_hour: 3 });
  expect(limits.ok).toBe(true);
  const issued = await createInvite(respond(json(201, admin.issued)), "  ");
  expect(issued.ok && issued.data.credential).toBe(admin.issued.credential);
  const page = await readAuditPage(respond(json(200, admin.audit)), 20, null);
  expect(page.kind === "page" && page.nextCursor).toBe("cursor-older");
  expect(calls.map((call) => `${call.init.method} ${call.input}`)).toEqual([
    "POST /account-api/admin/access-requests/r1/approve",
    "POST /account-api/admin/access-requests/r1/refuse",
    "DELETE /account-api/admin/invites/i1",
    "DELETE /account-api/admin/keys/AbCdEfGh0001",
    "PATCH /account-api/admin/users/u1",
    "PATCH /account-api/admin/keys/AbCdEfGh0001",
    "POST /account-api/admin/invites",
    "GET /account-api/admin/audit?limit=20",
  ]);
  expect(JSON.parse(calls[4].init.body)).toEqual({ role: "owner", status: "active" });
  expect(JSON.parse(calls[6].init.body)).toEqual({});
});

test("an owner-only route answers 403 and the message says so", async () => {
  const { listPendingRequests } = await import("./admin-client");
  const denied = { type: "about:blank", title: "owner_required", status: 403, code: "owner_required", detail: "Active owner required", request_id: "x" };
  const read = await listPendingRequests(async () => new Response(JSON.stringify(denied), { status: 403 }));
  expect(read.kind === "failed" && read.failure.message).toContain("Só titulares");
});

test("an invitation is named by the person with that address, or by the address when nobody has it", () => {
  const forCarla = { ...events[1], target_id: invites[1].id };
  expect(auditSentence({ ...forCarla, action: "invite.create" }, directory)).toBe("Ana criou um convite para Carla.");
  expect(auditSentence({ ...forCarla, action: "invite.revoke" }, directory)).toBe("Ana revogou o convite de Carla.");
  expect(auditSentence(events[1], directory)).toBe("Ana revogou o convite de daniel@example.org.");
});

test("a change applies only to a person in the state it starts from", () => {
  const [ana, bruno, maria] = users;
  expect(changeApplies("role", bruno)).toBe(true);
  expect(changeApplies("suspend", bruno)).toBe(true);
  expect(changeApplies("reactivate", bruno)).toBe(false);
  expect(changeApplies("reactivate", maria)).toBe(true);
  expect(changeApplies("role", maria)).toBe(false);
  expect(changeApplies("suspend", maria)).toBe(false);
  expect(changeApplies("role", { ...ana, status: "pending" })).toBe(false);
});

test("the change body keeps what is not being changed", () => {
  const [ana, bruno, maria] = users;
  expect(changeBody("role", bruno)).toEqual({ role: "owner", status: "active" });
  expect(changeBody("role", ana)).toEqual({ role: "member", status: "active" });
  expect(changeBody("suspend", ana)).toEqual({ role: "owner", status: "suspended" });
  expect(changeBody("reactivate", maria)).toEqual({ role: "member", status: "active" });
});
