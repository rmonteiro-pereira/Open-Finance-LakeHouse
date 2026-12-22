import { expect, test } from "bun:test";
import fixture from "./account-api-fixture.json";
import { accessStage, dateText, failureFor, inviteCredential, mayAskAgain, personSchema, roleLabel, signInAddress, signInDestination, signOutAddress } from "./account";
import { acceptInvite, deleteAccount, previewInvite, readSession, requestAccess } from "./account-client";

const people = fixture.me;

function answer(status, body) {
  return new Response(body === undefined ? null : JSON.stringify(body), { status, headers: { "Content-Type": body ? "application/json" : "text/plain" } });
}
function recordingFetch(response) {
  const calls = [];
  const fetcher = async (input, init) => {
    calls.push({ input, init });
    if (response instanceof Error) throw response;
    return response;
  };
  return { fetcher, calls };
}

test("every account state the API can return reaches its screen", () => {
  const stages = Object.fromEntries(Object.entries(people).map(([name, person]) => [name, accessStage(personSchema.parse(person))]));
  expect(stages).toEqual({ first_sign_in: "request", request_sent: "pending", refused: "refused", suspended: "suspended", member: "member", owner: "member" });
});

test("a deleted account has no screen of its own", () => {
  expect(accessStage({ ...people.member, status: "deleted" })).toBe("unavailable");
});

test("a refused person may ask again only after the wait", () => {
  const refused = personSchema.parse(people.refused);
  expect(mayAskAgain(refused, new Date("2026-12-17T12:00:00Z"))).toBe(false);
  expect(mayAskAgain(refused, new Date("2027-01-11T15:00:01Z"))).toBe(true);
});

test("a wait that survives account deletion still shows as refused", () => {
  const carried = { ...people.first_sign_in, access_request: { state: "refused", can_request_at: "2027-01-11T15:00:00Z" } };
  expect(accessStage(personSchema.parse(carried))).toBe("refused");
});

test("an unexpected shape is refused at the boundary", () => {
  expect(personSchema.safeParse({ ...people.member, role: "reader" }).success).toBe(false);
  expect(personSchema.safeParse({ id: "x" }).success).toBe(false);
});

test("dates and roles read in Portuguese", () => {
  expect(dateText("2027-01-11T15:00:00.000000Z")).toBe("11 de janeiro de 2027");
  expect(dateText(null)).toBe("");
  expect(dateText("not a date")).toBe("");
  expect(roleLabel("owner")).toBe("Titular");
  expect(roleLabel("member")).toBe("Membro");
});

test("sign-in destinations stay inside the account area", () => {
  expect(signInDestination("/app/acesso/convite")).toBe("/app/acesso/convite");
  for (const bad of ["https://evil.example", "//evil.example", "/series", "/app/\\evil", "/app/x\r\nSet-Cookie: a=b", null, undefined, ""]) {
    expect(signInDestination(bad)).toBe("/app/acesso");
  }
});

test("the sign-in link goes through the platform and returns only into the account area", () => {
  expect(signInAddress("/app/acesso/convite")).toBe("/oauth2/start?rd=%2Fapp%2Facesso%2Fconvite");
  expect(signInAddress("https://evil.example")).toBe("/oauth2/start?rd=%2Fapp%2Facesso");
});

test("the sign-out address is a site path or https", () => {
  expect(signOutAddress(undefined)).toBeNull();
  expect(signOutAddress("/oauth2/sign_out")).toBe("/oauth2/sign_out");
  expect(signOutAddress("https://login.example.org/out")).toBe("https://login.example.org/out");
  expect(signOutAddress("http://login.example.org/out")).toBeNull();
  expect(signOutAddress("//login.example.org/out")).toBeNull();
  expect(signOutAddress("javascript:alert(1)")).toBeNull();
});

test("the invitation secret is read from the fragment", () => {
  expect(inviteCredential("#abc_DEF-123")).toBe("abc_DEF-123");
  expect(inviteCredential("")).toBeNull();
  expect(inviteCredential("#")).toBeNull();
  expect(inviteCredential("#has space")).toBeNull();
  expect(inviteCredential("#" + "a".repeat(1025))).toBeNull();
});

test("the API's problem codes become messages that say what to do", () => {
  for (const problem of Object.values(fixture.problems)) {
    const message = failureFor(problem.code).message;
    expect(message.length).toBeGreaterThan(20);
    expect(message).not.toContain(problem.detail);
  }
  expect(failureFor("last_owner").message).toContain("Você é a última titular.");
  expect(failureFor("never_seen_before").message).toContain("Tente de novo");
});

test("reading the session sends the cookie to the account address and keeps redirects manual", async () => {
  const { fetcher, calls } = recordingFetch(answer(200, people.member));
  const session = await readSession(fetcher);
  expect(session.kind).toBe("person");
  expect(calls[0].input).toBe("/account-api/me");
  expect(calls[0].init.credentials).toBe("same-origin");
  expect(calls[0].init.redirect).toBe("manual");
  expect(calls[0].init.headers.Authorization).toBeUndefined();
  expect(calls[0].init.headers.Accept).toBe("application/json");
});

test("no session means a visitor, however the platform says it", async () => {
  expect((await readSession(recordingFetch(answer(401, fixture.problems.not_admitted)).fetcher)).kind).toBe("visitor");
  const redirect = { type: "opaqueredirect", status: 0, ok: false };
  expect((await readSession(recordingFetch(redirect).fetcher)).kind).toBe("visitor");
});

test("failures of the read keep what happened", async () => {
  const down = await readSession(recordingFetch(answer(503, fixture.problems.unavailable)).fetcher);
  expect(down.kind === "failed" && down.failure.code).toBe("database_unavailable");
  const offline = await readSession(recordingFetch(new TypeError("network")).fetcher);
  expect(offline.kind === "failed" && offline.failure.code).toBe("connection");
  const strange = await readSession(recordingFetch(answer(200, { hello: "world" })).fetcher);
  expect(strange.kind === "failed" && strange.failure.code).toBe("unexpected_answer");
});

test("an access request sends the trimmed reason as JSON", async () => {
  const { fetcher, calls } = recordingFetch(answer(201, { id: "0c1e6f3a-9d6b-4a47-b2f0-3d4c5b6a7e88" }));
  expect(await requestAccess(fetcher, "  Estudar juros  ")).toEqual({ ok: true });
  expect(calls[0].input).toBe("/account-api/access-requests");
  expect(calls[0].init.method).toBe("POST");
  expect(JSON.parse(calls[0].init.body)).toEqual({ reason: "Estudar juros" });
  expect(calls[0].init.headers["Content-Type"]).toBe("application/json");
});

test("a refused request explains the conflict", async () => {
  const outcome = await requestAccess(recordingFetch(answer(409, fixture.problems.conflict)).fetcher, "Motivo");
  expect(outcome.ok).toBe(false);
  expect(outcome.failure.code).toBe("conflict");
});

test("accepting an invitation sends the secret in the body, not the address", async () => {
  const { fetcher, calls } = recordingFetch(answer(204));
  expect(await acceptInvite(fetcher, "secret-value")).toEqual({ ok: true });
  expect(calls[0].input).toBe("/account-api/invites/accept");
  expect(JSON.parse(calls[0].init.body)).toEqual({ credential: "secret-value" });
  const gone = await acceptInvite(recordingFetch(answer(404, fixture.problems.invite_unavailable)).fetcher, "used");
  expect(gone.ok).toBe(false);
  expect(gone.failure.message).toContain("Peça um novo");
});

test("deleting the account reports the last-owner rule", async () => {
  const { fetcher, calls } = recordingFetch(answer(204));
  expect(await deleteAccount(fetcher)).toEqual({ ok: true });
  expect(calls[0].init.method).toBe("DELETE");
  expect(calls[0].input).toBe("/account-api/me");
  const refused = await deleteAccount(recordingFetch(answer(409, fixture.problems.last_owner)).fetcher);
  expect(refused.ok).toBe(false);
  expect(refused.failure.code).toBe("last_owner");
});

test("a request that ends without a session says so", async () => {
  const outcome = await deleteAccount(recordingFetch({ type: "opaqueredirect", status: 0, ok: false }).fetcher);
  expect(outcome.ok).toBe(false);
  expect(outcome.failure.code).toBe("session_ended");
});

test("a write call sends Accept: application/json together with its own headers", async () => {
  const { fetcher, calls } = recordingFetch(answer(201, { id: "0c1e6f3a-9d6b-4a47-b2f0-3d4c5b6a7e88" }));
  await requestAccess(fetcher, "Estudar");
  expect(calls[0].init.headers.Accept).toBe("application/json");
  expect(calls[0].init.headers["Content-Type"]).toBe("application/json");
});

test("every call carries a timeout signal, and a timeout reads as a connection failure", async () => {
  const { fetcher, calls } = recordingFetch(answer(200, people.member));
  await readSession(fetcher);
  expect(calls[0].init.signal).toBeInstanceOf(AbortSignal);
  const timedOut = async () => {
    throw new DOMException("The operation timed out.", "TimeoutError");
  };
  const read = await readSession(timedOut);
  expect(read.kind === "failed" && read.failure.code).toBe("connection");
  const sent = await requestAccess(timedOut, "Estudar");
  expect(!sent.ok && sent.failure.code).toBe("connection");
});

test("the request date is read from the account and stays optional", () => {
  expect(personSchema.parse(people.request_sent).access_request.requested_at).toBe("2026-12-12T13:20:00.000000Z");
  expect(personSchema.parse({ ...people.request_sent, access_request: { state: "pending", can_request_at: null } }).access_request.requested_at).toBeUndefined();
});

test("the invitation preview posts the secret in the body and never in the address", async () => {
  const { fetcher, calls } = recordingFetch(answer(200, fixture.invite_preview));
  expect(await previewInvite(fetcher, "example-secret")).toEqual({ kind: "found", preview: fixture.invite_preview });
  expect(calls[0].input).toBe("/api/v1/invites/preview");
  expect(calls[0].init.method).toBe("POST");
  expect(JSON.parse(calls[0].init.body)).toEqual({ credential: "example-secret" });
});

test("an invitation the API does not know is unavailable before anyone signs in", async () => {
  expect(await previewInvite(recordingFetch(answer(404, { code: "not_found", status: 404 })).fetcher, "example-secret")).toEqual({ kind: "unavailable" });
});

test("a preview that cannot be read gives nothing so the screen uses general words", async () => {
  expect(await previewInvite(recordingFetch(answer(503, { code: "database_unavailable", status: 503 })).fetcher, "example-secret")).toEqual({ kind: "unknown" });
  expect(await previewInvite(recordingFetch(new Error("offline")).fetcher, "example-secret")).toEqual({ kind: "unknown" });
  expect(await previewInvite(recordingFetch(answer(200, { inviter_name: "" })).fetcher, "example-secret")).toEqual({ kind: "unknown" });
});
