import { expect, test } from "bun:test";
import { acceptInvite, acceptStoredInvite, deleteAccount, requestAccess } from "./account-client";
import { approveRequest, cancelAnyKey, changeKeyLimits, changeUser, createInvite, refuseRequest, revokeInvite } from "./admin-client";
import { cancelKey, createKey, renewKey } from "./keys-client";
import { deleteSavedComparison, followSeries, saveComparison, unfollowSeries } from "./saved-client";

/** Every call that changes something on the account service, with made-up arguments. */
const writes = {
  requestAccess: (fetcher) => requestAccess(fetcher, "Estudar"),
  acceptInvite: (fetcher) => acceptInvite(fetcher, "example-secret"),
  deleteAccount: (fetcher) => deleteAccount(fetcher),
  createKey: (fetcher) => createKey(fetcher, "Estudos", ["catalog:read"], 90),
  renewKey: (fetcher) => renewKey(fetcher, "AbCdEfGh0001", 24),
  cancelKey: (fetcher) => cancelKey(fetcher, "AbCdEfGh0001"),
  followSeries: (fetcher) => followSeries(fetcher, "ipca"),
  unfollowSeries: (fetcher) => unfollowSeries(fetcher, "ipca"),
  saveComparison: (fetcher) => saveComparison(fetcher, { name: "Juros", series: ["selic_meta"], period: "2y", mode: "base_100" }),
  deleteSavedComparison: (fetcher) => deleteSavedComparison(fetcher, "9a8b7c6d"),
  approveRequest: (fetcher) => approveRequest(fetcher, "r1"),
  refuseRequest: (fetcher) => refuseRequest(fetcher, "r1"),
  changeUser: (fetcher) => changeUser(fetcher, "u1", { role: "member", status: "suspended" }),
  createInvite: (fetcher) => createInvite(fetcher, ""),
  revokeInvite: (fetcher) => revokeInvite(fetcher, "i1"),
  changeKeyLimits: (fetcher) => changeKeyLimits(fetcher, "AbCdEfGh0001", { requests_per_minute: 1, requests_per_day: 2, files_per_hour: 3 }),
  cancelAnyKey: (fetcher) => cancelAnyKey(fetcher, "AbCdEfGh0001"),
};

function recording(response) {
  const calls = [];
  const fetcher = async (input, init) => {
    calls.push({ input, init });
    return typeof response === "function" ? response() : response;
  };
  return { fetcher, calls };
}

for (const [name, write] of Object.entries(writes)) {
  test(`${name} goes to /account-api with Accept, the session cookie, manual redirects and a deadline`, async () => {
    const { fetcher, calls } = recording(() => new Response(null, { status: 204 }));
    await write(fetcher);
    const { input, init } = calls[0];
    expect(input.startsWith("/account-api/")).toBe(true);
    expect(["POST", "PATCH", "DELETE"]).toContain(init.method);
    expect(init.headers.Accept).toBe("application/json");
    expect(init.credentials).toBe("same-origin");
    expect(init.redirect).toBe("manual");
    expect(init.signal).toBeInstanceOf(AbortSignal);
  });

  test(`${name} reads a 401 or a sign-in redirect as an ended session`, async () => {
    for (const response of [new Response(null, { status: 401 }), { type: "opaqueredirect", status: 0, ok: false }]) {
      const outcome = await write(recording(response).fetcher);
      expect(outcome.ok).toBe(false);
      expect(outcome.failure.code).toBe("session_ended");
    }
  });
}

test("a stored invitation secret is removed whether the invitation was accepted or refused", async () => {
  const removed = [];
  const storage = { removeItem: (key) => removed.push(key) };
  const accepted = await acceptStoredInvite(recording(new Response(null, { status: 204 })).fetcher, storage, "cruzeiro:invite", "example-secret");
  expect(accepted).toEqual({ ok: true });
  const refused = await acceptStoredInvite(recording(new Response(JSON.stringify({ code: "not_found", status: 404 }), { status: 404 })).fetcher, storage, "cruzeiro:invite", "example-secret");
  expect(refused.ok).toBe(false);
  const offline = await acceptStoredInvite(
    async () => {
      throw new TypeError("network");
    },
    storage,
    "cruzeiro:invite",
    "example-secret",
  );
  expect(offline.ok).toBe(false);
  expect(removed).toEqual(["cruzeiro:invite", "cruzeiro:invite", "cruzeiro:invite"]);
});
