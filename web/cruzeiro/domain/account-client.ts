import { connectionFailure, failureFor, personSchema, problemSchema, type Failure, type Person } from "./account";

/**
 * Browser client for the account API. The API reads a realm access token from the Authorization header,
 * which the platform's sign-in adds to requests under /account-api; the site only sends its session cookie
 * to the same address and never handles a token.
 */
const ACCOUNT_API = "/account-api";

export type AccountFetch = (input: string, init?: RequestInit) => Promise<Response>;

/** Who is asking: nobody signed in, a person, or an answer the site cannot use. */
export type Session = { kind: "visitor" } | { kind: "person"; person: Person } | { kind: "failed"; failure: Failure };

/** The outcome of a change: done, or why not. */
export type Outcome = { ok: true } | { ok: false; failure: Failure };

async function send(fetcher: AccountFetch, path: string, init: RequestInit): Promise<Response | null> {
  try {
    // A sign-in redirect must not be followed: it points at another site, so it only tells us nobody is signed in.
    return await fetcher(`${ACCOUNT_API}${path}`, { credentials: "same-origin", cache: "no-store", redirect: "manual", headers: { Accept: "application/json", ...init.headers }, ...init });
  } catch {
    return null;
  }
}

async function failureOf(response: Response): Promise<Failure> {
  const body = await response.json().catch(() => null);
  const problem = problemSchema.safeParse(body);
  return failureFor(problem.success ? problem.data.code : `http_${response.status}`);
}

function withoutSession(response: Response): boolean {
  return response.type === "opaqueredirect" || response.status === 0 || response.status === 401 || (response.status >= 300 && response.status < 400);
}

/** Read the signed-in person, or learn that nobody is signed in. */
export async function readSession(fetcher: AccountFetch): Promise<Session> {
  const response = await send(fetcher, "/me", { method: "GET" });
  if (!response) return { kind: "failed", failure: connectionFailure };
  if (withoutSession(response)) return { kind: "visitor" };
  if (!response.ok) return { kind: "failed", failure: await failureOf(response) };
  const parsed = personSchema.safeParse(await response.json().catch(() => null));
  if (!parsed.success) return { kind: "failed", failure: failureFor("unexpected_answer") };
  return { kind: "person", person: parsed.data };
}

async function submit(fetcher: AccountFetch, path: string, method: "POST" | "DELETE", body?: unknown): Promise<Outcome> {
  const headers: Record<string, string> = body === undefined ? {} : { "Content-Type": "application/json" };
  const response = await send(fetcher, path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
  if (!response) return { ok: false, failure: connectionFailure };
  if (withoutSession(response)) return { ok: false, failure: failureFor("session_ended") };
  if (!response.ok) return { ok: false, failure: await failureOf(response) };
  return { ok: true };
}

/** Send the reason for wanting access. The API trims it and accepts 1 to 1000 characters. */
export function requestAccess(fetcher: AccountFetch, reason: string): Promise<Outcome> {
  return submit(fetcher, "/access-requests", "POST", { reason: reason.trim() });
}

/** Use an invitation once for the signed-in person. */
export function acceptInvite(fetcher: AccountFetch, credential: string): Promise<Outcome> {
  return submit(fetcher, "/invites/accept", "POST", { credential });
}

/** Erase the signed-in account. The API answers 409 `last_owner` when no other owner would remain. */
export function deleteAccount(fetcher: AccountFetch): Promise<Outcome> {
  return submit(fetcher, "/me", "DELETE");
}

export const reasonLimit = 1000;
