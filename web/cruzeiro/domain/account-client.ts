import { z } from "zod";
import { connectionFailure, failureFor, invitePreviewSchema, personSchema, problemSchema, type Failure, type FailureTexts, type InvitePreview, type Person } from "./account";

/**
 * Browser client for the account API. The API reads a realm access token from the Authorization header,
 * which the platform's sign-in adds to requests under /account-api; the site only sends its session cookie
 * to the same address and never handles a token.
 */
const ACCOUNT_API = "/account-api";

/** How long a call may take before the person is told the service cannot be reached. */
const REQUEST_DEADLINE_MS = 15_000;

export type AccountFetch = (input: string, init?: RequestInit) => Promise<Response>;

/** The browser's fetch, handed to every call of the account API so tests can hand in another. */
export const browserFetch: AccountFetch = (input, init) => fetch(input, init);

/** Who is asking: nobody signed in, a person, or an answer the site cannot use. */
export type Session = { kind: "visitor" } | { kind: "person"; person: Person } | { kind: "failed"; failure: Failure };

/** The outcome of a change: done, or why not. */
export type Outcome = { ok: true } | { ok: false; failure: Failure };

type SendInit = Omit<RequestInit, "headers"> & { headers?: Record<string, string> };

async function send(fetcher: AccountFetch, path: string, init: SendInit, base: string = ACCOUNT_API): Promise<Response | null> {
  const { headers, ...rest } = init;
  try {
    // A sign-in redirect must not be followed: it points at another site, so it only tells us nobody is signed in.
    // Accept is set last so no caller can replace it: without it the platform answers an unsigned request with a redirect instead of 401.
    return await fetcher(`${base}${path}`, {
      credentials: "same-origin",
      cache: "no-store",
      redirect: "manual",
      signal: AbortSignal.timeout(REQUEST_DEADLINE_MS),
      ...rest,
      headers: { ...headers, Accept: "application/json" },
    });
  } catch {
    return null;
  }
}

async function failureOf(response: Response, texts: FailureTexts = {}): Promise<Failure> {
  const body = await response.json().catch(() => null);
  const problem = problemSchema.safeParse(body);
  return failureFor(problem.success ? problem.data.code : `http_${response.status}`, texts);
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

/** A change that returns data: the answer, or why not. */
export type Answer<T> = { ok: true; data: T } | { ok: false; failure: Failure };

/** Send a change and read its answer with the given schema. `texts` words the failures for what the screen was doing. */
export async function submitForAnswer<T>(fetcher: AccountFetch, path: string, method: "POST" | "PATCH" | "DELETE", body: unknown, schema: z.ZodType<T>, texts: FailureTexts = {}): Promise<Answer<T>> {
  const headers: Record<string, string> = body === undefined ? {} : { "Content-Type": "application/json" };
  const response = await send(fetcher, path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
  if (!response) return { ok: false, failure: connectionFailure };
  if (withoutSession(response)) return { ok: false, failure: failureFor("session_ended") };
  if (!response.ok) return { ok: false, failure: await failureOf(response, texts) };
  const parsed = schema.safeParse(await response.json().catch(() => (response.status === 204 ? null : undefined)));
  if (!parsed.success) return { ok: false, failure: failureFor("unexpected_answer") };
  return { ok: true, data: parsed.data };
}

/** Send a change whose answer body is not needed. */
export async function submit(fetcher: AccountFetch, path: string, method: "POST" | "PATCH" | "DELETE", body?: unknown, texts: FailureTexts = {}): Promise<Outcome> {
  const answer = await submitForAnswer(fetcher, path, method, body, z.unknown(), texts);
  return answer.ok ? { ok: true } : answer;
}

/** One page of an account list, with the cursor of the next one when there is more. */
export type PageRead<T> = { kind: "visitor" } | { kind: "page"; items: T[]; nextCursor: string | null } | { kind: "failed"; failure: Failure };

/** Read one page of an account list. The history uses it to load more on request. */
export async function readPage<T>(fetcher: AccountFetch, path: string, item: z.ZodType<T>, limit: number, cursor: string | null, texts: FailureTexts = {}): Promise<PageRead<T>> {
  const page = z.object({ items: z.array(item), next_cursor: z.string().nullable() });
  const query = cursor ? `?limit=${limit}&cursor=${encodeURIComponent(cursor)}` : `?limit=${limit}`;
  const response = await send(fetcher, `${path}${query}`, { method: "GET" });
  if (!response) return { kind: "failed", failure: connectionFailure };
  if (withoutSession(response)) return { kind: "visitor" };
  if (!response.ok) return { kind: "failed", failure: await failureOf(response, texts) };
  const parsed = page.safeParse(await response.json().catch(() => null));
  if (!parsed.success) return { kind: "failed", failure: failureFor("unexpected_answer") };
  return { kind: "page", items: parsed.data.items, nextCursor: parsed.data.next_cursor };
}

/** What a list read gives: nobody signed in, the items, or why not. */
export type ListRead<T> = { kind: "visitor" } | { kind: "items"; items: T[] } | { kind: "failed"; failure: Failure };

const MAX_PAGES = 20;
const LIST_PAGE_SIZE = 1000;

/** Read every page of an account list, following the API's `next_cursor`. */
export async function readList<T>(fetcher: AccountFetch, path: string, item: z.ZodType<T>, texts: FailureTexts = {}): Promise<ListRead<T>> {
  const items: T[] = [];
  let cursor: string | null = null;
  for (let count = 0; count < MAX_PAGES; count += 1) {
    const page: PageRead<T> = await readPage(fetcher, path, item, LIST_PAGE_SIZE, cursor, texts);
    if (page.kind !== "page") return page;
    items.push(...page.items);
    cursor = page.nextCursor;
    if (!cursor) return { kind: "items", items };
  }
  return { kind: "failed", failure: failureFor("unexpected_answer") };
}

/** Send the reason for wanting access. The API trims it and accepts 1 to 1000 characters. */
export function requestAccess(fetcher: AccountFetch, reason: string): Promise<Outcome> {
  return submit(fetcher, "/access-requests", "POST", { reason: reason.trim() });
}

/** The one public route the account area uses: the holder of an invitation link has no session yet. */
const INVITE_PREVIEW_ADDRESS = "/api/v1/invites/preview";

/** What the preview learned: who invited and until when, that the invitation cannot be used, or nothing it could read. */
export type InviteLookup = { kind: "found"; preview: InvitePreview } | { kind: "unavailable" } | { kind: "unknown" };

/**
 * Read who invited the person and until when, without a session and without using the invitation.
 * An invitation that was used, expired, revoked or never existed is "unavailable"; any other failure is "unknown", and the screen then says it in general words.
 */
export async function previewInvite(fetcher: AccountFetch, credential: string): Promise<InviteLookup> {
  const init = { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ credential }) };
  const response = await send(fetcher, INVITE_PREVIEW_ADDRESS, init, "");
  // The API answers 404 for every invitation that cannot be used, so the visitor learns it before signing in.
  if (response?.status === 404) return { kind: "unavailable" };
  if (!response?.ok) return { kind: "unknown" };
  const parsed = invitePreviewSchema.safeParse(await response.json().catch(() => null));
  return parsed.success ? { kind: "found", preview: parsed.data } : { kind: "unknown" };
}

/** Use an invitation once for the signed-in person. */
export function acceptInvite(fetcher: AccountFetch, credential: string): Promise<Outcome> {
  return submit(fetcher, "/invites/accept", "POST", { credential });
}

/** Use an invitation and forget the stored secret whatever the outcome: a secret that failed once is not tried again. */
export async function acceptStoredInvite(fetcher: AccountFetch, storage: Pick<Storage, "removeItem">, storageKey: string, credential: string): Promise<Outcome> {
  const outcome = await acceptInvite(fetcher, credential);
  storage.removeItem(storageKey);
  return outcome;
}

/** Erase the signed-in account. The API answers 409 `last_owner` when no other owner would remain. */
export function deleteAccount(fetcher: AccountFetch): Promise<Outcome> {
  return submit(fetcher, "/me", "DELETE");
}

export const reasonLimit = 1000;
