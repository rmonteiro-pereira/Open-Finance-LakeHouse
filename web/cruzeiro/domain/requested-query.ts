import type { Query } from "./query";

/** Remembers the last query a page asked for, which runs ahead of the one on screen while the server answers. */
export type RequestedQuery = {
  current: () => Query;
  /** Apply changes on top of the last request. An empty value removes its field. */
  request: (changes: Record<string, string>) => Query;
  /** Forget pending requests: the page now shows this query. */
  settle: (query: Query) => void;
};

/** Start from the query on screen. Without this, a second change made before the first answer would erase the first. */
export function trackRequestedQuery(shown: Query): RequestedQuery {
  let requested = shown;
  return {
    current: () => requested,
    request(changes) {
      const next: Query = { ...requested, ...changes };
      for (const [name, value] of Object.entries(changes)) if (!value) delete next[name];
      requested = next;
      return requested;
    },
    settle(query) {
      requested = query;
    },
  };
}
