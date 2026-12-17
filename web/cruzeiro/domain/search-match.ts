/** What the searches know about one series or stock. */
export type SearchableEntry = { key: string; label: string; code: string; sourceLabel: string };

/** The one matching rule of the header search and the comparison picker: the query is part of the name, the code, the source or the key, ignoring case. */
export function matchesSearch(entry: SearchableEntry, query: string): boolean {
  const haystack = [entry.label, entry.code, entry.sourceLabel, entry.key].join(" ").toLocaleLowerCase("pt-BR");
  return haystack.includes(query.toLocaleLowerCase("pt-BR"));
}
