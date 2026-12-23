/*
 * Stands in for the cache of Next in scripts and tests. Under Bun the "use cache" directive does nothing, so nothing would ever be kept.
 * Import this before the server modules. Each function that starts with the directive then keeps its answer by its arguments, and shares
 * one that is still being read. The life of an entry is not imitated: `renew` and `expire` end one by hand.
 */
import { plugin } from "bun";
import { readFileSync } from "node:fs";

/** Each answer by the name of its function and its arguments. A stale one is still given. */
const kept = new Map();
/** The new reads of stale answers, which go on behind the visitors. */
const renewals = new Map();

/** An error reaches whoever asked, and nothing is kept. */
function readFirst(key, read) {
  const entry = { answer: read(), isStale: false };
  kept.set(key, entry);
  entry.answer.catch(() => {
    if (kept.get(key) === entry) kept.delete(key);
  });
  return entry.answer;
}

/** The old answer stays when the new read fails, and the next question tries again. */
async function readAgain(key, entry, read) {
  try {
    const answer = await read();
    if (kept.get(key) === entry) kept.set(key, { answer: Promise.resolve(answer), isStale: false });
  } catch {
    // Next drops this error too.
  } finally {
    renewals.delete(key);
  }
}

globalThis.__keptReads = (name, inputs, readInputs) => {
  const key = `${name} ${JSON.stringify(inputs)}`;
  const read = () => readInputs(...inputs);
  const entry = kept.get(key);
  if (!entry) return readFirst(key, read);
  if (entry.isStale && !renewals.has(key)) renewals.set(key, readAgain(key, entry, read));
  return entry.answer;
};

function keysOf(name) {
  return [...kept.keys()].filter((key) => key.startsWith(`${name} `));
}

/** Make the answers of one function stale, as when their revalidation time is over. The next question still gets the old one, and starts a new read. */
export function renew(name) {
  for (const key of keysOf(name)) kept.get(key).isStale = true;
}

/** Wait for the new reads that go on behind the visitors. */
export async function finishRenewals() {
  await Promise.all(renewals.values());
}

/** Forget the answers of one function, as when they are too old to be given. The next question waits for a new read. */
export function expire(name) {
  for (const key of keysOf(name)) kept.delete(key);
}

/** Forget every answer, as when the server starts. */
export function forgetEverything() {
  kept.clear();
}

const CACHED_FUNCTION = /^(export )?async function (\w+)(\([^\n]*\{\n {2}"use cache";)/gm;
plugin({
  name: "kept-reads",
  setup(build) {
    build.onLoad({ filter: /\/web\/server\/(rate-curve|copom-decisions|copom-expectations|copom-release|treasury-prices)\.ts$/ }, ({ path }) => {
      const contents = readFileSync(path, "utf8").replace(CACHED_FUNCTION, (_match, exported = "", name, rest) => {
        const wrapper = `${exported}function ${name}(...inputs: any[]): any {\n  return (globalThis as any).__keptReads("${name}", inputs, ${name}Read);\n}`;
        return `${wrapper}\nasync function ${name}Read${rest}`;
      });
      return { contents, loader: "ts" };
    });
  },
});
