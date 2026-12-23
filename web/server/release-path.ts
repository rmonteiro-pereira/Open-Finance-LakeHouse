// How a page that prepares its releases chooses the one to show. What each page reads to prepare one is its own.
import { connection } from "next/server";
import { getLatestManifestPath } from "./snapshot";

/**
 * The digest of a refusal. In production an error that leaves a cached function loses its class and its message, and keeps only its `digest`,
 * so this is what tells a refused release from a mistake in the code.
 */
const REFUSAL_DIGEST = "release-refused";

class ReleaseRefusedError extends Error {
  readonly digest = REFUSAL_DIGEST;
}

function isRefusal(error: unknown): boolean {
  return error instanceof Error && "digest" in error && error.digest === REFUSAL_DIGEST;
}

/**
 * The latest release, after the page has prepared it. A cached function of the page has to call this. When `prepare` says that the page cannot open
 * on the release, the error keeps the previous one in its place while the cache still has it.
 */
export async function preparedReleasePath(prepare: (manifestPath: string) => Promise<boolean>): Promise<string> {
  const path = await getLatestManifestPath();
  if (!(await prepare(path))) throw new ReleaseRefusedError(`The page of ${path} could not be read.`);
  return path;
}

/** The release that a visitor gets: the prepared one or, when the cache has none to give, the latest one with what can be read of it. */
export async function preparedOrLatestPath(readPrepared: () => Promise<string>): Promise<string> {
  await connection();
  try {
    return await readPrepared();
  } catch (error) {
    if (!isRefusal(error)) throw error;
    // The refusal arrives only without a previous release, as after a restart. What failed is already in the log.
    return getLatestManifestPath();
  }
}
