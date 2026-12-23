// What the rate pages do with a published table that cannot be read: they log it, go on without it, and try again soon.

/**
 * How long a failed read is kept, in seconds. A lasting bad row is then read and logged once in ten minutes and not at each request.
 * The entry also expires after that time. With the day of the `snapshot` profile, a page with few visitors would go on showing a failure that had passed.
 */
export const FAILED_READ_LIFE = { stale: 30, revalidate: 600, expire: 600 };

/** The name of the event in the log, and what was being read. */
export type FailedRead = { event: string; manifestPath: string } & Record<string, string | undefined>;

/**
 * Read a table, or log the failure and give null. A cached function has to call it inside itself:
 * in production, an error that leaves a cached function loses its message. Only the read belongs in here, so that a mistake in a calculation still shows.
 */
export async function readOrNull<Value>(read: () => Promise<Value>, about: FailedRead): Promise<Value | null> {
  try {
    return await read();
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    console.error(JSON.stringify({ level: "error", source: "snapshot", ...about, error: message }));
    return null;
  }
}
