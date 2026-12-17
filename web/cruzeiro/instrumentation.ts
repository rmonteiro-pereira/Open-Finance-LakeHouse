/** Starts filling the snapshot caches when the server boots. The server listens at once; `/readyz` says when the caches are full. */
export async function register(): Promise<void> {
  if (process.env.NEXT_RUNTIME !== "nodejs") return;
  const { warmSnapshotCaches } = await import("../server/warm-up");
  void warmSnapshotCaches();
}
