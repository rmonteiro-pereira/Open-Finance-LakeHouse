/** Starts filling the snapshot caches when the server boots, and then keeps looking for new releases. The server listens at once; `/readyz` says when the caches are full. */
export async function register(): Promise<void> {
  if (process.env.NEXT_RUNTIME !== "nodejs") return;
  const { warmSnapshotCaches, watchReleases } = await import("../server/warm-up");
  void warmSnapshotCaches().then(watchReleases);
}
