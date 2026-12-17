import { isWarm } from "../../../server/warm-up";

// Readiness check: 503 until the snapshot caches are filled, so traffic waits for the pod. Liveness is `/healthz`, which never waits.
export function GET() {
  const ready = isWarm();
  return new Response(ready ? "ready" : "warming", { status: ready ? 200 : 503, headers: { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" } });
}
