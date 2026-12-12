// Liveness check: answers without reading the snapshot, so a snapshot outage never restarts the pod.
export function GET() {
  return new Response("ok", { headers: { "content-type": "text/plain; charset=utf-8" } });
}
