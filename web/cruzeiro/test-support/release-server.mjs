/*
 * Usage: bun release-server.mjs RELEASE_DIRECTORY PORT
 *
 * Serves a local release on loopback with range requests, as the deployed store does, and counts what is asked.
 * `python -m http.server` answers every range with the whole file, which hides what a page really costs.
 */
import path from "node:path";

/** Start the server. `changeManifest` receives each manifest, or null if the directory has none, and returns the one to send. `changeLatest` does the same to the file that names the latest one. */
export function serveRelease(directory, { port = 0, changeManifest = (manifest) => manifest, changeLatest = (latest) => latest } = {}) {
  const root = path.resolve(directory);
  const requests = [];

  async function answer(request) {
    const file = path.join(root, decodeURIComponent(new URL(request.url).pathname));
    const contents = Bun.file(file);
    const isInside = file.startsWith(root + path.sep);
    const exists = isInside && (await contents.exists());
    if (isInside && file.endsWith("manifest.json")) {
      const manifest = changeManifest(exists ? await contents.json() : null);
      if (manifest) return Response.json(manifest);
    }
    if (!exists) return new Response("Not found", { status: 404 });
    if (file.endsWith("latest.json")) return Response.json(changeLatest(await contents.json()));
    const range = /^bytes=(\d+)-(\d+)$/.exec(request.headers.get("range") ?? "");
    if (!range) return new Response(contents);
    const start = Number(range[1]);
    const end = Math.min(Number(range[2]), contents.size - 1);
    const headers = { "Content-Range": `bytes ${start}-${end}/${contents.size}` };
    return new Response(await contents.slice(start, end + 1).arrayBuffer(), { status: 206, headers });
  }

  const server = Bun.serve({
    port,
    hostname: "127.0.0.1",
    async fetch(request) {
      const response = await answer(request);
      const body = await response.arrayBuffer();
      requests.push({ path: new URL(request.url).pathname, bytes: body.byteLength });
      return new Response(body, response);
    },
  });
  return { url: server.url.toString(), requests, stop: () => server.stop(true) };
}

if (import.meta.main) {
  const [directory, port] = process.argv.slice(2);
  if (!directory || !port) throw new Error("Usage: bun release-server.mjs RELEASE_DIRECTORY PORT");
  console.log(`Serving ${directory} at ${serveRelease(directory, { port: Number(port) }).url}`);
}
