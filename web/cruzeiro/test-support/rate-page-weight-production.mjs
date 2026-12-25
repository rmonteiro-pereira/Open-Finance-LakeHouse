import { buildRateWeightRelease } from "./rate-weight-release.mjs";
import { expect } from "bun:test";
import path from "node:path";
import { serveRelease } from "./release-server.mjs";
import { measurePage } from "./measure-bonds-page.mjs";
import { RATE_PAGE_ADDRESSES } from "./rate-page-addresses.mjs";

/*
 * Usage: bun rate-page-weight-production.mjs
 * After building Cruzeiro, check Next's complete page data for eight synthetic views, including its router framing.
 * The tests of the same pages use the Flight serializer directly before a production build is available.
 */

async function waitForServer(origin, process) {
  for (let attempt = 0; attempt < 300; attempt++) {
    if (process.exitCode !== null) throw new Error(`Next exited with ${process.exitCode}`);
    try {
      const response = await fetch(`${origin}/healthz`);
      if (response.ok) return;
    } catch {
      // The listener may not exist until Next finishes starting.
    }
    await Bun.sleep(100);
  }
  throw new Error("Next did not start within 30 seconds");
}

const measurements = [];
{
  const release = buildRateWeightRelease();
  const store = serveRelease(release.directory);
  const reservation = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response() });
  const port = reservation.port;
  reservation.stop(true);
  const origin = `http://127.0.0.1:${port}`;
  const server = Bun.spawn(
    [process.execPath, "--bun", path.resolve(import.meta.dir, "../../node_modules/next/dist/bin/next"), "start", "cruzeiro", "--hostname", "127.0.0.1", "--port", String(port)],
    {
      cwd: path.resolve(import.meta.dir, "../.."),
      env: { ...process.env, SNAPSHOT_URL: store.url.replace(/\/$/, ""), NEXT_TELEMETRY_DISABLED: "1" },
      stdout: "ignore",
      stderr: "inherit",
    },
  );
  try {
    await waitForServer(origin, server);
    for (const { address, ceiling } of RATE_PAGE_ADDRESSES) {
      const measured = { ...(await measurePage(origin, address)) };
      measurements.push(measured);
      console.log(JSON.stringify(measured));
      expect(measured.dataBytes).toBeLessThanOrEqual(ceiling);
    }
  } finally {
    server.kill();
    const shutdownDeadline = setTimeout(() => server.kill("SIGKILL"), 2000);
    await server.exited;
    clearTimeout(shutdownDeadline);
    store.stop();
    release.dispose();
  }
}
expect(measurements).toHaveLength(RATE_PAGE_ADDRESSES.length);
process.exit(0);
