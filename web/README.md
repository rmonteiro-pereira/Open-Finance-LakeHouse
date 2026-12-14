# web: the public face of the lakehouse

A Next.js site that shows what the pipeline produced. It never talks to the cluster:
it reads the snapshot that `ofl publish` writes to a public bucket on the lakehouse's own store after each gold run
(`latest.json`, then the manifest, then the Parquet files it lists). When the cluster is
down or busy, the site keeps serving the last snapshot and says how old it is.

## Run it

```bash
bun install
SNAPSHOT_URL=https://<where the deployment serves the bucket> bun run dev
```

`SNAPSHOT_URL` is the only setting. For a local snapshot, run `ofl publish` with
`OFL_PUBLISH_DIR=<folder>` and serve that folder over HTTP.

## How it is put together

- `server/snapshot.ts` loads the manifest, the catalogue and the marts the page charts.
  The result is cached for ten minutes (`use cache`), so a new snapshot shows up without
  a deploy.
- `components/LineChart.tsx` is the only chart: SVG, a crosshair that reads every series
  at once, and the same values as a table underneath.
- Colours follow a palette checked for colour-blind separation in light and dark.

Licence tiers come from the snapshot, not from this code: a mart marked `download: false`
is labelled “Listed only” and has no file link; a withheld mart is listed with the reason.
The series catalogue shows the source name and reuse condition from the published `attribution`.
Older catalogues without that field show the source handler name. B3 market data is withheld.

## Cruzeiro (`cruzeiro/`)

The product face with the approved Cruzeiro identity, a third Next app beside the public site and `research/`. It shares this package and its lockfile. Today it has a home page (`/`, pt-BR) that says whether the data is current, and `GET /healthz`, which answers `ok` without reading the snapshot.

```bash
SNAPSHOT_URL=https://<snapshot bucket> bun run cruzeiro:dev     # or cruzeiro:build, then cruzeiro:start
bun test cruzeiro                                                # the data-status rule
docker build -f docker/Dockerfile.cruzeiro -t ofl-cruzeiro .     # from the repository root; serves on port 3000
```

- `SNAPSHOT_URL` is the same setting as above. The home page reads only the manifest through `server/snapshot.ts`: "Dados atualizados em <data>" when the newest snapshot is at most two days old, otherwise "Coleta pausada desde <data>". If the snapshot cannot be read the page says so and still renders.
- Colours come from `cruzeiro/app/tokens.css` (round-5 tokens, dark and light, following the system theme; the toggle is saved in `localStorage`). The neon line glow and the pulsing end point are not part of the approved identity.
- Manrope (weights 400–800) and Geist Mono (400–600) are bundled from `cruzeiro/app/fonts/` with `next/font/local`, alongside their OFL licences.
  Builds need no font downloads; both stacks retain system fallbacks.
