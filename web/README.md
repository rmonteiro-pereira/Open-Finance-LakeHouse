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

The public product app shares this package and lockfile with the other Next applications. `/series` serves the catalog, filters, column selection and series drawer. `/series/[key]` serves Histórico, Indicadores, Mês a mês and Qualidade e origem. Início provides catalog search and entry links. Painel serves indicator sets, the monthly IPCA calendar, range positions, the Selic/inflation chart and source publication. Comparar aligns selected histories to a common month and renders base 100 or percentage change, return windows, volatility, drawdown and correlation. Conectar documents the public API and MCP tools. Download, follow and save actions point to `/app/acesso`, the entry to the account area (see Minha conta below).

```bash
bun install --frozen-lockfile
SNAPSHOT_URL=https://ofl.vanir.dev.br bun run cruzeiro:dev
bun run cruzeiro:build     # needs no data address: pages read the snapshot when opened
SNAPSHOT_URL=https://ofl.vanir.dev.br bun run cruzeiro:start --port 3417
bun test cruzeiro
bun node_modules/typescript/bin/tsc --noEmit -p cruzeiro/tsconfig.json
bun run lint cruzeiro/app cruzeiro/components cruzeiro/domain server/snapshot.ts
```

`SNAPSHOT_URL` points to the public snapshot. `CRUZEIRO_CACHE_REVALIDATE_SECONDS` (build-time, measurement only) and `CRUZEIRO_CACHE_MAX_BYTES` (run time) tune the snapshot cache; see "Warm-up and probes". `CRUZEIRO_PUBLIC_ORIGIN` optionally sets the site origin used in API and MCP examples; when absent the page says that the address is not configured yet. Set it explicitly when the site and snapshot use different origins. For example, `CRUZEIRO_PUBLIC_ORIGIN=https://ofl.vanir.dev.br`. Examples contain only `SUA_CHAVE`, never a credential. `server/snapshot.ts` pins the manifest, catalog, observations and three downloadable open marts to one release, entirely on the server, through the `snapshot` cache profile (ten minutes by default, see below). Public reads have a thirty-second deadline. The browser receives catalog summaries and only the observations drawn by each chart. The six unavailable series are absent from catalog, search and selectors, and their detail routes return not found. The derived IGP-M series is also unavailable.

`cruzeiro/domain/metadata.ts` holds Portuguese names, units, frequencies and deadlines. Unknown names fall back to the catalog. `comparison.ts` owns common-month alignment, compound levels, normalized bases, monthly-return correlation and range positions. `numbers.ts` owns calendar windows, all-observation extremes, monthly closes, annual changes and exact rounded axes; adjacent tests use hand-calculated examples. `series.ts` joins these rules to catalog attribution and calculates rolling inflation. Source and licence conditions remain those of the catalog.

`cruzeiro/components/` contains the shell, catalog, four detail sections and shared SVG chart frame. Dialogs, drawers, selects and tabs use the pinned `@base-ui/react` primitives. Filters, pagination, selected columns, drawer selection, comparison and period remain in the URL. The narrow catalog defaults to five rows. Chart inspection supports pointer, arrow keys, Home and End. Search opens with `/`; dialogs close with Escape and return focus.

The `state` query supports explicit `loading`, `error` and `empty` previews on entry, panel, comparison, connection, catalog and detail routes, plus `partial` and `long` notices. Real request failures use the error boundary; real missing observations and overdue releases show measured quality notices. For example, `/series?state=error` shows the retry state without changing the snapshot. A retry removes the preview parameter.

Colours, spacing, typography and geometry come from the approved CSS in `cruzeiro/app/reference-*.css`; CSS files group shell, controls, catalog, charts and series layouts. Both themes preserve full text and visible focus. Theme selection persists in localStorage and otherwise follows the system. Manrope and Geist Mono are bundled locally with their OFL licences. Builds need no font downloads. The repository has no formatter script; changed files use Prettier formatting at 200 columns.

Comparar uses `selected=selic_meta,eur_brl,usd_brl,ipca`, `period=Tudo|2A|1A|6M`, `mode=Base 100|Variação %` and the phone return-table `window=1|3|6|12|24`. Defaults are the four listed series, 2A, Base 100 and 24 months. `selected=none` clears the selection. Painel uses `set=Macro Brasil|Juros|Inflação|Câmbio|Contas públicas` and defaults to 1A. Conectar uses `tab=api|mcp`. All observations, baseline preparation and comparison statistics originate on the server; the client renders only the selected chart data. The entry source count groups catalog providers by their public source label.

See [presentation differences](../docs/cruzeiro-telas-diferencas.md) for series removal and connection wording. Local verification commands and scripts are in `cruzeiro/test-support/README.md`.

### Ações (`/acoes`, `/acoes/<code>`)

The list and the stock pages show daily prices of the B3 COTAHIST watchlist, for non-commercial use, with the line "Fonte: B3, arquivos COTAHIST; uso não comercial" and the date of the last close. The page opens on the chart (six months, by day; the grouping steps up to week or month when candles would be crowded). Codes are lower case in addresses (`/acoes/petr4`) and any case is accepted; unknown codes use the not-found page. `/creditos` ("Créditos e licenças", linked from the footer of every screen) lists Lightweight Charts 5.3.0 with its LICENSE and NOTICE (served from `cruzeiro/public/licencas/`), the fonts and the B3 data credit.

Prices come only from `server/stock-prices.ts`, which reads the price table once, keeps it cached as compact per-code columns (dates and open/high/low/close/volume arrays, not one object per day) and shapes what each screen needs: `readStockCodes()` (the company picker), `readStockSummaries()` (the list), `readStockHistory(code)` (one stock page) and `readStockMonthEnds()` (the comparison). The root layout reads only the catalog (`getCatalogIndex`, cached apart from the observations) for the header search and the "Dados até" date, and lists the fixed watchlist from `domain/stock-companies.ts` for stocks; it downloads no observations and no prices, so it stays cheap on a small server. The home page (`/`) is the same: its two figures (series listed, sources) come from `homeFigures(getCatalogIndex())` in `domain/series.ts`, which follows the same rules as `prepareSeries` without the observations. The observations read is columnar and yields to other requests while it builds the series. Grouping the table yields to other requests between codes, so health checks keep answering during a cold read. The table is `mart_equity_daily` in the public snapshot (same `SNAPSHOT_URL`); the read asks for only the columns `symbol, date, open, high, low, close, volume`. The table is accepted only when the manifest lists it as `redistribution: "derived"`, `download: false` and `inputs: ["b3_cotahist"]`, the non-commercial site slice (unlike `mart_real_interest`, which must be open and downloadable); any other shape is ignored as if absent. Only the fifteen watchlist codes in `domain/stock-companies.ts` are kept, with their plain names and our own B3-style sectors (not from the data). While the release does not carry the table, both routes show the unavailable state; an unknown code is not found. No other price source (Yahoo, other marts) may be read. The published `volume` is the number of shares traded (COTAHIST QUATOT), shown with a short scale and the unit "ações". The unit tests use `domain/equity-daily-fixture.json`, a few dozen made-up rows with the table's shape plus an index row that must be dropped; `domain/equity-reader-review.test.mjs` runs `test-support/equity-reader-case.mjs` to check the manifest rules and the seven columns.

Comparar accepts the watchlist stocks: the URL key is `acao_<CODE>` (for example `selected=acao_PETR4,usd_brl,ipca`, which the stock page's "Comparar" button opens), validated in `domain/query.ts` like the series keys. A stock's monthly series is the close of the last trading day of each month (`domain/stock-series.ts`), built from `readStockHistory`, so alignment, base 100, windows, correlation and risk use the existing comparison code; the chart footer credits B3 when a stock is selected.

The stock page sends the stock's full daily history to the browser, so changing the period, grouping, chart type or average happens in the browser without another request.

The chart is TradingView Lightweight Charts, pinned to 5.3.0 in `package.json` and imported only in the browser. The attribution logo is off; the notice and link live on the credits page. Period, chart type, grouping, average and table view are kept in the page's state, not in the URL.

### Minha conta (`/app/acesso`, `/app/conta`)

The account area: access, the member's data, keys and saved items. Administration is described below.

| Route                          | What it shows                                                                                                                                                                                                                                 |
| ------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `/app/acesso`                  | Follows the person's account: a visitor is asked to sign in with Google; a new person sees the access request form; then pending, refused (with the date a new request is possible) or suspended; an admitted member is sent to `/app/conta`. |
| `/app/acesso/convite#<secret>` | Receiving an invitation. The secret is in the fragment, so it never reaches a server log; the page moves it to session storage, removes it from the address bar and the page reads who invited them and until when from the public `POST /api/v1/invites/preview` (secret in the body, no sign-in needed; any failure falls back to the generic sentence), and once the person is signed in it accepts the invitation once.                                  |
| `/app/conta`                   | Minha conta: name, e-mail and role as the API returns them, the link to the connection guide and, when `CRUZEIRO_SIGN_OUT_URL` is set, a "Sair" button in the heading (the telas show no sign-out).                                           |
| `/app/conta/excluir`           | Confirmation to erase the account. When the API answers `last_owner` the page becomes the approved last-owner screen.                                                                                                                         |

"Entrar com o Google" is a link to the platform's `/oauth2/start?rd=<path>` (only `/app/...` paths are accepted for `rd`, otherwise `/app/acesso`); it returns to that path after sign-in. Every account call sends `Accept: application/json` (set last, so no caller can replace it), so an unsigned request gets a 401, which the site reads as "not signed in", and has a 15 second deadline: a call that takes longer reads as a connection failure. The signed-in person is read once from `/account-api/me` by `SessionProvider` (`components/use-session.tsx`, mounted in the layout) and shared by the shell, the account area and the follow and save buttons; nothing is requested until one of them asks, and a change to the person's own account (asking for access, accepting an invitation) reads it again. The browser calls `/account-api` on the same address as the site (`domain/account-client.ts`, answers validated with zod in `domain/account.ts`). `CRUZEIRO_SIGN_OUT_URL` is optional: the platform's sign-out address, a site path or an https address; on the cluster it is `/oauth2/sign_out`, which clears the site cookie and returns to `/`. The Keycloak session stays, so the next sign-in is silent; a full logout needs a Keycloak post-logout redirect, to be configured later. Without it the account page has no Sair button and, after an account is erased, the person is sent to the home page. Fixtures in `domain/account-api-fixture.json` have the shape of the API's real answers, with made-up people (`pessoa@example.org`). Run `bun test cruzeiro` for the state tests (`domain/account.test.mjs`, `components/account-screens.test.mjs`).

#### Minhas chaves and saved items

| Route                       | What it shows                                                                                                                                                                                                                                             |
| --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `/app/chaves`               | Minhas chaves: the active keys (name, prefix `cz_<env>_<id>`, permissions, limits, expiry, last use) with Renovar and Cancelar; the empty state; the ten-key state, where creating waits until one is canceled. Canceled and expired keys are not listed. |
| `/app/chaves/nova`          | Create a key: name, permissions, validity. The new key is shown on this same page once and kept only in the page's memory: never in storage, never in the address, never logged.                                                                          |
| `/app/chaves/<id>/renovar`  | Renew: how long the old key keeps working (0 hours to 7 days, default 24), then the new key is shown once.                                                                                                                                                |
| `/app/chaves/<id>/cancelar` | Confirmation before a key is canceled for good.                                                                                                                                                                                                           |
| `/app/minhas-series`        | Followed series: name, source, last value, 12-month change and a small chart from the published catalog; stop following with undo; the 200-series limit.                                                                                                  |
| `/app/minhas-comparacoes`   | Saved comparisons: name, series, period, mode and day saved; Abrir reopens `/comparar` with the same selection, Excluir asks first and can be undone; the 50-comparison limit.                                                                            |

The browser calls `GET/POST /account-api/keys`, `POST /account-api/keys/{id}/rotate`, `DELETE /account-api/keys/{id}`, `/account-api/followed-series` and `/account-api/saved-comparisons` (`domain/keys-client.ts`, `domain/saved-client.ts`; shared request, paging and error handling in `domain/account-client.ts`). Answers are validated with zod (`domain/keys.ts`, `domain/saved.ts`); `domain/saved-view.ts` shapes catalog rows for the followed list. The buttons "Seguir a série", "Seguir a ação" and "Salvar comparação" (`components/member-actions.tsx`) keep their link to `/app/acesso` for visitors and act in place for admitted members. The account service also accepts the watchlist stocks as `acao_<CODE>`: "Seguir a ação" follows one, Minhas séries lists it with its last close and the day's change (from the stock readers, linking to `/acoes/<code>`), and saved comparisons keep stocks. A followed series reads "Seguindo" and stops following on click.

#### Administração (owners only)

Every route under `/app/admin/` is for an active owner. A visitor is sent to `/app/acesso` and any other member to `/app/conta`. The side menu shows "Administração" only to admins, and only inside the account area (public pages make no account request).

| Route                                                      | What it shows                                                                                                                      | API                                                   |
| ---------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| `/app/admin/pedidos`                                       | Waiting access requests with reason and age; empty state                                                                           | `GET /admin/access-requests`                          |
| `/app/admin/pedidos/<id>/aprovar`, `/recusar`              | Confirmation to approve (as Member) or refuse; the refusal says when the person may ask again                                      | `POST /admin/access-requests/{id}/approve`, `/refuse` |
| `/app/admin/convites`                                      | Every invitation with its situation (open, used, expired, revoked), newest first                                                   | `GET /admin/invites`                                  |
| `/app/admin/convites/novo`                                 | Create an invitation, optionally bound to an e-mail; the link `<origin>/app/acesso/convite#<secret>` is shown once, in memory only | `POST /admin/invites`                                 |
| `/app/admin/convites/<id>/revogar`                         | Confirmation to revoke an open invitation                                                                                          | `DELETE /admin/invites/{id}`                          |
| `/app/admin/pessoas`                                       | People with access or suspended; the last owner's buttons are disabled with the reason                                             | `GET /admin/users`                                    |
| `/app/admin/pessoas/<id>/papel`, `/suspender`, `/reativar` | Confirmation of the change; role and status are always sent together                                                               | `PATCH /admin/users/{id}`                             |
| `/app/admin/chaves`                                        | Every person's active keys with holder, limits, validity and last use                                                              | `GET /admin/keys`                                     |
| `/app/admin/chaves/<id>/limites`                           | The three limits (1 to 600 per minute, 100.000 per day, 300 files per hour)                                                        | `PATCH /admin/keys/{id}`                              |
| `/app/admin/chaves/<id>/cancelar`                          | Confirmation to cancel any key                                                                                                     | `DELETE /admin/keys/{id}`                             |
| `/app/admin/historico`                                     | Who did what, newest first, 20 at a time ("Ver mais")                                                                              | `GET /admin/audit`                                    |

Domain rules (who is an admin, the last owner, invitation situations, limits parsing, history sentences) are pure functions in `domain/admin.ts`; the typed calls are in `domain/admin-client.ts`; screens are `components/admin-*.tsx`. The history resolves names from the people, invitation and key lists. The audit reply carries a small typed `detail` (applicant id and the role the applicant holds once approved on request decisions; role and status before and after on account changes), validated as a strict object, and the history joins names from the people list. Entries written before the detail was recorded, and any entry whose person is not in the people list (for instance when the list cannot be read), keep a general sentence.

### Warm-up and probes

When the server starts, `instrumentation.ts` calls `server/warm-up.ts`, which waits for the server to listen and then asks it for `/`, `/series` and `/acoes`, one after the other. That fills the catalog, observation and price caches and loads the route code, so the first visitors do not pay for a cold read (under 15% of a CPU, a cold `/series` alone takes about 5 s). It uses `PORT` (default 3000) to find itself.

- `/healthz` is liveness: it always answers 200 at once and never waits for the warm-up, so the pod is not restarted while it warms.
- `/readyz` is readiness: 503 `warming` until the three pages above were read (or failed once), then 200 `ready`. Point the readiness probe at `/readyz`. Warming takes about 8 to 10 s at 15% of a CPU.
- A cache entry is renewed after ten minutes (the `snapshot` profile, defined once in `server/snapshot-cache-profile.mjs` and imported by both apps' Next configs). Next's own handler drops an entry at that time, so the visitor who came next waited for the whole read (seconds at 300m of CPU). `cruzeiro/stale-while-revalidate-cache.mjs` keeps serving the old entry until it expires (24 h) while Next reads a fresh one in the background. The handler holds at most `CRUZEIRO_CACHE_MAX_BYTES` bytes of entries (default 67108864, 64 MiB): the least recently read entries go first, and an entry larger than the whole budget is not stored. The warm-up still covers the first fill.
- The expensive reads are keyed by release. A small cached read (the `snapshot` profile) fetches `latest.json` and returns the manifest path; the observations, the real-interest table and the prices are cached per manifest path with the `max` profile, because a published release never changes. A renewal of the small read therefore downloads nothing when the path is unchanged. When a new release appears, the small read loads it before it returns, inside the background renewal, so pages keep getting the old release until the new one is ready. The real-interest table is cached apart so that a failed download is retried instead of being kept for the release.
- `CRUZEIRO_CACHE_REVALIDATE_SECONDS` (default 600) sets the renewal period of the `snapshot` profile. Next fixes the profile when it builds, so the container image ignores the variable at run time; it is only for measuring renewals, and must be set when building. `CRUZEIRO_CACHE_MAX_BYTES` (default 67108864) is the run-time setting: the byte budget of the cache handler. Both must be whole numbers above zero; anything else stops the server at startup. When the handler refuses an entry larger than the budget, or evicts one younger than its revalidate time, it logs one JSON line on the warning stream: the budget is then too small. Measure with `bun cruzeiro/test-support/measure-renewal.mjs [SNAPSHOT_URL]` (after `bun run cruzeiro:build`, in `web/`) starts the built site with `next start` under Bun (the image runs `node server.js`) under a systemd scope with 256 MiB, no swap and 30% of a CPU, behind a local stub of the snapshot. It visits about 70 different pages, renews every 40 s, switches `latest.json` to a second release name mid-run, and prints the time of `/`, `/series`, `/acoes` and `/conectar` (with the release it shows) every few seconds, the slowest `/healthz` and the memory peak of the scope.
