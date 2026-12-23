# Architecture

The package separates ingestion, lakehouse transformation, private research and the
public Cruzeiro service. Source metadata in `sources/registry.yml` drives ingestion
and the bronze-to-silver-to-gold pipeline; shared infrastructure belongs to `ofl/platform`.

Treasury silver conformance keeps one row per `(bond, maturity, date)`, choosing the latest ingestion within that key. Maturity comparison in the Delta merge is null-safe, so quotes without a maturity
remain idempotent. Replaying the full bronze snapshot updates existing keys and inserts previously collapsed maturities. Keys absent from bronze remain in silver; a corrected or removed maturity
requires a one-off full rebuild from bronze to remove stale rows.

| Module          | Responsibility                                                 | Boundary                                                                |
| --------------- | -------------------------------------------------------------- | ----------------------------------------------------------------------- |
| `ofl/ingestion` | Source extraction and typed bronze landing                     | Public providers and Delta storage                                      |
| `ofl/transform` | Spark silver conformance and DuckDB gold marts                 | Bronze, silver and gold Delta tables                                    |
| `ofl/streaming` | Trade ingestion and event-time aggregation                     | Landing files and streaming Delta tables                                |
| `ofl/quality`   | Data contracts                                                 | Typed lane inputs                                                       |
| `ofl/platform`  | Storage, logging, metrics, lineage and Spark runtime           | Shared infrastructure                                                   |
| `ofl/documents` | Document collection                                            | Document sources and archive storage                                    |
| `ofl/research`  | Private research ingestion, querying and application services  | Separate research settings, credentials and database                    |
| `ofl/cruzeiro`  | Public API, admission, keys, audit, rates and public snapshots | Dedicated PostgreSQL; column-scoped serving writes; no research imports |
| `ofl/cli.py`    | Command registration and invocation                            | Lazy loading of optional service dependencies                           |

The public Next.js application in `web/cruzeiro` reads only published snapshots through
`web/server/snapshot.ts`. Its raw readers pin catalog and observations to one manifest (`web/server/series-release.ts` caches the prepared series per release) and load only
the optional real-interest mart; its failure affects only the sections that depend on it; the other web applications reuse the same module.
`cruzeiro/domain/metadata.ts` supplies Portuguese presentation metadata, `numbers.ts` holds
pure calendar and numeric rules and the `Intl` formatters, each built once because building one per value is slow (`number`, `publicationLabel`, `shortMonthLabel`), `chart-line.ts` turns a series into the line a chart draws (the period cutoff is worked out once per line, never per point), caps each line at about two points per drawn pixel (2000 for history charts, 1000 for the compact related charts: a capped line keeps its first and last point, the lowest and highest point of each stretch and the points the date axis can label (`axisTickIndexes`, at most 18 labels, the same rule the axis uses), recorded in the line's `thinnedFrom` so the axis names the same dates as on the full line, the Selic target keeps every change, and tables, downloads, bars and Base 100 comparisons use the full series), and `series.ts` prepares visibility, derived inflation and
quality summaries. Server-rendered route components retain the full observations; client
components receive only summaries and points drawn by their SVG charts. Source and licence
conditions come from optional catalog attribution, preserving each calculated input separately.
`domain/query.ts` validates URL state against public availability at the route boundary; client controls share that canonical state through `UrlState`, which also keeps the last requested query (`domain/requested-query.ts`) so that changes made before the server answers add up. Unavailable series never enter the public view.
The overview, comparison, connection, public catalog and four series sections share the shell (which also hosts open lists and dialogs, so that they take its theme), URL controls, Base UI primitives,
and chart frame. The shell emits the rail and phone navigation together; CSS media queries select the layout at 900px without a hydration-time viewport switch. Series, overview, stock list and comparison layouts use the same approach, with their existing breakpoints. The root layout preloads the Latin Manrope WOFF2 subset and requests Geist Mono only when used. Manrope uses the metric-adjusted local Arial fallback generated by next/font. Chart hosts reserve their dimensions at first paint. The loading state reserves a viewport of content at every width to keep the footer out of streamed layout shifts. A resize observer gives catalog trends their drawing width and keeps stock list canvases mounted only in the layout that CSS displays. Series actions mount once in `SeriesLayout`; CSS grid ordering places them between the phone hero and summary and beside the desktop title without resetting follow state. The shell coordinates the open filter by `useId` instance identity, so equal labels in hidden responsive copies cannot open extra portals; `components/global-search.tsx` owns searchable catalog results (its matching rule, `matchesSearch` in `domain/search-match.ts`, is shared with the comparison picker) in the same modal host as menus and the phone detail drawer. The global search defers rendering results so the dialog can open and focus its field first.
The presentation CSS retains the approved selectors, declarations and cascade in files grouped by subject; the SVG renderer retains the same geometry in typed chart modules.
The stock screens (`/acoes`, `/acoes/<code>`) read daily B3 prices through `web/server/stock-prices.ts`, the only module they ask for prices;
it caches the optional table once as compact per-code columns and shapes each screen's data from them (`readStockCodes`, `readStockSummaries`, `readStockHistory`, `readStockMonthEnds`); the layout reads only the catalog index (`indexSeries`, `latestSelicDate`) and the static watchlist, never observations or prices, and the home page reads the same index for its figures (`homeFigures`). `web/server/warm-up.ts`, started by `web/cruzeiro/instrumentation.ts`, fills the snapshot caches at start by asking the server for `/`, `/series`, `/acoes` and `/renda-fixa` in turn; `/healthz` stays liveness and `/readyz` is readiness (503 until the warm-up ends). After startup readiness, treasury bond pages are warmed one at a time in the background, with a one-second pause after each request to leave CPU time for visitors. Snapshot renewal replaces the pending bond queue; all snapshot reads retain the shared HTTP limiter. Renewal never blocks a page: `web/cruzeiro/stale-while-revalidate-cache.mjs` (the `default` cache handler in `next.config.mjs`) serves an entry past its ten-minute revalidate time until it expires (within a byte budget, `CRUZEIRO_CACHE_MAX_BYTES`, evicting the least recently read), so Next renews it in the background. The expensive work is cached per release: a small read of `latest.json` (profile `snapshot`) returns the manifest path and prepares that release before it returns; the prepared series (`getPreparedRelease` in `web/server/series-release.ts`, which runs `prepareSeries` once per release; `snapshot.ts` keeps the raw reads), stored with each series' observations packed as one JSON string and parsed lazily (`domain/series-storage.ts`), and the grouped prices are `use cache` entries keyed by the manifest path (profile `max`), so a request only decodes them, an unchanged release costs only the small read and a new one is prepared in the background. A release prepared without its optional real-interest table logs a warning and is renewed on the snapshot period. The rendered series page (`CachedSeriesView`, keyed by the manifest path and a `SeriesViewRequest` from `domain/series-view-request.ts`: series, period, tab and current year) and the unfiltered catalog (`CachedCatalog`, keyed by the manifest path, used when `isPlainCatalogAddress` in `domain/query.ts` holds) are `use cache` components with profile `max` as well, so a warm request decodes their output instead of rendering it; a comparison or second line other than the default is drawn per request, and a release renewed on the snapshot period renews these pages with it. The cached components read nothing about the visitor: the session, follow buttons and saved items are read in the browser, and the address state wraps the cached part from outside (`components/cached-views.test.mjs` checks the server-side imports). The table is the optional `mart_equity_daily` site slice (seven columns, accepted only as derived, no download, input `b3_cotahist`), which the routes show as the unavailable state when absent. `test-support/equity-reader-case.mjs` checks the acceptance rules and the columns asked.
`domain/stock-candles.ts` and `stock-figures.ts` hold the pure rules (grouping, period windows, 20-day average, day change, twelve-month extremes, list filtering);
`equity-rows.ts` turns table rows into histories and `stock-companies.ts` holds the static names. The only chart library is TradingView Lightweight Charts 5.3.0, loaded in the browser by `components/stock-chart.tsx` and `stock-mini-chart.tsx`;
`stock-chart-options.ts` holds its colours and options. The comparison screen also takes the watchlist stocks as inputs: `domain/stock-series.ts` turns a stock's history into month-end closes and a `DisplaySeries` with the key `acao_<code>`, which `domain/query.ts` validates, so the existing alignment code runs unchanged. Credits and licence texts are served from `web/cruzeiro/public/licencas`.
The fixed-income screens (`/renda-fixa`, `/renda-fixa/<bond>`) use the same snapshot boundary and per-release cache pattern through `web/server/treasury-prices.ts`. `domain/treasury-rows.ts` validates the fixed Tesouro contracts, `treasury-bonds.ts` owns permanent identities and flow aggregation, and `treasury-curve.ts` groups same-date quotes by product. `treasury-prices.ts` caches only bond identities, latest quote dates, flow presence and the current curve per release; compact histories are separate `max` entries keyed by manifest path and bond key. The snapshot reader projects identity columns for the summary and pushes date or bond equality into Hyparquet row-group pruning, selecting matching column positions before creating row objects. A bond’s quote and flow reads run concurrently, and the selected column chunks of each row group share a coalesced byte range; each scan still processes one group at a time. Treasury reads use a read-local HTTP buffer with manifest file lengths, small footer reads and rejected-promise eviction; servers without range support fall back to whole-file reads. The publisher sorts only the two treasury files by `(bond_key, date)` with 8192-row groups, retaining older layouts as readable snapshots. `web/server/snapshot-http.ts` admits every snapshot HTTP attempt (JSON, whole files, ranges and retries) through one process-wide limiter, shared even across separately bundled routes: 70ms between starts, at most six slots through body consumption, and four total attempts for 429/5xx with bounded backoff. The byte buffer drops rejected promises; Hyparquet scans remain local to an invocation, Next drops failed in-flight fills, and the cache handler stores only successfully consumed streams. Separate processes behind the same client address need a shared upstream budget. It never constructs every bond history together. `components/cached-treasury.tsx` caches the rendered list and bond pages; `treasury-list.tsx` and `treasury-history.tsx` reuse the series charts, point cap and formatters. The interest rate pages share one set of parts: `domain/rate-page-query.ts` resolves the day and the choices in the address against published days given by the caller, `components/rate-screen.tsx` is the frame that limits their styles, and `day-control.tsx`, `rate-options.tsx`, `toggle-chips.tsx`, `pinned-days.tsx`, `rate-numbers.tsx`, `calculation-notes.tsx` and `rate-loading.tsx` draw what more than one page shows. The publisher leaves the full mixed-source yield mart private and releases only a source-filtered, column-scoped Tesouro Direto slice (ODbL). Retail flows remain the open Tesouro flow mart. No secondary-trade data enters these pages.

The Cruzeiro public routes for overview, comparison and connection have separate App Router entries. Comparison tables and the stock detail summary render on the server. The client owns the controls and the interactive plots. The shared shell defers the menu and global search dialog until use, and session validation stays behind the account request. Plot containers reserve their height before the client loads the renderer. The first line chart of the series, bond, yield-curve and comparison pages is also drawn on the server: `components/chart-settings.ts` holds the chart's inputs and defaults, `chart-rendering.ts` and `chart-axes.ts` describe the drawing as plain shapes (`chart-shapes.ts`), and `first-drawing.ts` writes them as markup, while in the browser the same description becomes live elements. An intersection observer skips hidden responsive copies and nearby plots share a queue that draws one per browser task, allowing input between plots. SVG charts redraw when their widths change, and Lightweight Charts handles resizing its own canvases. The font fallback preserves stock sector filter wrapping while Manrope loads.

The account area (`web/cruzeiro/app/app/*`, `components/account-*.tsx`, `domain/account*.ts`) lets people sign in, ask for access and read or erase their account. How a signed-in request is authenticated: the account API accepts only `Authorization: Bearer <realm access token>` (`ofl/cruzeiro/account_auth.py`), verifies it against the realm keys and ignores cookies and forwarded identity headers. The token is not something a page can hold; the platform's sign-in policy on the route `cruzeiro-signed-in` (`/account-api`) keeps the session and puts the token on the request, and mutating calls must carry the site's own `Origin`. So the browser calls `/account-api` on the site's own address with its session cookie (`domain/account-client.ts`), and the Next server does not forward anything: the session belongs to the gateway, the server never sees a token, and a server-side call would have nothing to send. The platform's policy replaces any client Authorization header with the token, answers an unsigned request with a redirect to sign-in, or with 401 when the request has `Accept: application/json`; the client always sends that header, treats 401 as a visitor and keeps redirects manual as a safety net. `domain/account.ts` validates every answer with zod and turns it into one of the screens (`accessStage`); the owner count is not exposed by the API, so the last-owner screen appears when the delete call answers `409 last_owner`. Sign-in is a full page navigation to the platform's `/oauth2/start?rd=<relative /app/... path>`, which returns to `rd`; the site builds that link only from safe paths (`signInAddress`), and the invitation secret waits in session storage across the round trip; the invitation flow asks the public `POST /api/v1/invites/preview` for the inviter's name and expiry before sign-in (`previewInvite` returns null on any failure and the screen uses its general sentence), and the pending screen shows `access_request.requested_at`; both need the API of PR #139 and fall back to general sentences without it. Sign-out is the platform's `/oauth2/sign_out` (set as `CRUZEIRO_SIGN_OUT_URL`): it clears the site cookie and returns to `/`, while the Keycloak session stays, so the next sign-in is silent. A full logout needs a Keycloak post-logout redirect, to be configured later. Every call goes through one `send` that sets `Accept: application/json` last and a 15 second deadline (a timeout reads as a connection failure). A `SessionProvider` in the layout reads `/me` once, on the first request from the shell inside the account area or from a follow or save button, and shares it; `useAdmittedMember` and `useAdmin` build on it, and a change to one's own account reads it again. The provider also keeps a non-secret `localStorage` note that this browser had a signed-in person, so the shell can show Conta (instead of Entrar) and, for owners, the Administração entry on public pages without asking every visitor's session. The note is set for a person, cleared for a visitor and kept when the answer is unreadable (`signedInNoteAfter`). Every address of the account area lives in `domain/account-routes.ts`. The navigation entries come from one pure function, `shellLinks(session)` in `domain/shell-links.ts`: a visitor sees "Entrar" (`/app/acesso`), a signed-in person sees "Conta" (`/app/conta`) in its place, and owners also see "Administração". A browser that has never held a session reads none on public pages, so it shows "Entrar" until the person opens the account area once.

Keys and saved items (`components/key-*.tsx`, `saved-*.tsx`, `member-actions.tsx`, `domain/keys*.ts`, `domain/saved*.ts`) use the same browser-to-`/account-api` path. `readList` and `submitForAnswer` in `domain/account-client.ts` own paging (`next_cursor`), `Accept: application/json`, session loss and error wording; each area adds only its zod schemas and the messages its screens need. A new key's credential exists only in the state of the page that created it, so leaving the page ends it; nothing secret reaches storage, the address or a log. The followed and saved lists show names and numbers from the published catalog, read on the server (`domain/saved-view.ts`), joined in the browser with the keys the account service returns. The account service accepts catalog series and the watchlist stocks (`acao_<CODE>`), so stocks are followed and saved like any series; the followed list shows a stock's last close and day change from the stock readers.

Administration (`components/admin-*.tsx`, `domain/admin*.ts`, routes under `app/app/admin/`) follows the same browser-to-`/account-api` path and the shared `readList`, `readPage` and `submitForAnswer` helpers. the rules for a change to a person (`PersonChange`, `changeApplies`, `changeBody`) live in `domain/admin.ts`; `useAdmin` allows only an active owner (the API enforces it again with 403 `owner_required`): anyone else is sent to the account page. Every decision has its own confirmation page (a route, not a dialog) built on one `ConfirmScreen`, and the page reads the list again so a request already decided by another owner shows a neutral "no longer on the list" page instead of failing. The last-owner rule is computed from the people list for the disabled buttons and enforced by the API (409 `last_owner`). The history shows the audit log with identifiers replaced by names taken from the people, invitation and key lists; entries written before the audit row carried `detail` (applicant and role granted, or role and status before and after) get a general sentence rather than a guess, and so does any entry whose person is not in the people list (for instance when that list cannot be read). The invitation link is built in the browser from the secret in the API answer and shown once.

Local-only comparison tools in `web/cruzeiro/test-support` create a snapshot fixture without changing the production reader. `domain/comparison.ts` aligns published monthly closes
before calculating normalized levels, calendar windows, volatility, drawdown and correlation. The overview composes the existing chart renderer and source publication table;
connection examples use the configured public site origin and public snapshot values. The account address `/app/acesso` is reserved for
the separate account interface; these public screens do not authenticate or save personal data.

Cruzeiro serves self-hosted variable WOFF2 subsets from `web/cruzeiro/app/fonts`. The root layout preloads Manrope for body text and lets the browser request Geist Mono when used. Both subsets preserve hinting and OpenType features, including Manrope's tabular digits. `reference-fonts.css` matches the local mono fallback's line metrics and fractional glyph advance to Geist Mono while the download completes.

Cruzeiro's `config.py` validates its own environment settings. `db.py` owns numbered SQL
migration application and grants. `keys.py` owns key parsing, HMAC verification and
transactional creation, rotation, revocation and safe per-holder key listings.
`followed_series.py` and `saved_comparisons.py` own personal list storage and bounded
creation-order reads through `pagination.owner_rows`. Account mutation locks serialize their
per-person totals; `queries.py` supplies the single public series visibility rule against an
already loaded immutable catalog, plus the `acao_<CODE>` rule that lets these two lists hold the
stocks of the snapshot's `mart_equity_daily` site slice (`SnapshotVersion.stock_codes`, read once per release), which have no catalog entry. These stores neither fetch snapshots nor write audit events.
Migration 005 adds their tables, indexes and comparison constraints; a database trigger owns
their erasure when a user becomes deleted, including updates from older application images.
The serving role receives only SELECT, INSERT and DELETE on these tables.
`owner_operations.py` composes accounts, keys and audit for owner quota changes, holder
listings and newest-first audit pages; none of those lower modules imports it.
`audit.py` (events may carry a typed `AuditDetail` of ids and role or status names) reads and writes structured events on
the caller's connection. `rates.py` atomically increments persisted counters and removes
expired windows. Lifecycle operations serialize on admission and per-user transaction advisory locks; migration
application serializes on a transaction advisory lock. Store constraints enforce the
account, request, invite and key invariants. `accounts.py` owns identity refresh, verified realm-role
ownership grants, owner authorization and account erasure, including identity HMAC transfer to
unlinked expiring refusal waits. `admission.py` owns access requests and
single-decision review, owner request listings, surviving refusal waits and audited refusal retention; `invites.py` owns domain-separated invitation issuance, read-only preview, consumption, and `invite_preview.py` serves the preview publicly at `/api/v1/invites/preview` (no key, one identical 404 for every unusable or malformed credential, rate-limited by the edge),
listing and revocation. These mutations take a common admission transaction lock before sorted
person locks, shared with key lifecycle operations; database account triggers take that same
common lock before row locks. The frozen migration retains `admission_state` and its trigger; the service neither reads
that historical marker nor grants serving SELECT on it. Ownership originates only in the
verified token’s exact `realm_access.roles` entry `cruzeiro-owner`, carried as a typed boolean
by `identity.py`. Each browser sign-in promotes role holders to active owners and audits the
change once; role loss does not demote existing owners. Account roles are member and owner; status gates key and personal-list access. Approval and invitation
consumption activate members while preserving ownership. Migration 004 converts historical
readers, restores the deleted-account trigger before commit and removes invitation roles.
The serving role receives only the admission
columns needed by these functions. `pagination.py` also carries typed owner keyset cursors, bounded pages and account HTTP
signatures bound to actor, route and page size. Unchanged sign-ins return through a read-only path before the admission lock.
The serving identity cannot modify or remove audit history or perform DDL. Refusal retention
uses the serving identity with a delete trigger restricting requests to refusals older than
90 days; audit retention uses a separate maintenance identity. The snapshot worker runs each
hourly cleanup in its own short transaction so maintenance failures remain independent.

`snapshot_contract.py` validates public metadata and release paths. `snapshot_http.py`
streams bounded HTTP bodies without redirects. `snapshot.py` verifies publish-format
Parquet checksums and footers before decoding observations, builds immutable catalog/file
maps and compact per-series date/value vectors, and swaps one version reference after full
validation. It bounds cumulative bytes before downloading and uncompressed bytes before decoding,
requires open catalog inputs for downloadable tables, reuses unchanged pointer/manifest
versions and fingerprints manifest/catalog bytes. Table files remain encoded. Callers pin
that version for the whole request;
failed refreshes preserve the previous one. These modules read only the public snapshot,
never the private research store or lakehouse credentials. `snapshot_refresh.py` owns the
application daemon and shutdown, reusing `rates.prune_windows` in a separate short-lived
database transaction for hourly cleanup. No network fetch runs inside that transaction.

`api.py` owns FastAPI lifecycle, probes and HTTP routing. `queries.py` owns shared
scope/licence enforcement, pinned snapshot reads and cursor-bound paging for both the
API and MCP. `ofl/attribution.py` owns the source and reuse terms of each series, shared by these
queries and by `ofl/publish.py` for the public catalog, manifest entries and embedded Parquet credit.
`ofl/bond_identity.py` owns the `bond_key` (bond family and maturity) that joins Tesouro Direto quotes, Tesouro flows and BCB secondary-market trades. Its shared product map normalizes the quote name `Tesouro Renda+ Aposentadoria Extra` to the existing flow family `Tesouro RendA+`; source names remain in quote `bond` and flow `bond_type`. Gold registers this map as `dim_bond_family`, so rebuilding gold and publishing on midgard repairs existing RendA+ joins without rebuilding silver.
`ofl/futures_contract.py` owns the expiry of a DI1 or DAP futures contract, read from its code. Gold registers the DI1 dates as `dim_di_expiry` for the contracts missing from `dim_instrument`. `ofl/business_calendar.py` owns the bank holidays, the count of business days and the date a number of business days away, always with the holidays the market knew on a given date: Consciência Negra entered prices only after its law of December 2023.
`ofl/interest_rate_curve.py` owns the curve calculations on 252 business days: the rate at a term without extrapolation, the rates at the fixed terms of a day, forward rates, implied inflation, which contracts enter or are shown on a curve, and changes in basis points. Its `CURVE_RULES` holds the minimum term, minimum trading and months shown of DI1 and DAP, and `curve_vertices` builds a curve from the contracts of a day. It is pure functions, used by `ofl/treasury_curve.py` and `ofl/rate_futures_curve.py`; `mart_di_curve_points` still interpolates in a straight line over calendar days.
`ofl/rate_futures_curve.py` owns the curves of B3's futures, nominal from DI1 and real from DAP, with the values of every contract and fixed term on a trade date. Gold reads the settlement rates in `fact_derivatives_quote`, registers the results as `rate_futures_day` and `rate_futures_curve_term`, and `mart_rate_futures_daily` and `mart_rate_futures_curve_terms` store them. Both marts are private.
`ofl/transform/gold/computed_tables.py` registers every table that Python computes for the gold SQL marts, and decides what a failed calculation leaves out; `runner.py` beside it runs the marts and their checks.
`ofl/copom_calendar.py` owns the Copom meeting dates and the first day each decision is in force, read from `sources/copom_meetings.yml`. Gold registers them as `dim_copom_meeting`, and `mart_copom_decisions` joins them to the Selic target series.
`ofl/treasury_curve.py` owns the Tesouro Direto curves: which bonds form or extend each one, and the values of every bond and fixed term on a trade date. Gold reads the `tesouro_direto` rows of `fact_treasury`, registers the results as `treasury_bond_day` and `treasury_curve_term`, and `mart_treasury_bond_daily` and `mart_treasury_curve_terms` store them.
The pinned snapshot retains its public catalog URL so download credits remain accessible without API scopes.
The files themselves may come from another address (`snapshot_read_url`), because the public one does not serve the B3 stock prices.
Publication filters runs before retention when `OFL_PUBLISH_FIRST_RUN` is set, preserving hidden objects.
`SITE_SLICES` in `ofl/publish.py` lets a private mart release one source's rows and fixed columns for the site: today the
daily B3 COTAHIST prices of `mart_equity_daily` (symbol, date, open, high, low, close, volume), published as non-commercial use by
the owner's decision of 16 Dec 2026, and the Tesouro Direto quotes of `mart_yield_curve` under ODbL, filtered to `source = tesouro_direto`
with explicit quote columns including source identity. Each slice is uploaded for the site but listed as `derived` with `download: false`, so the API
and MCP do not offer it; Yahoo and ANBIMA rows and unpublished computed columns stay private. `mcp.py` adapts those queries to five read-only tools using the official
stateless Streamable HTTP transport with JSON replies. It validates typed tool arguments
and executes synchronous queries in the thread pool, returning exact representation text
rather than parsing numbers again. `request_checks.py` owns common bounded JSON-body
and exact-origin checks, reused by the account and MCP HTTP boundaries. MCP authenticates
and commits counters before these body checks. Its transport manager shares application
lifespan with the database pool; it retains no client sessions. SDK diagnostics are
filtered before rendering, and unexpected tool failures use the application's logging,
which records where they happened without exception messages.
`auth.py` owns the bounded PostgreSQL pool and the short verification and quota transaction,
which commits before snapshot reads. Verification returns the timestamp already written to
`last_used_at` for quota windows and the usage day. The HTTP boundary then records the final
status for that UTC day with a single autocommitted upsert after the handler, taking the
place of the standalone database clock query in the request's round-trip budget. A failed
usage write is logged by request ID. Migration 007 grants serving execution of the
increment-only function and reserves direct table access for the database owner. The owner
uses `rates.py` through `cruzeiro-usage` for ISO week aggregates and 56-day retention.
`problems.py` supplies sanitized public
errors, and the request boundary adds server-generated IDs and common headers even to
framework and unexpected errors. `pagination.py` signs query/snapshot-bound continuation
state using the release content fingerprint. `representations.py` preserves numeric JSON/CSV
values and hashes exact response bytes with the snapshot identity and output version for
conditional reads; table ETags are prepared once during version construction from the
fingerprint, output version and checksum. `auth.py` charges the hourly file window only
for GET requests matching the exact table file route in the ASGI scope. `openapi.py`
describes only the versioned public API. Public API and MCP release the quota connection before snapshot reads
and the usage connection before sending the response;
account additions only inspect the in-memory catalog within their account transaction.

`identity.py` verifies Keycloak tokens with PyJWT and performs bounded, cached JWKS reads before
admission transactions. `IdentitySettings` requires both explicit realm endpoints; it is separate
from `APISettings`, which does not require realm configuration for the public API.
`CruzeiroSettings` contains no owner identity. The first visitor receives no special privileges.
`account_api.py` owns the separate account router in the same FastAPI application.
`account_auth.py` bounds mutation bodies, enforces exact browser origin, verifies realm
tokens before pool checkout and owns the short sign-in/operation transaction and account
error mapping. Mutations take the common admission lock before rechecking account privileges.
The common request boundary applies account no-store headers and sanitized request IDs;
account routes are excluded from the public OpenAPI document. Usage, transaction contracts,
configuration and test commands are in the README's Cruzeiro section.

The medallion design is detailed in [the lakehouse design](docs/architecture/redesign.md).
Private research usage and boundaries are described in [the research guide](docs/RESEARCH.md).

Cruzeiro catalog presentation lives in `catalog-controls.tsx` and `catalog-table.tsx`: the server clamps the original requested page separately for the desktop/tablet size and the phone size, gives each presentation its own canonical row and pagination queries, and emits both table and compact presentations; media queries select the visible presentation before hydration. Comparison search crosses the client boundary with searchable metadata only; comparison calculations remain on the server.
Treasury flow chart end labels follow the last published observation when the quote window extends beyond it. Other charts retain their right-margin labels.
