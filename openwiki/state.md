---
workstream: OFL
repo: this repo (Open-Finance-LakeHouse, public)
branch: main
phase: OFL-deploy
status: done
updated: 2026-10-18
---

> Written from a read of `main` at `d61ea70` and from deploying it on a new
> single-node cluster (2026-10-07). Earlier history of this project is in its commits
> and merged PRs, not repeated here.

## Ledger

| Phase | Status | Evidence | Note |
|---|---|---|---|
| Runtime requirements mapped | **done** | `d61ea70` | Images, env vars, secrets, pools, RBAC, endpoints: see `architecture.md`. |
| Runs on Ceph RGW | **verified** | cluster run, 2026-10-07 | Ingest and silver completed against Ceph S3 with no code change. |
| Full pipeline on the new cluster | **verified** | Airflow `dag_run`, 2026-10-08 | Ingest, silver and gold all succeeded (gold three times). Bucket after six silver runs: 124 MB, 463 objects. Still failing: `anbima` (no credentials). |
| Silver once per ingest wave | **done**, not yet seen on a scheduled wave | #44 | `ingest_done` markers; `OFL_SILVER_TRIGGER=any` restores the old trigger. |
| `ibge` repaired | **done** | #45 | Upstream route was down; now table 6381, variable 4099, 174 months. |
| `b3_cotahist` rolling years | **done** | #48 | Also filters per file, so the memory peak is one annual archive. |
| Image build in CI | **partly** | #47, #49 | Builds both images on PRs and main. Push to GHCR is off until the package grants this repo access and `PUSH_IMAGES=true` is set. |
| Federal bond secondary market | **code merged, not run on the cluster** | | `tesouro_buybacks` and `tesouro_sales` (open, ODbL) and `bacen_demab_trades` (private until its licence is checked) feed `fact_treasury_flow`, `fact_bond_trade` and the marts `mart_treasury_flow_daily` and `mart_bond_secondary_daily`. Not verified: a run of the three ingest tasks, silver and gold on the cluster (Spark is not available in the dev tree, so the two silver merges were not executed); `from_month: "2003-01"` has not been run as a backfill. |
| Public snapshot (`ofl publish`) | **deployed**, seeded by hand | #56, #58 | The target is a dedicated bucket on the lakehouse's own object store, the only one with anonymous read (objects only; listing, writing and the other buckets answer 403, checked from inside the cluster). First snapshot written by hand on 2026-10-09 from a throwaway pod: 8 marts. The DAGs with `publish_snapshot` after `ofl_gold` were published to the `deploy` branch on 2026-10-10. **Not verified:** the task on a scheduled cycle. `mart_yield_curve` and `mart_equity_daily` resolve to `private` (see `MART_INPUTS`); since 16 Dec 2026 only the B3 COTAHIST daily prices of `mart_equity_daily` leave as a site slice (`SITE_SLICES`), listed as not downloadable. |

## Handoff

- **Private research implementation (2026-10-16):** isolated file-first lane in
  `ofl/research`, separate Next app in `web/research`, PostgreSQL schema/jobs/reviews,
  exact pgvector baseline and a qualified local Qdrant pilot. See
  `docs/RESEARCH.md` and `docs/research/DECISIONS.md`. COTAHIST preserves all fields
  and non-futures markets. Existing equity/futures tasks are not migrated.
  Verified locally against disposable PostgreSQL/pgvector, synthetic COTAHIST,
  real OCR execution on a synthetic scanned PDF, and browser flows. The pinned
  multilingual model retrieves a synthetic OCR passage by paraphrase. This is
  **not** real-source coverage, a retrieval-quality benchmark or a production
  deployment. Real input inventory, compatibility cutover, private gateway rollout,
  capacity measurements and final backend selection remain unverified.

- **Unverified:** the new silver trigger on a real 03:00 UTC wave; whether 4 ingest
  slots are safe for the BACEN API (30 of 51 series share it).
- **Web dashboard:** the public face is `web/` (Next.js), which reads only the snapshot
  written by `ofl publish`. Built and looked at (desktop light and dark, phone) against a
  snapshot taken from the real lakehouse on 2026-10-09. Not deployed: the snapshot is not
  reachable from the internet yet. The cluster's gateway has a public route for the
  snapshot bucket alone (read-only), but it waits for a TLS certificate, a DNS record and a
  firewall rule, all on the owner's side; the route has never answered a real request.
  After that: a Vercel project on `web/` with `SNAPSHOT_URL`. The admin face (private
  network) is not built.
- **Worth doing here:** task timeouts; pin image builds to `uv.lock`; vacuum old Delta
  versions (each silver run leaves one behind, about 20 MB).

## OFL Inkwell research agents (implementation branch, 2026-10-18)

`agents/` adds market/archive/quality specialists using approved private Inkwell
packages, PostgreSQL conversations and separate specialist schemas. Private
packages are ignored and must never be published with this public repo. Read-only
tools call the existing private API; monetary values stay strings. One planning
call delivers source evidence tables without claiming a verified model narrative.
The private dashboard adds Pesquisa, saved investigations, evidence links,
specialist handoff and Markdown/JSON exports.

REST adds private OpenAPI discovery, storage-path-free release listings and
read-only per-principal bearer access. `ofl research mcp` provides five bounded
stdio read tools. Gateway and exact-origin checks remain in place.

Local verification covers Inkwell tool/ownership/security tests, a disposable
PostgreSQL restart/ownership test, actual stdio MCP initialization, backend tests
and a production research dashboard build. Live rollout and generation-model
validation remain pending; existing BGE-M3 is embeddings-only. This does not claim
the 20-item backlog or full historical/archive ingestion is complete.

The local agent image also bootstrapped against disposable PostgreSQL and rejected
unauthenticated requests (401). Browser fixtures passed query → exact source table
→ save/reopen → JSON export → specialist handoff and rendered on mobile. Model
planning prose is replaced deterministically so an invented reading cannot be
presented as financial evidence. Final local totals: 202 Python passes / 3 optional
skips and 9 Inkwell passes. The root Docker context excludes the private agent tree.

CI follow-up: specialist switches reset state in their action handler rather than
synchronously in a React effect. The optional research/MCP tests skip cleanly in
the core-only test lane. Web lint ignores the private research build output, so
running lint after a production build does not inspect generated bundles.

## Whole-product adversarial review (2026-10-18)

`docs/product/` records a repeatable workflow, 20 persona hypotheses, weighted
ranking/sensitivity, 24 planned outcome cases and an evidence-backed initial review.
Finance workers and data workers are primary; assessores, consultores and lay
market/investment-portfolio users are explicit cohorts. Engineering portfolio
reviewers are secondary and must not be confused with investment portfolio users.
No interviews, adoption findings or live-model quality measurements were invented.

Read-only deployed metadata found 37 published macro series/97,101 observations,
8 public marts, 4,183 collector-classified stored letter PDFs across 36 manifests,
and 3,078 news JSONL batch objects. Batch/PDF counts are not independently verified
article/opinion counts. 713 stored letter records lack publication dates. The new
private research index still has one quote date (2026-01-05) and zero active archive
passages/items/observations; this does not mean all OFL documents are absent.

The current agent cannot access core macro data or the separate raw letters/news.
`agents/evals/product-audit.ts` exercised the actual edge with synthetic sources
and scripted models: four structural gaps (knowledge/scoping prose suppression,
no dependent read after search, disconnected upstream assets) and two preserved
safeguards (exact source values/provenance and read-only tools). These are diagnostic
counterexamples, not real user-task or generation-model success-rate measurements.
No runtime feature changes or production writes were made. The inherited backlog
is labeled unvalidated; its inaccurate immutable-conversation claim is corrected.


## Workbench foundation — 2026-10-18

Product shape documented in `docs/product/SHAPE.md`: financial research, data
exploration and portfolio understanding, with finance/data workers both primary.
Initial implementation connects existing news/letter objects and validated macro
snapshots to private API, MCP, Inkwell tools and research/data dashboard journeys.
See `docs/research/WORKBENCH.md` for bounded sync jobs and export semantics.
Local checks: 26 PostgreSQL-backed workbench/agent-API tests passed; private Next
build passed; lint has two existing warnings and no errors; nine existing Inkwell
tests passed before the additional macro-tool contract test. Production deployment,
real-source bridge acceptance and user outcome gates are not established by these
checks. Generative synthesis and portfolio holdings analysis remain subsequent
work; text generation still requires a configured provider.

Final local foundation verification: 222 Python tests passed, three optional
Qdrant/OCR checks skipped; TypeScript typecheck and ten Inkwell tests passed.
Chromium acceptance with simulated API fixtures covered data discovery/query,
version-pinned CSV links, evidence search/passage inspection and mobile overflow.
Private Next build passed and ESLint reported no errors (two existing warnings).
Python fatal/syntax Ruff rules passed; the full broad Ruff policy is not clean in
this lane and is not claimed as a passing check. Live-source acceptance and rollout
remain outstanding.

## Sequential product workflows — 2026-10-18

User authorized all remaining shape/backlog stages sequentially. Added owned
workspace revisions/findings, snapshot-pinned multiseries preparation, descriptive
valued portfolios/scenarios, complete-contract price comparisons, scoped release
diffs, identity watchlists, scheduled checks with owner revalidation, prospective
job events and diagnostic triage/history. Private dashboard exposes these journeys;
MCP now has thirteen read-only tools. Inkwell permits six model steps/twelve tool
calls and independently re-reads cited passages rather than trusting user-side
model observations. Exact excerpts and draft interpretations are labeled distinctly.

Local: PostgreSQL product contracts, thirteen Inkwell tests, Next build/lint and
Chromium with real local API+database/synthetic inputs. The original diagnostic
artifact remains intact; sequential diagnostic is a separate file. Live macro and
one letter registered on an isolated disposable schema; no production pointer
changed. News rerun/live rollout and model acceptance remain separately tracked.
No claim of participant validation or historical completeness follows from this.

Real-source bridge rerun passed with the shipped news policy file: snapshot
20261018T040612Z, 38 open catalog entries/37 with data, two sampled series rows,
one news batch/two news items, one original letter. The isolated schema was
removed; no production corpus/pointer changed. Evidence is sanitized in
`docs/product/evidence/source-bridge-sequential.json`.

Interface parity follow-up: MCP can list/read caller-owned work (including portfolio
versions), and the data specialist can execute typed read-only dataset preparation.
Thirteen MCP tools total. Source-context verification remains independent of model
messages. Malformed finding/check tags reject as invalid input.

Real-source letter processing also passed: one actual PDF processed into fourteen
active passages in the disposable schema. Coverage-check comparisons exclude
self-generated job counts, preventing every scheduled run from producing a false
source-coverage change; the full operational snapshot remains inspectable.


## Research runtime updates — 2026-10-18

OFL #66–#68 added native CPU generation controls, guided document collection,
agent-to-dossier handoff, guarded comparison/chart arithmetic and incremental
remote indexing. See agents/README.md for the operational contract and
docs/product/IMPLEMENTATION.md for sanitized live acceptance and its limits.
The prior state file had been accidentally replaced with agent README content;
this update restores the full project state from #65 and preserves later
production observations below.

Production sequential acceptance after #67: all five research deployments ready
and GitOps reconciliation succeeded. API acceptance observed 37 populated macro
series, 366 news and 26 letter items (processing continues), pinned CSV checksums,
8,041-row dataset preparation, exact synthetic portfolio scenario and denial of
unconfigured identity. The probe was removed. Scheduled enqueue completed.
Real source-only agent: search + context read + verified excerpt, 5.06 s. Natural
question: two context reads and source retention, 47.53 s; optional generation
exceeded its budget and no interpretation was presented. This is integration
evidence, not reasoning-quality, customer-adoption or full historical-coverage
validation. Preserve earlier failed small-model diagnostics.

Live semantic acceptance found an eight-passage remote CPU batch exceeded its
120-second deadline before persisting any vectors. Use one complete passage per
remote request, saving progress independently; local SentenceTransformer batch
behavior remains unchanged. Model digest and no-truncation checks remain intact.

Actual Tailscale HTTPS browser acceptance passed agent-source-to-dossier handoff
(question and references), mobile width and zero client errors, with no injected
identity headers. An initial attempt timed out during rollout; repeat on ready
services passed. SSH stdio MCP connected: thirteen tools and successful catalog.

Single-complete-passage live embedding succeeded; hybrid search returned a real
vector contribution with the pinned model revision (39.6 s combined probe). This
validates the smaller-batch path, not complete indexing or retrieval relevance.

## Inkwell reuse follow-up

Use Inkwell 0.1.1 typed reply steps and current-turn evidence instead of parsing
model-facing Tool result strings. Native Ollama transport and exact revision-aware
excerpt verification live in private Inkwell; OFL retains finance/source policy.
Optional interpretation uses ctx.call and a named role under the runtime budget;
source quotation uses the existing strict composition binder. Inkwell source and
archives remain excluded from the public repository/images.

Inkwell contribution f01e741 is merged into its local private main (the repository
has no configured remote). All 847 tests passed with PostgreSQL; packed TS/Python
consumer checks passed. OFL consumes SHA-256-pinned private 0.1.1 packages and has
21 passing agent tests including spoofed-observation and revision-change cases.
The private runtime image must be rolled out separately; no private implementation
or archive is committed or included in public image contexts.

Optional generation now emits the existing Inkwell call-ledger records to private
structured service logs without prompt, response, source text or user identity.
Source-only workflow decisions do not fabricate model-call accounting.

The structural product diagnostic caught a routing regression: strict tool offers
initially omitted archive item-metadata reads after search. Restore that dependent
read in the archive offer. This gate is re-run, not declared passed from unit
tests alone. Existing source identity/role constraints remain enforced.

## Inkwell reuse live acceptance — 2026-10-18

OFL #69 is merged; private agent 2fe6c1e is deployed with healthy GitOps and all
five services ready. Actual source-only turn: HTTP 200, search + context read,
verified excerpt, no issues, 1.52 s. Actual Tailscale browser handed real sources
and question to a dossier, passed mobile layout, and reported no JavaScript errors.
Natural-language turn: sources read and verified, optional generation timed out,
46.85 s total. The conversation committed; the requested analytical interpretation
was NOT completed. Runtime completed is not a user-task-success metric.

A point-in-time corpus check found 281 matching vectors for 8,204 active passages
and 35 completed embedding jobs. Indexing progresses, but semantic coverage is
partial and relevance remains unmeasured. Actual participant and held-out analytical
tasks remain open. See docs/product/evidence/inkwell-reuse-acceptance.json.

## Retrieval coverage and fair processing follow-up — 2026-10-18

Expose scoped index coverage in API, dashboard/search exports and semantic agent
tables. Count active eligible passages and vectors for the pinned model/revision;
never equate complete local indexing with source completeness or relevance.
Keyword saved checks ignore indexing-only progress when comparing evidence.

Add default/embedding/checks worker lanes with disjoint job claims and compatible
shared/exclusive legacy advisory locks. Preserve serial Delta/source work while
allowing embedding and saved checks to progress independently. Atomic --if-idle
embedding enqueue prevents recurring queue growth. Private rollout uses a bounded
64-passage increment on the dedicated pool, not higher per-request model batches.

Add frozen-corpus document-level keyword/vector/hybrid evaluation with explicit
judgments, model/corpus hashes, ineligible/error denominators and an absent-topic
metric. A public twenty-document Portuguese synthetic development exercise uses
a temporary schema and the real configured model; it does not establish held-out
relevance, financial correctness or user outcomes. See
docs/research/RETRIEVAL-EVALUATION.md. Browser checks exercised partial/complete/zero
coverage against real local API/PostgreSQL, with mobile layout and no JS errors.

Research CI passed all 255 tests including optional OCR/vector-pilot dependencies.
The minimal unit lane initially could not collect the new integration module
without FastAPI; align its dependency guard with the other research suites. The
research lane continues to execute these tests against PostgreSQL.

## Deployed retrieval capacity acceptance — 2026-10-18

Public implementation PR #71 is merged. The private GitOps rollout applied the
pinned application images and separate default, embedding and checks workers;
all seven deployments became ready. A temporary owned saved check completed in
4.03 seconds while a real 64-passage indexing job remained running and had
persisted a new vector. The temporary check and its revisions were removed.

A browser exercised the deployed application through an SSH loopback tunnel with
a configured test identity at the trusted application boundary: dashboard/search
coverage, mobile layout and zero client errors passed. This does not retest
Tailscale authentication. The local Tailscale client had no active network state;
direct DNS/route attempts failed. Observed coverage was 358 of 9,491 active
passages (3.8%); these are changing point-in-time counts, not relevance scores.

Research CI passed 255 tests; the agent suite passed 22 with PostgreSQL and
typechecking. All main image builds passed. Request-local synthesis experiments
were rejected: one structured-response attempt timed out after 45.07 seconds;
a compact response took 40.61 seconds and failed draft validation. Production
model selection and configuration remain unchanged. Detailed acceptance evidence
is in docs/product/evidence/retrieval-capacity-acceptance.json. Useful supported
synthesis and independent user task outcomes remain open gates.


GPU follow-up: use the available local RTX 4090 with the exact pinned BGE-M3
manifest/weights, verified by digest and 100% GPU residency. Observed synthetic
indexing times for twenty documents: CPU 423.48 s, GPU batch-one 67.32 s including
first model load, GPU batch-eight warm 7.62 s. Database location, inference
versions and load differ; this is operational evidence rather than a controlled
hardware benchmark. Aggregate retrieval metrics agreed across all three runs;
vector/hybrid failed the absent-topic case. Add configurable bounded remote
batches (default one, GPU opt-in up to 32) and pipelined inserts, with a real
PostgreSQL interruption/retry test. Local suite: 253 passed, three optional skips.

## Source review and product-outcome evaluation — 2026-10-18

User constraint: desktop GPU was only for backfill, never a permanent backend.
Keep online services on the VPS. Add author relevance judgments to owned dossiers,
bound to question/captured-source hashes and authenticated owner. Changed sources
or questions require re-review; source-policy redaction covers review text.
Findings now require explicit citation selection instead of attaching every
reference automatically. Search results are candidate documents, not confirmed
pertinent evidence. No similarity threshold is inferred from synthetic cases.

Add private CPU-agent rehearsal and artifact-hash-bound manual outcome grading.
Missing baseline/no-agent trials remain unassessed; runtime success and correct
abstention do not count as requested artifact completion. UI source collection is
the default, with an explicit experimental interpretation option. Study protocol
covers finance/data workers, assessores/consultores and lay market/portfolio users;
no independent reviewers, interviews or participant outcomes are fabricated.


## Deployed outcome follow-up — 2026-10-18

OFL #73 (caa3eab) and private agent 1f0eefa are deployed; all seven services ready.
263 research CI tests, 260 local/three optional skips, 26 agent tests with
PostgreSQL and typecheck passed. Actual T02 catalog-backed scoping now returned
in 0.922 s; no dataset export was performed. T10 qualified absence took 1.181 s;
T21S source collection 3.821 s. T01 still failed the requested brief in 29.888 s.
Geographic ambiguity remains in a candidate headline. Baseline/no-agent conditions,
independent relevance judgments and participant outcomes are not evaluated.

Actual production API review binding/stale rejection/export/temporary cleanup
passed. Browser source-only agent→dossier→source inspection→review controls,
question invalidation, explicit citation selection and mobile passed with zero
JS errors over the SSH application boundary, configured identity/origin injected;
this does not retest Tailscale auth. The browser dossier was unsaved; local real
PostgreSQL browser acceptance completed save/export as well.

The larger 1.7B CPU candidate timed out at 45 s; the production 0.6B alias produced
no valid draft in 42.943 s under the same request-local context/token/thread
profile. No model was promoted, and the production baseline was reloaded.
Desktop GPU remains a completed backfill resource only. See OUTCOME-TRIALS.md and
evidence/vps-agent-outcome-followup.json / vps-cpu-model-comparison.json under
docs/product. The participant study protocol/tooling is ready, not conducted.
