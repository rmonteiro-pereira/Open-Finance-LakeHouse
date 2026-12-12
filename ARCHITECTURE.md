# Architecture

The package separates ingestion, lakehouse transformation, private research and the
public Cruzeiro service. Source metadata in `sources/registry.yml` drives ingestion
and the bronze-to-silver-to-gold pipeline; shared infrastructure belongs to `ofl/platform`.

| Module | Responsibility | Boundary |
|---|---|---|
| `ofl/ingestion` | Source extraction and typed bronze landing | Public providers and Delta storage |
| `ofl/transform` | Spark silver conformance and DuckDB gold marts | Bronze, silver and gold Delta tables |
| `ofl/streaming` | Trade ingestion and event-time aggregation | Landing files and streaming Delta tables |
| `ofl/quality` | Data contracts | Typed lane inputs |
| `ofl/platform` | Storage, logging, metrics, lineage and Spark runtime | Shared infrastructure |
| `ofl/documents` | Document collection | Document sources and archive storage |
| `ofl/research` | Private research ingestion, querying and application services | Separate research settings, credentials and database |
| `ofl/cruzeiro` | Public-service accounts, API-key lifecycle, audit events, rate windows and verified public snapshots | Dedicated PostgreSQL database; serving reads accounts and changes only permitted key columns; no research imports |
| `ofl/cli.py` | Command registration and invocation | Lazy loading of optional service dependencies |

Cruzeiro's `config.py` validates its own environment settings. `db.py` owns numbered SQL
migration application and grants. `keys.py` owns key parsing, HMAC verification and
transactional creation, rotation and revocation. `audit.py` writes structured events on
the caller's connection. `rates.py` atomically increments persisted counters and removes
expired windows. Lifecycle operations serialize on a per-user transaction advisory lock; migration
application serializes on a transaction advisory lock. Store constraints enforce the
account, request, invite and key invariants. Admission tables are unavailable to serving
until the admission layer exists. The serving identity cannot modify or
remove audit history or perform DDL. Retention uses a separate maintenance identity.

`snapshot_contract.py` validates public metadata and release paths. `snapshot_http.py`
streams bounded HTTP bodies without redirects. `snapshot.py` verifies publish-format
Parquets, builds immutable catalog/file maps and per-series date indexes, and swaps one
version reference after full validation. Callers pin that version for the whole request;
failed refreshes preserve the previous one. These modules read only the public snapshot,
never the private research store or lakehouse credentials. `snapshot_refresh.py` owns the
application daemon and shutdown, reusing `rates.prune_windows` in a separate short-lived
database transaction for hourly cleanup. No network fetch runs inside that transaction.

The public HTTP layer, Keycloak integration and admission workflows are
outside these foundations. The configured first-owner subject is data for that
future identity boundary; it never elects the first visitor. Usage, transaction contracts,
configuration and test commands are in the README's Cruzeiro section.

The medallion design is detailed in [the lakehouse design](docs/architecture/redesign.md).
Private research usage and boundaries are described in [the research guide](docs/RESEARCH.md).
