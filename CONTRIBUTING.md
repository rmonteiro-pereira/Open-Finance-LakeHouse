# Contributing

The bar here is "a repo I would be happy to inherit": it runs from a clean clone, the tests
mean something, and the reasoning is written down.

## Setup

Requires **Python 3.11+**. The core install is deliberately light — Polars and DuckDB only —
with the heavy lanes behind extras.

```bash
git clone https://github.com/rmonteiro-pereira/Open-Finance-LakeHouse.git
cd Open-Finance-LakeHouse
pip install -e ".[dev]"
```

`uv.lock` is committed. Please do not commit a re-resolved lock file unless changing a
dependency is the point of the change.

Optional extras, installed only when you need that lane: `spark`, `streaming`, `airflow`,
`yahoo`, `lineage`.

## Tests

```bash
pytest -q          # default offline suite
```

The default CI job runs these tests. They need **no cluster, no MinIO, no Spark session, no Airflow
and no API keys** — that constraint is deliberate, and it is what makes the green badge worth
looking at. `.github/workflows/tests.yml` installs base + `dev` only.

**Keep it that way.** A test that needs a network service, a credential or a running cluster
belongs behind an extra and a marker, not in the default run.

Hand Arrow data to `write_deltalake`, never a polars frame: convert it with `.to_arrow()` first.
`tests/conftest.py` fails any test that does otherwise, because polars 1.43.1 stored wrong text on that
path without an error.

The separate `silver-integrity` CI job runs local Spark/Delta regressions with Java 17,
Python 3.11 and the locked `spark` extra. It uses temporary local tables, two worker cores
and a 1 GiB driver heap. To run these checks locally:

```bash
uv sync --locked --extra dev --extra spark
OFL_TEST_SPARK=1 SPARK_LOCAL_IP=127.0.0.1 uv run --no-sync pytest -q tests/test_silver_integrity_spark.py
```

`JAVA_HOME` must point to Java 17. Delta's JVM dependencies are resolved at session
startup; they must be cached for an offline run. The default suite skips this file.

### Mutation gate (research)

The research functions that decide access, money and evidence integrity have a mutation
gate: each mutant of those functions must make an offline test fail.

```bash
uv run --extra dev --extra research --with mutmut==3.3.1 python tools/mutation_gate.py
```

| Scope | Functions | Target |
|---|---|---|
| access | `api.authenticate`, `require_admin`, `require_reviewer`, `can_read_feedback`; `workspaces.owned`, `has_research_access`, `schedule_due`; source-policy redaction in `workspaces.load` | 95 % |
| money | `query.quote_query`, `per_unit`; `analytics.number`, `portfolio`, `compare_quotes`; COTAHIST `parse_record`, `stage`; table review `normalize`, `observation_period` | 95 % |
| evidence | `reference_review.reference_reviews`, `text_hash`; `dataset_bundle.bundle`; `dataset_replay.replay` | 95 % |
| other | `workspaces.evidence`, `validate`; `analytics.release_diff`, `prepare_dataset` | 85 % |

The command exits 1 when a scope is below target, and 2 when the mutmut run itself failed,
its metadata is missing, or a configured function produced no mutants. `-v` lists every mutant that was
not killed and each equivalent mutant with its reason; `--idle-tests` lists tests that touch
a gated function but kill no mutant. Equivalent mutants are either source-identical to the
original or listed, with the reason, in `EQUIVALENT` in `tools/mutation_gate.py`; mutant
numbers change when a function changes, so review that table after editing a gated function.

The gate runs the offline tests in `tests/test_research_access.py`,
`tests/test_research_money.py`, `tests/test_research_evidence.py` and the other research test
files. PostgreSQL tests are skipped during the run (the Delta writer they use does not survive
mutmut's per-mutant fork); the offline tests cover the gated logic directly, replacing the
database with recorded rows. `quote_query` is tested against a local Delta table; because
the Delta reader has the same fork limitation, the mutants of `quote_query` and `per_unit`
(listed in `FRESH_PROCESS`) are re-run one per new interpreter after the unmutated code
passes the same tests, and those results replace the forked ones. There, only a test failure
(pytest exit 1) counts as a kill; any other exit, or a mutant that times out twice, fails the
gate with exit 2, and each run's output is kept in `mutants/fresh-logs/`.
`tests/test_mutation_gate.py` checks these failure paths. The run uses half the cores at nice 10 and waits while the load
average exceeds the core count. Set `MUTATION_WORKERS` to change the worker count.

## Lint

```bash
ruff check .
```

Be aware: this currently reports a substantial backlog against the project's own rule
selection, so it is **not** yet a CI gate. If you are touching a file, leaving it cleaner than
you found it is welcome; a repo-wide reformat should be its own pull request.

## Adding a data source

The registry is the point of the design:

- A new **series** from a source that already has a handler is a one-entry change in
  `sources/registry.yml`.
- A new **kind** of source is one new handler.
- A new **fact** also needs an entry in `DAY_RULES_BY_FACT` (`ofl/ingestion/stored_days.py`): the columns that
  tell the instruments of a day apart, and the column without which a row is of no use.

A handler that asks for a whole history calls `land_bronze` with its default mode. If it asks for only some dates, it
passes them as `predicate`, or the older stored days would be reported as not sent.

A handler sends every request with `get` or `post` from `ofl.platform.http`, never with `requests` or
another library directly: that is where requests are counted, and `tests/test_counted_requests_only.py`
refuses anything else. If a run of the new source normally sends more than about five requests, or several
series share its site, give the host an entry under `request_limits` in `sources/registry.yml`:

- `per_run`: the most a run may send, counting retries, with the sum behind it in a comment;
- `normal_requests` and `handlers`: what a run sends when nothing fails and which handlers send it, for the
  total of a command that collects several series;
- `per_backfill_run`: only when the handler has a back-fill option. The handler then calls
  `http.allow_backfill()` when that option is set, and only then.

Add the site's answer to `_SourceSites` in `tests/test_request_limit.py`, which runs every active series
offline and checks it against its limits.

Counts in documentation must be derived from `load_registry()`, never hand-counted — the DAG
docstring and the README both state numbers that have to stay true.

## Pull requests

- Branch from `main`; never commit to it directly.
- [Conventional Commits](https://www.conventionalcommits.org/) — `feat:`, `fix:`, `docs:`,
  `chore:`, `test:`, `refactor:`.
- Explain **why** in the body. The diff already says what.
- One concern per PR.
- `pytest -q` green before opening.

## What not to commit

Nothing over 5 MB. No data, no `mlruns/`, no `.venv`, no notebook output blobs, no generated
HTML. No credentials, private hostnames or internal IP addresses — including in docs and in
committed notebook cell output.

As versões SemVer são criadas sozinhas a cada push em `main`; veja a seção "Versões" do README para forçar minor ou major.
