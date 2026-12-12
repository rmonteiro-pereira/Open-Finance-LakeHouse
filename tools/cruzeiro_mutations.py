"""Remove one Cruzeiro security guarantee at a time and require a failing public test.

Usage: OFL_CRUZEIRO_TEST_DATABASE_URL=... python tools/cruzeiro_mutations.py

Runs a baseline followed by curated Python and SQL mutations in disposable copies.
Only pytest exit 1 with a failed test counts as a kill. Collection errors, skips,
timeouts and other exits fail the gate. No source in the checkout is modified.
"""

import os
import resource
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
KEYS = "ofl/cruzeiro/keys.py"
DATABASE = "ofl/cruzeiro/db.py"
ACCOUNTS_SQL = "ofl/cruzeiro/migrations/001_accounts.sql"
KEYS_SQL = "ofl/cruzeiro/migrations/002_keys.sql"
KEY_TESTS = "tests/cruzeiro/test_keys.py::"
DB_TESTS = "tests/cruzeiro/test_database.py::"
TX_TESTS = "tests/cruzeiro/test_transactions.py::"

# Each removal has a public behavioural witness, including database-only constraints.
MUTATIONS = [
    (
        "secret entropy",
        KEYS,
        "secrets.token_urlsafe(32)",
        "secrets.token_urlsafe(24)",
        KEY_TESTS + "test_generation_requests_32_random_bytes_and_parses_canonical_form",
    ),
    (
        "public identifier size",
        KEYS,
        "range(12)",
        "range(11)",
        KEY_TESTS + "test_generation_requests_32_random_bytes_and_parses_canonical_form",
    ),
    (
        "subject uniqueness",
        ACCOUNTS_SQL,
        "keycloak_subject text NOT NULL UNIQUE",
        "keycloak_subject text NOT NULL",
        DB_TESTS + "test_keycloak_subject_unique_independent_of_primary_key",
    ),
    (
        "secret logging",
        KEYS,
        "    parsed = parse(credential.get_secret_value())",
        '    __import__("logging").warning(credential.get_secret_value())\n    parsed = parse(credential.get_secret_value())',
        KEY_TESTS + "test_secret_never_stored_or_logged",
    ),
    (
        "pepper minimum",
        "ofl/cruzeiro/config.py",
        "< MINIMUM_PEPPER_BYTES",
        "< 1",
        KEY_TESTS + "test_settings_fail_closed",
    ),
    (
        "pepper required",
        "ofl/cruzeiro/config.py",
        "key_pepper: SecretStr\n",
        'key_pepper: SecretStr = SecretStr("x" * 32)\n',
        KEY_TESTS + "test_settings_fail_closed",
    ),
    (
        "environment isolation",
        KEYS,
        "parsed.environment != settings.environment",
        "False",
        KEY_TESTS + "test_invalid_keys_indistinguishable_and_revocation_immediate",
    ),
    (
        "secret storage",
        KEYS,
        "hash_secret(parsed.secret, settings.key_pepper),\n                list",
        'base64.urlsafe_b64decode(parsed.secret.get_secret_value() + "="),\n                list',
        KEY_TESTS + "test_secret_never_stored_or_logged",
    ),
    (
        "server pepper",
        KEYS,
        "return hmac.digest(\n        pepper_bytes,",
        'return hmac.digest(\n        b"fixed",',
        KEY_TESTS + "test_hash_uses_raw_secret_and_constant_time_comparison",
    ),
    (
        "constant-time compare",
        KEYS,
        "hmac.compare_digest(expected, hash_secret(parsed.secret, settings.key_pepper))",
        "(expected == hash_secret(parsed.secret, settings.key_pepper))",
        KEY_TESTS + "test_hash_uses_raw_secret_and_constant_time_comparison",
    ),
    (
        "verify digest",
        KEYS,
        "if row is None or not matches:",
        "if row is None:",
        KEY_TESTS + "test_invalid_keys_indistinguishable_and_revocation_immediate",
    ),
    (
        "revocation visibility",
        KEYS,
        "AND k.revoked_at IS NULL ",
        "",
        KEY_TESTS + "test_invalid_keys_indistinguishable_and_revocation_immediate",
    ),
    (
        "expiry visibility",
        KEYS,
        "AND k.expires_at > clock_timestamp() ",
        "",
        KEY_TESTS + "test_suspension_and_expiry_immediate",
    ),
    (
        "suspension visibility",
        KEYS,
        "AND u.status = 'active'",
        "",
        KEY_TESTS + "test_suspension_and_expiry_immediate",
    ),
    (
        "active key limit",
        KEYS,
        "count >= MAX_ACTIVE_KEYS",
        "count > MAX_ACTIVE_KEYS",
        KEY_TESTS + "test_creation_limit_with_two_connections",
    ),
    (
        "owner lock",
        KEYS,
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        "SELECT hashtextextended(%s, 0)",
        TX_TESTS + "test_tenth_key_waits_for_uncommitted_creation",
    ),
    (
        "owner privilege",
        KEYS,
        'row[0] not in ("member", "owner")',
        "False",
        KEY_TESTS + "test_lifecycle_rejects_unavailable_owners_and_keys",
    ),
    (
        "rotation upper bound",
        KEYS,
        "overlap <= timedelta(days=7)",
        "overlap <= timedelta(days=8)",
        KEY_TESTS + "test_lifecycle_rejects_unavailable_owners_and_keys",
    ),
    (
        "rotation default",
        KEYS,
        "overlap: timedelta = timedelta(days=1)",
        "overlap: timedelta = timedelta(days=2)",
        KEY_TESTS + "test_rotation",
    ),
    ("zero overlap", KEYS, "if overlap == timedelta(0):", "if False:", KEY_TESTS + "test_rotation"),
    (
        "old key deadline",
        KEYS,
        "LEAST(expires_at, clock_timestamp() + %s)",
        "clock_timestamp() + %s",
        KEY_TESTS + "test_rotation_preserves_custom_limits_and_never_extends_old_lifetime",
    ),
    (
        "rotation scopes",
        KEYS,
        'scopes=previous["scopes"]',
        'scopes=("files:read",)',
        KEY_TESTS + "test_rotation",
    ),
    (
        "list owner isolation",
        KEYS,
        "FROM api_keys WHERE user_id = %s ORDER BY",
        "FROM api_keys WHERE %s IS NOT NULL ORDER BY",
        KEY_TESTS + "test_owner_isolation",
    ),
    (
        "rotate owner isolation",
        KEYS,
        "WHERE id = %s AND user_id = %s AND environment = %s",
        "WHERE id = %s AND %s IS NOT NULL AND environment = %s",
        KEY_TESTS + "test_owner_isolation",
    ),
    (
        "revoke owner isolation",
        KEYS,
        "WHERE id = %s AND (user_id = %s OR %s = 'owner') ",
        "WHERE id = %s AND (%s IS NOT NULL OR %s = 'owner') ",
        KEY_TESTS + "test_owner_isolation",
    ),
    (
        "audit mandatory",
        "ofl/cruzeiro/audit.py",
        "    connection.execute(\n",
        "    return\n    connection.execute(\n",
        KEY_TESTS + "test_audit_failure_rolls_back_change",
    ),
    (
        "audit update grant",
        DATABASE,
        "GRANT SELECT, INSERT ON audit_log",
        "GRANT SELECT, INSERT, UPDATE ON audit_log",
        DB_TESTS + "test_serving_role_privileges",
    ),
    (
        "audit delete grant",
        DATABASE,
        "GRANT SELECT, INSERT ON audit_log",
        "GRANT SELECT, INSERT, DELETE ON audit_log",
        DB_TESTS + "test_serving_role_privileges",
    ),
    (
        "schema create grant",
        DATABASE,
        "GRANT USAGE ON SCHEMA",
        "GRANT USAGE, CREATE ON SCHEMA",
        DB_TESTS + "test_serving_role_privileges",
    ),
    (
        "migration lock",
        DATABASE,
        'connection.execute("SELECT pg_advisory_xact_lock(736872916421)")',
        'connection.execute("SELECT 1")',
        TX_TESTS + "test_migration_waits_for_advisory_lock",
    ),
    (
        "rate increment",
        "ofl/cruzeiro/rates.py",
        "rate_windows.request_count + 1",
        "rate_windows.request_count",
        DB_TESTS + "test_concurrent_rate_count_loses_no_requests",
    ),
    (
        "rate decision",
        "ofl/cruzeiro/rates.py",
        "allowed=row[0] <= row[1]",
        "allowed=True",
        DB_TESTS + "test_concurrent_rate_count_loses_no_requests",
    ),
    (
        "invite role",
        ACCOUNTS_SQL,
        "CHECK (role IN ('reader', 'member'))",
        "CHECK (role IN ('reader', 'member', 'owner'))",
        DB_TESTS + "test_invite_role_and_required_expiry_at_database",
    ),
    (
        "invite expiry",
        ACCOUNTS_SQL,
        "expires_at timestamptz NOT NULL",
        "expires_at timestamptz",
        DB_TESTS + "test_invite_role_and_required_expiry_at_database",
    ),
    (
        "invite single use",
        ACCOUNTS_SQL,
        "IF OLD.used_at IS NOT NULL AND (NEW.used_at IS DISTINCT FROM OLD.used_at OR NEW.used_by IS DISTINCT FROM OLD.used_by) THEN",
        "IF false THEN",
        DB_TESTS + "test_invite_use_is_permanent",
    ),
    (
        "pending request uniqueness",
        ACCOUNTS_SQL,
        "CREATE UNIQUE INDEX one_pending_request",
        "CREATE INDEX one_pending_request",
        DB_TESTS + "test_pending_request_unique",
    ),
    (
        "key expiry mandatory",
        KEYS_SQL,
        "expires_at timestamptz NOT NULL CHECK (expires_at > created_at)",
        "expires_at timestamptz CHECK (expires_at > created_at)",
        DB_TESTS + "test_key_expiry_and_identifier_constraints",
    ),
    (
        "permanent revocation",
        KEYS_SQL,
        "IF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at THEN",
        "IF false THEN",
        DB_TESTS + "test_revocation_cannot_be_undone",
    ),
    (
        "scope boundary",
        KEYS,
        '"files:read"]\nKEY_PATTERN',
        '"files:read", "admin"]\nKEY_PATTERN',
        KEY_TESTS + "test_key_requests_reject_unbounded_lifetime_and_admin_scope",
    ),
    (
        "lifetime boundary",
        KEYS,
        "validity_days: Literal[90, 180, 365]",
        "validity_days: int",
        KEY_TESTS + "test_key_requests_reject_unbounded_lifetime_and_admin_scope",
    ),
]

BOUNDARY_TESTS = "tests/cruzeiro/test_boundaries.py::"
MUTATIONS.extend(
    [
        (
            "verification isolation",
            KEYS,
            "    _require_read_committed(connection)\n    parsed = parse(credential)",
            "    parsed = parse(credential)",
            BOUNDARY_TESTS + "test_verify_refuses_stale_repeatable_read_snapshot",
        ),
        (
            "key start time",
            KEYS,
            "AND k.created_at <= clock_timestamp() ",
            "",
            BOUNDARY_TESTS + "test_future_dated_key_does_not_verify",
        ),
        (
            "migration search path",
            DATABASE,
            "        _pin_schema(connection)\n",
            "",
            BOUNDARY_TESTS + "test_migrate_refuses_namesake_in_later_schema",
        ),
        (
            "member verification",
            KEYS,
            " AND u.role IN ('member', 'owner')",
            "",
            TX_TESTS + "test_committed_changes_visible_to_next_request",
        ),
        (
            "read committed required",
            KEYS,
            'cursor.fetchone()[0] != "read committed"',
            "False",
            BOUNDARY_TESTS + "test_lifecycle_refuses_repeatable_read_before_changes",
        ),
        (
            "owner revocation",
            KEYS,
            "OR %s = 'owner'",
            "OR %s = 'nobody'",
            BOUNDARY_TESTS + "test_owner_revokes_suspended_users_key_with_real_actor",
        ),
        (
            "revocation actor",
            KEYS,
            'actor_id=actor_id, action="key.revoke"',
            'actor_id=UUID(int=0), action="key.revoke"',
            BOUNDARY_TESTS + "test_owner_revokes_suspended_users_key_with_real_actor",
        ),
        (
            "rotation validity",
            KEYS,
            'validity_days=previous["validity_days"]',
            "validity_days=365",
            BOUNDARY_TESTS + "test_rotation_keeps_chosen_validity_in_overlap",
        ),
        (
            "finite key lifetime",
            KEYS_SQL,
            "isfinite(created_at) AND isfinite(expires_at) AND expires_at <= created_at + interval '365 days'",
            "true",
            BOUNDARY_TESTS + "test_database_rejects_unbounded_issuance",
        ),
        (
            "expiry cannot increase",
            KEYS_SQL,
            "IF NEW.expires_at > OLD.expires_at THEN",
            "IF false THEN",
            BOUNDARY_TESTS + "test_database_refuses_expiry_extension",
        ),
        (
            "key update columns",
            DATABASE,
            "GRANT SELECT, INSERT ON api_keys",
            "GRANT SELECT, INSERT, UPDATE ON api_keys",
            BOUNDARY_TESTS + "test_serving_columns_are_restricted",
        ),
        (
            "account read only",
            DATABASE,
            "GRANT SELECT ON users",
            "GRANT SELECT, INSERT, UPDATE ON users",
            BOUNDARY_TESTS + "test_serving_columns_are_restricted",
        ),
        (
            "admission privileges withheld",
            DATABASE,
            "GRANT SELECT ON users",
            "GRANT SELECT ON users, invites, access_requests",
            BOUNDARY_TESTS + "test_serving_columns_are_restricted",
        ),
        (
            "invite identity",
            ACCOUNTS_SQL,
            "IF (to_jsonb(NEW) - ARRAY['used_at', 'used_by', 'revoked_at'])",
            "IF false AND (to_jsonb(NEW) - ARRAY['used_at', 'used_by', 'revoked_at'])",
            BOUNDARY_TESTS + "test_invite_identity_and_transitions_are_permanent",
        ),
        (
            "invite revocation",
            ACCOUNTS_SQL,
            "IF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at THEN",
            "IF false THEN",
            BOUNDARY_TESTS + "test_invite_identity_and_transitions_are_permanent",
        ),
        (
            "invite eligibility",
            ACCOUNTS_SQL,
            "AND (NEW.revoked_at IS NOT NULL OR OLD.expires_at <= clock_timestamp())",
            "AND false",
            BOUNDARY_TESTS + "test_unavailable_invite_cannot_be_used",
        ),
        (
            "audit target format",
            KEYS_SQL,
            "target_id ~ '^[a-zA-Z0-9]{12}$' OR target_id ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'",
            "true",
            BOUNDARY_TESTS + "test_database_rejects_secret_audit_target",
        ),
        (
            "migration destination",
            DATABASE,
            'tables and "cruzeiro_migrations" not in tables',
            "False",
            BOUNDARY_TESTS + "test_migrate_refuses_untracked_nonempty_schema",
        ),
        (
            "migration prefix",
            DATABASE,
            "applied != expected[: len(applied)]",
            "False",
            BOUNDARY_TESTS + "test_migrate_refuses_divergent_inventory",
        ),
    ]
)

MUTATIONS.extend(
    [
        (
            "independent fixture passwords",
            "tests/cruzeiro/conftest.py",
            "serving_password = secrets.token_urlsafe(32)",
            "serving_password = migration_password",
            BOUNDARY_TESTS + "test_fixture_roles_have_independent_passwords",
        ),
        (
            "numeric migration order",
            DATABASE,
            "key=lambda item: item[0]",
            "key=lambda item: item[1].name",
            BOUNDARY_TESTS + "test_migrate_applies_suffix_in_numeric_order",
        ),
        (
            "scoped table privileges",
            DATABASE,
            'sql.SQL("REVOKE ALL ON {} FROM PUBLIC, {}").format(sql.Identifier(table), role)',
            'sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, {}").format(role)',
            BOUNDARY_TESTS + "test_migrate_preserves_unrelated_privileges",
        ),
        (
            "scoped function privileges",
            DATABASE,
            'sql.SQL("REVOKE EXECUTE ON FUNCTION {}() FROM PUBLIC, {}").format(\n                sql.Identifier(function), role\n            )',
            'sql.SQL("REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC, {}").format(role)',
            BOUNDARY_TESTS + "test_migrate_preserves_unrelated_privileges",
        ),
    ]
)


SNAPSHOT = "ofl/cruzeiro/snapshot.py"
SNAPSHOT_TESTS = "tests/cruzeiro/test_snapshot.py::"
MUTATIONS.extend(
    [
        (
            "snapshot open table licence",
            SNAPSHOT,
            'descriptor.redistribution != "open" and descriptor.download',
            "False",
            SNAPSHOT_TESTS + "test_derived_download_refused_without_fetch",
        ),
        (
            "snapshot open series licence",
            SNAPSHOT,
            'for key, item in series.items() if item.redistribution == "open"',
            "for key, item in series.items()",
            SNAPSHOT_TESTS + "test_non_open_catalog_observations_refused",
        ),
        (
            "snapshot identities kept encoded",
            SNAPSHOT,
            'pa.BufferReader(payload), read_dictionary=["series_id"]',
            "pa.BufferReader(payload)",
            "tests/cruzeiro/test_snapshot_limits.py::test_repeated_long_identity_is_refused_without_expanding_it",
        ),
        (
            "snapshot calendar bounds",
            SNAPSHOT,
            "if dates[0] < earliest or dates[-1] > latest:",
            "if False:",
            "tests/cruzeiro/test_snapshot_limits.py::test_dates_outside_the_calendar_are_refused",
        ),
        (
            "snapshot checksum",
            SNAPSHOT,
            "hashlib.sha256(payload).hexdigest() != descriptor.sha256",
            "False",
            SNAPSHOT_TESTS + "test_corrupted_file_keeps_old_version",
        ),
        (
            "snapshot row count",
            SNAPSHOT,
            "metadata.num_rows != descriptor.rows",
            "False",
            SNAPSHOT_TESTS + "test_wrong_count_keeps_old_version",
        ),
        (
            "snapshot column types",
            SNAPSHOT,
            "list(zip(columns, types, strict=True)) != expected",
            "False",
            SNAPSHOT_TESTS + "test_wrong_columns_keeps_old_version",
        ),
        (
            "snapshot release confinement",
            "ofl/cruzeiro/snapshot_contract.py",
            "not path.startswith(prefix)",
            "False",
            SNAPSHOT_TESTS + "test_path_escape_keeps_old_version",
        ),
        (
            "snapshot path components",
            "ofl/cruzeiro/snapshot_contract.py",
            'any(part in {"", ".", ".."} for part in path.split("/"))',
            "False",
            SNAPSHOT_TESTS + "test_path_escape_keeps_old_version",
        ),
        (
            "snapshot streaming byte limit",
            "ofl/cruzeiro/snapshot_http.py",
            "len(payload) + len(chunk) > maximum",
            "False",
            SNAPSHOT_TESTS + "test_oversized_body_refused",
        ),
        (
            "snapshot declared file limit",
            SNAPSHOT,
            "sum(descriptor.bytes for descriptor in descriptors) > FILE_BYTES",
            "False",
            "tests/cruzeiro/test_snapshot_limits.py::test_cumulative_file_budget_precedes_all_file_downloads",
        ),
    ]
)


API_TESTS = "tests/cruzeiro/test_api.py::"
HTTP_FAILURE_TESTS = "tests/cruzeiro/test_api_failures.py::"
MUTATIONS.extend(
    [
        (
            "HTTP query credentials",
            "ofl/cruzeiro/auth.py",
            'credential = ""',
            'credential = request.query_params.get("api_key", "")',
            API_TESTS + "test_authentication_uniform_and_immediate",
        ),
        (
            "HTTP mandatory verification",
            "ofl/cruzeiro/auth.py",
            "if verified is None:",
            "if False:",
            API_TESTS + "test_authentication_uniform_and_immediate",
        ),
        (
            "HTTP persisted daily counts",
            "ofl/cruzeiro/auth.py",
            'kinds = ["minute", "day"]',
            'kinds = ["minute"]',
            API_TESTS + "test_scope_counting_conditional_and_files",
        ),
        (
            "HTTP file counts",
            "ofl/cruzeiro/auth.py",
            'kinds.append("files_hour")',
            "pass",
            API_TESTS + "test_scope_counting_conditional_and_files",
        ),
        (
            "HTTP routed path for limits",
            "ofl/cruzeiro/auth.py",
            'request.scope["path"]',
            "request.url.path",
            HTTP_FAILURE_TESTS + "test_host_header_cannot_hide_a_file_request_from_its_limit",
        ),
        (
            "HTTP junk key refusal before the pool",
            "ofl/cruzeiro/auth.py",
            "if parse(credential) is None:",
            "if False:",
            HTTP_FAILURE_TESTS + "test_malformed_keys_never_wait_for_the_database",
        ),
        (
            "HTTP quota decision",
            "ofl/cruzeiro/auth.py",
            "if not count.allowed",
            "if False",
            API_TESTS + "test_concurrent_instances_count_every_request",
        ),
        (
            "HTTP scope enforcement",
            "ofl/cruzeiro/api.py",
            "if scope and scope not in request.state.verified.key.scopes:",
            "if False:",
            API_TESTS + "test_scope_counting_conditional_and_files",
        ),
        (
            "HTTP private catalog",
            "ofl/cruzeiro/api.py",
            'if item.redistribution != "private"',
            "if True",
            API_TESTS + "test_catalog_scope_and_restrictions",
        ),
        (
            "HTTP private lookup",
            "ofl/cruzeiro/api.py",
            'metadata is None or metadata.redistribution == "private"',
            "metadata is None",
            API_TESTS + "test_catalog_scope_and_restrictions",
        ),
        (
            "HTTP derived observations",
            "ofl/cruzeiro/api.py",
            'if metadata.redistribution != "open":',
            "if False:",
            API_TESTS + "test_catalog_scope_and_restrictions",
        ),
        (
            "HTTP cursor signature",
            "ofl/cruzeiro/pagination.py",
            "if not hmac.compare_digest(signature, raw[:32]):",
            "if False:",
            API_TESTS + "test_cursors_pin_query_and_snapshot",
        ),
        (
            "HTTP cursor query binding",
            "ofl/cruzeiro/pagination.py",
            "if cursor.model_dump(exclude=query) != expected.model_dump(exclude=query):",
            "if False:",
            API_TESTS + "test_cursors_pin_query_and_snapshot",
        ),
        (
            "HTTP cursor snapshot binding",
            "ofl/cruzeiro/pagination.py",
            "if cursor.snapshot != expected.snapshot:",
            "if False:",
            API_TESTS + "test_cursors_pin_query_and_snapshot",
        ),
        (
            "HTTP page maximum",
            "ofl/cruzeiro/api.py",
            "Query(ge=1, le=10000)",
            "Query(ge=1, le=10001)",
            API_TESTS + "test_exact_values_dates_and_formats",
        ),
        (
            "HTTP page default",
            "ofl/cruzeiro/api.py",
            "Query(ge=1, le=10000)] = 1000",
            "Query(ge=1, le=10000)] = 999",
            HTTP_FAILURE_TESTS + "test_default_and_maximum_page_sizes",
        ),
        (
            "HTTP conditional response",
            "ofl/cruzeiro/representations.py",
            'if etag in matches or "*" in matches:',
            "if False:",
            API_TESTS + "test_scope_counting_conditional_and_files",
        ),
        (
            "HTTP null values",
            "ofl/cruzeiro/representations.py",
            "json.dumps(row.value, allow_nan=False)",
            "json.dumps(row.value or 0, allow_nan=False)",
            API_TESTS + "test_exact_values_dates_and_formats",
        ),
        (
            "HTTP exact decimals",
            "ofl/cruzeiro/representations.py",
            "str(row.value)",
            "str(float(row.value))",
            HTTP_FAILURE_TESTS + "test_exact_decimal_representation_and_etag_variation",
        ),
    ]
)


MUTATIONS.extend(
    [
        (
            "table input licences",
            SNAPSHOT,
            'key not in series or series[key].redistribution != "open"\n                for key in descriptor.inputs',
            "False for key in descriptor.inputs",
            "tests/cruzeiro/test_snapshot_limits.py::test_table_inputs_require_open_catalog_series",
        ),
        (
            "table inputs nonempty",
            SNAPSHOT,
            "not descriptor.inputs or any(",
            "False or any(",
            "tests/cruzeiro/test_snapshot_limits.py::test_table_inputs_require_open_catalog_series",
        ),
        (
            "footer uncompressed budget",
            SNAPSHOT,
            "uncompressed > MAX_UNCOMPRESSED_BYTES",
            "False",
            "tests/cruzeiro/test_snapshot_limits.py::test_footer_rejected_before_decoding[uncompressed]",
        ),
        (
            "footer observation row budget",
            SNAPSHOT,
            "observations and metadata.num_rows > MAX_OBSERVATION_ROWS",
            "False",
            "tests/cruzeiro/test_snapshot_limits.py::test_footer_rejected_before_decoding[observation_limit]",
        ),
        (
            "cursor release content binding",
            "ofl/cruzeiro/api.py",
            "snapshot=version.fingerprint",
            "snapshot=version.run_id",
            "tests/cruzeiro/test_api_release.py::test_same_run_id_changed_content_invalidates_cursor",
        ),
        (
            "exact file route accounting",
            "ofl/cruzeiro/auth.py",
            're.fullmatch(\n                    r"/api/v1/tables/[^/]+/file", request.scope["path"]\n                )',
            'request.scope["path"].endswith("/file")',
            "tests/cruzeiro/test_api_release.py::test_only_exact_get_table_file_route_counts_files",
        ),
        (
            "file GET accounting",
            "ofl/cruzeiro/auth.py",
            'request.method == "GET"',
            "True",
            "tests/cruzeiro/test_api_release.py::test_only_exact_get_table_file_route_counts_files",
        ),
    ]
)


def _limits() -> None:
    os.nice(19)
    if hasattr(os, "sched_getaffinity"):
        available = sorted(os.sched_getaffinity(0))
        os.sched_setaffinity(0, available[:2])
    maximum_bytes = 2 * 1024**3
    resource.setrlimit(resource.RLIMIT_AS, (maximum_bytes, maximum_bytes))


def _run(directory: Path, test: str, *, timeout: int = 60) -> subprocess.CompletedProcess:
    environment = os.environ | {
        "PYTHONPATH": str(directory),
        "PYTHONDONTWRITEBYTECODE": "1",
        "MALLOC_ARENA_MAX": "2",
        "OPENBLAS_NUM_THREADS": "1",
        "OMP_NUM_THREADS": "1",
    }
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "--tb=short", test],
        cwd=directory,
        env=environment,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def _copy_sources(destination: Path) -> None:
    shutil.copytree(ROOT / "sources", destination / "sources")
    shutil.copytree(ROOT / "ofl", destination / "ofl", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(
        ROOT / "tests/cruzeiro",
        destination / "tests/cruzeiro",
        ignore=shutil.ignore_patterns("__pycache__"),
    )


def main() -> int:
    """Exit successfully only when every security removal makes a real test fail."""
    if not os.environ.get("OFL_CRUZEIRO_TEST_DATABASE_URL"):
        print("OFL_CRUZEIRO_TEST_DATABASE_URL is required; mutation proof cannot be skipped")
        return 2
    _limits()
    with tempfile.TemporaryDirectory(prefix="cruzeiro-mutations-") as temporary:
        directory = Path(temporary)
        _copy_sources(directory)
        baseline = _run(directory, "tests/cruzeiro", timeout=180)
        if baseline.returncode != 0 or " passed" not in baseline.stdout:
            print("Baseline failed; no mutations run")
            print(baseline.stdout)
            return 2
        print("Baseline:", baseline.stdout.strip().splitlines()[-1], flush=True)
        killed = 0
        for name, filename, original, replacement, test in MUTATIONS:
            source = (ROOT / filename).read_text()
            if original not in source:
                raise ValueError("mutation no longer matches its source: " + name)
            target = directory / filename
            target.write_text(source.replace(original, replacement, 1))
            try:
                result = _run(directory, test)
            finally:
                target.write_text(source)
            is_killed = (
                result.returncode == 1
                and " failed" in result.stdout
                and "ERROR collecting" not in result.stdout
            )
            killed += is_killed
            print(f"{'KILLED' if is_killed else 'FAILED GATE'}: {name}", flush=True)
            if not is_killed:
                print(result.stdout)
                print(result.stderr)
        print(f"Security removals killed: {killed}/{len(MUTATIONS)}")
        return 0 if killed == len(MUTATIONS) else 1


if __name__ == "__main__":
    raise SystemExit(main())
