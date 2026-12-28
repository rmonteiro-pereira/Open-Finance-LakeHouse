"""Remove one Cruzeiro security guarantee at a time and require a failing public test.

Usage: OFL_CRUZEIRO_TEST_DATABASE_URL=... python tools/cruzeiro_mutations.py [--match TEXT]

Runs a baseline followed by curated Python and SQL mutations in disposable copies.
With --match, the baseline covers the selected mutations' test files.
Only pytest exit 1 with a failed test counts as a kill. Collection errors, skips,
timeouts and other exits fail the gate. No source in the checkout is modified.
"""

import argparse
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
ADMISSION_SQL = "ofl/cruzeiro/migrations/003_admission.sql"
KEY_TESTS = "tests/cruzeiro/test_keys.py::"
DB_TESTS = "tests/cruzeiro/test_database.py::"
TX_TESTS = "tests/cruzeiro/test_transactions.py::"

# Each removal has a public behavioural witness, including database-only constraints.
MUTATIONS = [
    (
        "licence claimed without a declaration",
        "ofl/attribution.py",
        "if series_key in LICENSED_CENTRAL_BANK_SERIES:",
        "if True:",
        "tests/cruzeiro/test_attribution.py::test_a_series_without_a_declared_licence_never_claims_one",
    ),
    (
        "licence missing from observations",
        "ofl/cruzeiro/representations.py",
        "attribution.model_dump_json()",
        "'null'",
        "tests/cruzeiro/test_attribution.py::test_series_answers_carry_their_source_licence",
    ),
    (
        "licence condition missing for assistants",
        "ofl/cruzeiro/mcp.py",
        'Server("Cruzeiro", instructions=INSTRUCTIONS)',
        'Server("Cruzeiro", instructions="")',
        "tests/cruzeiro/test_mcp.py::test_assistants_are_told_the_licence_condition",
    ),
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
        "owner serialization",
        KEYS,
        'cursor.execute("SELECT pg_advisory_xact_lock(736872916422)")\n        cursor.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (str(user_id),))',
        'cursor.execute("SELECT hashtextextended(%s, 0)", (str(user_id),))',
        TX_TESTS + "test_tenth_key_waits_for_uncommitted_creation",
    ),
    (
        "owner status",
        KEYS,
        'row[1] != "active"',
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
        "invite expiry",
        ACCOUNTS_SQL,
        "expires_at timestamptz NOT NULL",
        "expires_at timestamptz",
        DB_TESTS + "test_invite_required_expiry_at_database",
    ),
    (
        "invite single use",
        ADMISSION_SQL,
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
        ADMISSION_SQL,
        "IF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at THEN\n"
        "        RAISE EXCEPTION 'key revocation is permanent'",
        "IF false THEN\n        RAISE EXCEPTION 'key revocation is permanent'",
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
            "    require_read_committed(connection)\n    parsed = parse(credential)",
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
            "pending verification",
            KEYS,
            "AND u.status = 'active'",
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
            ADMISSION_SQL,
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
            "admission column grants",
            DATABASE,
            'sql.SQL("GRANT UPDATE ({}) ON {} TO {}")',
            'sql.SQL("GRANT UPDATE ON {1} TO {2}")',
            "tests/cruzeiro/test_admission_database.py::test_admission_serving_columns_are_limited",
        ),
        (
            "invite identity",
            ADMISSION_SQL,
            "IF (to_jsonb(NEW) - ARRAY['used_at', 'used_by', 'revoked_at', 'email'])",
            "IF false AND (to_jsonb(NEW) - ARRAY['used_at', 'used_by', 'revoked_at', 'email'])",
            BOUNDARY_TESTS + "test_invite_identity_and_transitions_are_permanent",
        ),
        (
            "invite revocation",
            ADMISSION_SQL,
            "IF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at THEN",
            "IF false THEN",
            BOUNDARY_TESTS + "test_invite_identity_and_transitions_are_permanent",
        ),
        (
            "invite eligibility",
            ADMISSION_SQL,
            "AND (NEW.revoked_at IS NOT NULL OR OLD.expires_at <= clock_timestamp() OR NEW.email IS DISTINCT FROM OLD.email)",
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
            'kinds: list[WindowKind] = ["minute", "day"]',
            'kinds: list[WindowKind] = ["minute"]',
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
            # Starlette 1 no longer lets the Host header into url.path, so this reads the path as the old one did.
            '"/" + (request.headers["host"] + request.scope["path"]).partition("/")[2].partition("?")[0]',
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
            "ofl/cruzeiro/queries.py",
            "if scope and scope not in request.state.verified.key.scopes:",
            "if False:",
            API_TESTS + "test_scope_counting_conditional_and_files",
        ),
        (
            "HTTP private catalog",
            "ofl/cruzeiro/queries.py",
            "if visible_series(item)",
            "if True",
            API_TESTS + "test_catalog_scope_and_restrictions",
        ),
        (
            "HTTP private lookup",
            "ofl/cruzeiro/queries.py",
            "if not visible_series(metadata):",
            "if metadata is None:",
            API_TESTS + "test_catalog_scope_and_restrictions",
        ),
        (
            "HTTP derived observations",
            "ofl/cruzeiro/queries.py",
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
            '"null" if row.value is None else row.value',
            "row.value or 0",
            API_TESTS + "test_exact_values_dates_and_formats",
        ),
        (
            "HTTP exact decimals",
            "ofl/cruzeiro/representations.py",
            "is None else row.value}",
            "is None else float(row.value)}",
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
            "ofl/cruzeiro/queries.py",
            "snapshot=version.fingerprint",
            "snapshot=version.run_id",
            "tests/cruzeiro/test_api_release.py::test_same_run_id_changed_content_invalidates_cursor",
        ),
        (
            "exact file route accounting",
            "ofl/cruzeiro/auth.py",
            're.fullmatch(r"/api/v1/tables/[^/]+/file", path)',
            'path.endswith("/file")',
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


MUTATIONS.extend(
    [
        (
            "token signature",
            "ofl/cruzeiro/identity.py",
            'options={"require": ["exp", "iat", "sub"]}',
            'options={"require": ["exp", "iat", "sub"], "verify_signature": False}',
            "tests/cruzeiro/test_identity.py::test_algorithm_confusion_and_forgery_refused[forged]",
        ),
        (
            "token issuer",
            "ofl/cruzeiro/identity.py",
            "issuer=self.issuer,",
            "issuer=None,",
            "tests/cruzeiro/test_identity.py::test_invalid_claims_refused",
        ),
        (
            "token audience",
            "ofl/cruzeiro/identity.py",
            'options={"require": ["exp", "iat", "sub"]}',
            'options={"require": ["exp", "iat", "sub"], "verify_aud": False}',
            "tests/cruzeiro/test_identity.py::test_invalid_claims_refused",
        ),
        (
            "token expiry",
            "ofl/cruzeiro/identity.py",
            'options={"require": ["exp", "iat", "sub"]}',
            'options={"require": ["exp", "iat", "sub"], "verify_exp": False}',
            "tests/cruzeiro/test_identity.py::test_invalid_claims_refused",
        ),
        (
            "token issued at",
            "ofl/cruzeiro/identity.py",
            'options={"require": ["exp", "iat", "sub"]}',
            'options={"require": ["exp", "iat", "sub"], "verify_iat": False}',
            "tests/cruzeiro/test_identity.py::test_invalid_claims_refused",
        ),
        (
            "token required claims",
            "ofl/cruzeiro/identity.py",
            '["exp", "iat", "sub"]',
            '["sub"]',
            "tests/cruzeiro/test_identity.py::test_invalid_claims_refused",
        ),
        (
            "token leeway",
            "ofl/cruzeiro/identity.py",
            "leeway=30,",
            "leeway=0,",
            "tests/cruzeiro/test_identity.py::test_verified_identity_only_and_leeway",
        ),
        (
            "signing key use",
            "ofl/cruzeiro/identity.py",
            'key.get("use") == "sig"',
            "True",
            "tests/cruzeiro/test_identity.py::test_only_signature_keys_accepted",
        ),
        (
            "unknown key refresh throttle",
            "ofl/cruzeiro/identity.py",
            ">= UNKNOWN_KEY_REFRESH_SECONDS",
            ">= 0",
            "tests/cruzeiro/test_identity.py::test_unknown_key_refresh_throttled_and_rotation",
        ),
        (
            "JWKS redirects",
            "ofl/cruzeiro/identity.py",
            "response.status != HTTPStatus.OK",
            "response.status not in {HTTPStatus.OK, HTTPStatus.FOUND}",
            "tests/cruzeiro/test_identity.py::test_key_fetch_failure_is_distinct_and_throttled[redirect]",
        ),
        (
            "JWKS size",
            "ofl/cruzeiro/identity.py",
            "MAX_JWKS_BYTES = 1024 * 1024",
            "MAX_JWKS_BYTES = 2 * 1024 * 1024",
            "tests/cruzeiro/test_identity.py::test_key_fetch_failure_is_distinct_and_throttled[streamed]",
        ),
        (
            "verified realm owner role",
            "ofl/cruzeiro/identity.py",
            'return "cruzeiro-owner" in roles',
            "return bool(roles)",
            "tests/cruzeiro/test_configured_owner.py::test_only_exact_verified_realm_role_grants_owner",
        ),
        (
            "realm role claim shape",
            "ofl/cruzeiro/identity.py",
            "any(not isinstance(role, str) for role in roles)",
            "False",
            "tests/cruzeiro/test_configured_owner.py::test_only_exact_verified_realm_role_grants_owner",
        ),
        (
            "new owner grant audit",
            "ofl/cruzeiro/accounts.py",
            'action = "account.owner_granted" if identity.owner else "account.create"',
            'action = "account.create"',
            "tests/cruzeiro/test_configured_owner.py::test_two_configured_owners_on_first_request",
        ),
        (
            "existing owner promotion",
            "ofl/cruzeiro/accounts.py",
            "if grant_owner:",
            "if False:",
            "tests/cruzeiro/test_configured_owner.py::test_owner_role_promotes_existing_account",
        ),
        (
            "owner grant audit",
            "ofl/cruzeiro/accounts.py",
            'action = "account.owner_granted" if grant_owner else "account.refresh"',
            'action = "account.refresh"',
            "tests/cruzeiro/test_configured_owner.py::test_owner_role_promotes_existing_account",
        ),
        (
            "verified email",
            "ofl/cruzeiro/accounts.py",
            "or not identity.email_verified",
            "or False",
            "tests/cruzeiro/test_admission.py::test_access_request_validation_and_account_eligibility",
        ),
        (
            "identity account binding",
            "ofl/cruzeiro/accounts.py",
            "account.keycloak_subject != identity.subject",
            "False",
            "tests/cruzeiro/test_admission.py::test_access_request_validation_and_account_eligibility",
        ),
        (
            "suspended applicant",
            "ofl/cruzeiro/accounts.py",
            '{"suspended", "deleted"}',
            '{"deleted"}',
            "tests/cruzeiro/test_admission.py::test_access_request_validation_and_account_eligibility",
        ),
        (
            "active applicant",
            "ofl/cruzeiro/admission.py",
            'account.status == "active"',
            "False",
            "tests/cruzeiro/test_admission.py::test_access_request_validation_and_account_eligibility",
        ),
        (
            "request reason bound",
            "ofl/cruzeiro/admission.py",
            "max_length=1000",
            "max_length=1001",
            "tests/cruzeiro/test_admission.py::test_access_request_validation_and_account_eligibility",
        ),
        (
            "refusal cooldown",
            "ofl/cruzeiro/admission.py",
            "interval '30 days'",
            "interval '0 days'",
            "tests/cruzeiro/test_admission.py::test_pending_request_race_and_refusal_cooldown",
        ),
        (
            "request conflict",
            "ofl/cruzeiro/admission.py",
            'previous_status != "pending"',
            "False",
            "tests/cruzeiro/test_admission.py::test_concurrent_opposite_decisions_are_once",
        ),
        (
            "database decision once",
            "ofl/cruzeiro/migrations/003_admission.sql",
            "IF OLD.status <> 'pending'",
            "IF false",
            "tests/cruzeiro/test_admission_database.py::test_database_decision_cannot_be_reversed",
        ),
        (
            "invite entropy",
            "ofl/cruzeiro/invites.py",
            "secrets.token_urlsafe(32)",
            "secrets.token_urlsafe(24)",
            "tests/cruzeiro/test_invites.py::test_invite_entropy_domain_and_verified_email",
        ),
        (
            "invite HMAC domain",
            "ofl/cruzeiro/invites.py",
            'b"cruzeiro:invite:v1\\x00"',
            'b""',
            "tests/cruzeiro/test_invites.py::test_invite_entropy_domain_and_verified_email",
        ),
        (
            "invite bound email",
            "ofl/cruzeiro/invites.py",
            'if not row["addressed"]:',
            "if False:",
            "tests/cruzeiro/test_invites.py::test_invite_single_use_binding_and_pending_closure",
        ),
        (
            "invite single use service",
            "ofl/cruzeiro/invites.py",
            "AND used_at IS NULL AND revoked_at IS NULL AND expires_at > clock_timestamp()",
            "AND revoked_at IS NULL AND expires_at > clock_timestamp()",
            "tests/cruzeiro/test_invites.py::test_invites_uniform_unavailability_and_no_demotion",
        ),
        (
            "invite revocation",
            ("ofl/cruzeiro/invites.py", ADMISSION_SQL),
            (
                "AND revoked_at IS NULL AND expires_at > clock_timestamp()",
                "NEW.revoked_at IS NOT NULL OR OLD.expires_at <= clock_timestamp()",
            ),
            ("AND expires_at > clock_timestamp()", "OLD.expires_at <= clock_timestamp()"),
            "tests/cruzeiro/test_invites.py::test_invites_uniform_unavailability_and_no_demotion",
        ),
        (
            "invite activation",
            "ofl/cruzeiro/invites.py",
            "UPDATE users SET status = 'active'",
            "UPDATE users SET status = 'pending'",
            "tests/cruzeiro/test_members.py::test_admission_activates_members_and_rejects_role",
        ),
        (
            "approval activation",
            "ofl/cruzeiro/admission.py",
            "UPDATE users SET status = 'active'",
            "UPDATE users SET status = 'pending'",
            "tests/cruzeiro/test_members.py::test_admission_activates_members_and_rejects_role",
        ),
        (
            "member role constraint",
            "ofl/cruzeiro/migrations/004_members.sql",
            "CHECK (role IN ('member', 'owner'))",
            "CHECK (role IN ('reader', 'member', 'owner'))",
            "tests/cruzeiro/test_members.py::test_historical_invite_and_deleted_guard",
        ),
        (
            "deleted guard restored",
            "ofl/cruzeiro/migrations/004_members.sql",
            "ALTER TABLE users ENABLE TRIGGER account_integrity;",
            "",
            "tests/cruzeiro/test_members.py::test_historical_invite_and_deleted_guard",
        ),
        (
            "invite pending closure",
            "ofl/cruzeiro/invites.py",
            "AND status = 'pending'",
            "AND status = 'refused'",
            "tests/cruzeiro/test_invites.py::test_invite_single_use_binding_and_pending_closure",
        ),
        (
            "invite expiry error normalization",
            "ofl/cruzeiro/invites.py",
            'raise InviteUnavailable("invite unavailable") from exc',
            "raise",
            "tests/cruzeiro/test_invite_expiry.py::test_expiry_between_lookup_and_update_is_uniform",
        ),
        (
            "acting owner authorization",
            "ofl/cruzeiro/accounts.py",
            'actor.role != "owner" or actor.status != "active"',
            "False",
            "tests/cruzeiro/test_admission.py::test_actor_authorization_rechecked",
        ),
        (
            "last active owner",
            "ofl/cruzeiro/migrations/003_admission.sql",
            "IF NOT EXISTS (SELECT 1 FROM users WHERE role = 'owner' AND status = 'active' AND id <> OLD.id)",
            "IF false",
            "tests/cruzeiro/test_admission_database.py::test_database_last_owner_backstop",
        ),
        (
            "database owner serialization",
            "ofl/cruzeiro/migrations/003_admission.sql",
            "PERFORM pg_advisory_xact_lock(736872916422);",
            "NULL;",
            "tests/cruzeiro/test_admission_concurrency.py::test_direct_owner_changes_wait_before_reading_other_owners",
        ),
        (
            "key admission lock order",
            "ofl/cruzeiro/keys.py",
            'cursor.execute("SELECT pg_advisory_xact_lock(736872916422)")',
            "pass",
            "tests/cruzeiro/test_admission_concurrency.py::test_key_then_account_uses_one_lock_order",
        ),
        (
            "deleted is final",
            "ofl/cruzeiro/migrations/003_admission.sql",
            "IF OLD.status = 'deleted'",
            "IF false",
            "tests/cruzeiro/test_admission_database.py::test_database_deleted_is_final_and_requires_erasure",
        ),
        (
            "deleted email erased",
            "ofl/cruzeiro/migrations/003_admission.sql",
            "CHECK (status <> 'deleted' OR (email = '' AND name = ''))",
            "CHECK (true)",
            "tests/cruzeiro/test_admission_database.py::test_database_deleted_is_final_and_requires_erasure",
        ),
        (
            "deleted subject anonymized",
            "ofl/cruzeiro/accounts.py",
            "(str(uuid4()), user_id)",
            '("applicant", user_id)',
            "tests/cruzeiro/test_admission.py::test_suspension_and_erasure_stop_keys_and_allow_new_identity",
        ),
        (
            "deleted keys revoked",
            "ofl/cruzeiro/accounts.py",
            "revoked_at = coalesce(revoked_at, clock_timestamp()) WHERE user_id = %s",
            "revoked_at = revoked_at WHERE user_id = %s",
            "tests/cruzeiro/test_admission.py::test_suspension_and_erasure_stop_keys_and_allow_new_identity",
        ),
        (
            "deleted reasons erased",
            "ofl/cruzeiro/accounts.py",
            "SET reason = '' WHERE user_id = %s",
            "SET reason = reason WHERE user_id = %s",
            "tests/cruzeiro/test_admission.py::test_suspension_and_erasure_stop_keys_and_allow_new_identity",
        ),
        (
            "admission audit",
            "ofl/cruzeiro/accounts.py",
            "write_event(\n        connection,",
            "return\n    write_event(\n        connection,",
            "tests/cruzeiro/test_admission_audit.py::test_audit_failure_undoes_admission",
        ),
    ]
)


MUTATIONS.extend(
    [
        (
            "access token kind",
            "ofl/cruzeiro/identity.py",
            'claims.get("typ") != "Bearer"',
            "False",
            "tests/cruzeiro/test_identity.py::test_access_token_kind_and_client_before_signin",
        ),
        (
            "access token client",
            "ofl/cruzeiro/identity.py",
            'claims.get("azp") != "cruzeiro"',
            "False",
            "tests/cruzeiro/test_identity.py::test_access_token_kind_and_client_before_signin",
        ),
        (
            "signing key age",
            "ofl/cruzeiro/identity.py",
            "KEY_MAX_AGE_SECONDS = 3600",
            "KEY_MAX_AGE_SECONDS = 7200",
            "tests/cruzeiro/test_identity.py::test_stale_keys_refresh_and_fail_closed_before_signin",
        ),
        (
            "signin no lock",
            "ofl/cruzeiro/accounts.py",
            'and not (identity.owner and (account.role != "owner" or account.status != "active"))',
            "and False",
            "tests/cruzeiro/test_owner_operations.py::test_unchanged_signin_has_no_lock_write_or_audit",
        ),
        (
            "admitted changes only",
            "ofl/cruzeiro/accounts.py",
            'if account.status not in {"active", "suspended"}:',
            'if account.status == "deleted":',
            "tests/cruzeiro/test_owner_operations.py::test_changes_require_admission_and_unchanged_is_noop",
        ),
        (
            "account unchanged no-op",
            "ofl/cruzeiro/accounts.py",
            "if account.role == role and account.status == status:",
            "if False:",
            "tests/cruzeiro/test_owner_operations.py::test_changes_require_admission_and_unchanged_is_noop",
        ),
        (
            "invite current creator",
            "ofl/cruzeiro/invites.py",
            'if creator.role != "owner" or creator.status != "active":',
            "if False:",
            "tests/cruzeiro/test_owner_operations.py::test_invite_creator_must_remain_active_owner",
        ),
        (
            "trim admission reason",
            "ofl/cruzeiro/admission.py",
            "str_strip_whitespace=True",
            "str_strip_whitespace=False",
            "tests/cruzeiro/test_owner_operations.py::test_changes_require_admission_and_unchanged_is_noop",
        ),
        (
            "owner page maximum",
            "ofl/cruzeiro/pagination.py",
            "MAX_OWNER_PAGE = 10000",
            "MAX_OWNER_PAGE = 10001",
            "tests/cruzeiro/test_owner_operations.py::test_owner_pages_are_stable_bounded_and_authorized",
        ),
        (
            "keyset tie breaker",
            "ofl/cruzeiro/pagination.py",
            'comparison = "<" if descending else ">"',
            'comparison = "<"',
            "tests/cruzeiro/test_owner_operations.py::test_user_pages_handle_timestamp_ties_and_full_page",
        ),
        (
            "key minute ceiling",
            "ofl/cruzeiro/keys.py",
            "Field(ge=1, le=600)",
            "Field(ge=1, le=601)",
            "tests/cruzeiro/test_owner_operations.py::test_limits_for_suspended_holder_and_audit_rollback",
        ),
        (
            "key day ceiling",
            "ofl/cruzeiro/keys.py",
            "Field(ge=1, le=100000)",
            "Field(ge=1, le=100001)",
            "tests/cruzeiro/test_owner_operations.py::test_limits_for_suspended_holder_and_audit_rollback",
        ),
        (
            "key files ceiling",
            "ofl/cruzeiro/keys.py",
            "Field(ge=1, le=300)",
            "Field(ge=1, le=301)",
            "tests/cruzeiro/test_owner_operations.py::test_limits_for_suspended_holder_and_audit_rollback",
        ),
        (
            "limits expiration",
            "ofl/cruzeiro/owner_operations.py",
            "WHERE id = %s AND revoked_at IS NULL AND expires_at > clock_timestamp() RETURNING ",
            "WHERE id = %s AND revoked_at IS NULL RETURNING ",
            "tests/cruzeiro/test_owner_operations.py::test_expired_key_limits_refused",
        ),
        (
            "limits revocation",
            "ofl/cruzeiro/owner_operations.py",
            "WHERE id = %s AND revoked_at IS NULL AND expires_at > clock_timestamp() RETURNING ",
            "WHERE id = %s AND expires_at > clock_timestamp() RETURNING ",
            "tests/cruzeiro/test_owner_operations.py::test_limits_for_suspended_holder_and_audit_rollback",
        ),
        (
            "limits audit",
            "ofl/cruzeiro/owner_operations.py",
            'action="key.limits"',
            'action="key.change"',
            "tests/cruzeiro/test_owner_operations.py::test_limits_for_suspended_holder_and_audit_rollback",
        ),
        (
            "cleanup erasure",
            "ofl/cruzeiro/admission.py",
            "if history:",
            "if False:",
            "tests/cruzeiro/test_owner_operations.py::test_cleanup_erases_only_old_refused_without_history",
        ),
        (
            "cleanup key history",
            "ofl/cruzeiro/admission.py",
            "AND NOT EXISTS (SELECT 1 FROM api_keys WHERE user_id = u.id) ",
            "",
            "tests/cruzeiro/test_owner_operations.py::test_cleanup_preserves_refused_person_with_history[key]",
        ),
        (
            "cleanup invite history",
            "ofl/cruzeiro/admission.py",
            "AND NOT EXISTS (SELECT 1 FROM invites WHERE used_by = u.id)",
            "",
            "tests/cruzeiro/test_owner_operations.py::test_cleanup_preserves_refused_person_with_history[invite]",
        ),
        (
            "cleanup request history",
            "ofl/cruzeiro/admission.py",
            "AND NOT EXISTS (SELECT 1 FROM access_requests WHERE user_id = u.id) ",
            "",
            "tests/cruzeiro/test_owner_operations.py::test_cleanup_preserves_refused_person_with_history[request]",
        ),
        (
            "refusal delete boundary",
            "ofl/cruzeiro/migrations/003_admission.sql",
            "IF OLD.status <> 'refused' OR OLD.decided_at >= statement_timestamp() - interval '90 days' THEN",
            "IF false THEN",
            "tests/cruzeiro/test_owner_operations.py::test_cleanup_keeps_person_with_other_request_and_restricts_delete",
        ),
        (
            "cleanup serving grant",
            "ofl/cruzeiro/db.py",
            "GRANT DELETE ON access_requests TO {}",
            "GRANT SELECT ON access_requests TO {}",
            "tests/cruzeiro/test_owner_operations.py::test_cleanup_erases_only_old_refused_without_history",
        ),
        (
            "cleanup worker call",
            "ofl/cruzeiro/snapshot_refresh.py",
            "                    self._cleanup_refused()",
            "                    self._prune()",
            "tests/cruzeiro/test_snapshot_refresh.py::test_refusal_cleanup_uses_own_transaction_and_worker_survives_failure",
        ),
    ]
)


MUTATIONS.extend(
    [
        (
            "owner key digest selection",
            "ofl/cruzeiro/owner_operations.py",
            'columns = ", ".join("k." + field for field in KeyInfo.model_fields)',
            'columns = "k.secret_hash, " + ", ".join("k." + field for field in KeyInfo.model_fields)',
            "tests/cruzeiro/test_owner_operations.py::test_owner_key_read_never_selects_digest",
        ),
        (
            "cleanup age",
            ("ofl/cruzeiro/admission.py", "ofl/cruzeiro/migrations/003_admission.sql"),
            (
                "decided_at < statement_timestamp() - interval '90 days'",
                "OLD.decided_at >= statement_timestamp() - interval '90 days'",
            ),
            ("decided_at < statement_timestamp()", "OLD.decided_at >= statement_timestamp()"),
            "tests/cruzeiro/test_owner_operations.py::test_cleanup_keeps_person_with_other_request_and_restricts_delete",
        ),
    ]
)


MUTATIONS.extend(
    [
        (
            "young known keys after failed unknown refresh",
            "ofl/cruzeiro/identity.py",
            "and monotonic() - self._keys_fetched_at <= KEY_MAX_AGE_SECONDS",
            "and monotonic() - self._keys_fetched_at <= KEY_MAX_AGE_SECONDS\n                and not self._fetch_failed",
            "tests/cruzeiro/test_account_boundaries.py::test_unknown_key_outage_keeps_young_known_token_working",
        ),
        (
            "hourly pruning exceptions",
            "ofl/cruzeiro/snapshot_refresh.py",
            "except Exception as exc:  # noqa: BLE001 - maintenance must never stop refresh",
            "except psycopg.Error as exc:",
            "tests/cruzeiro/test_snapshot_refresh.py::test_non_database_cleanup_exceptions_never_end_worker",
        ),
        (
            "hourly refusal exceptions",
            "ofl/cruzeiro/snapshot_refresh.py",
            'except Exception as exc:  # noqa: BLE001 - maintenance must never stop refresh\n                    log.warning("cruzeiro_refusal_cleanup_failed", error=type(exc).__name__)',
            'except psycopg.Error as exc:\n                    log.warning("cruzeiro_refusal_cleanup_failed", error=type(exc).__name__)',
            "tests/cruzeiro/test_snapshot_refresh.py::test_non_database_cleanup_exceptions_never_end_worker",
        ),
        (
            "newest audit first",
            "ofl/cruzeiro/owner_operations.py",
            "descending=True",
            "descending=False",
            "tests/cruzeiro/test_account_pagination.py::test_all_lists_are_bounded_signed_ordered_and_private",
        ),
        (
            "browser origin",
            "ofl/cruzeiro/request_checks.py",
            "if len(origins) != 1 or origins[0] != request.app.state.settings.public_origin:",
            "if False:",
            "tests/cruzeiro/test_account_boundaries.py::test_mutations_require_exact_single_origin",
        ),
        (
            "browser JSON content type",
            "ofl/cruzeiro/request_checks.py",
            "if (body or not allow_empty) and (",
            "if False and (",
            "tests/cruzeiro/test_account_boundaries.py::test_json_size_unknown_fields_and_framework_errors",
        ),
        (
            "browser body ceiling",
            "ofl/cruzeiro/request_checks.py",
            "MAX_BODY_BYTES = 16 * 1024",
            "MAX_BODY_BYTES = 32 * 1024",
            "tests/cruzeiro/test_account_boundaries.py::test_json_size_unknown_fields_and_framework_errors",
        ),
        (
            "unknown browser fields",
            "ofl/cruzeiro/account_api.py",
            'model_config = ConfigDict(extra="forbid")',
            'model_config = ConfigDict(extra="ignore")',
            "tests/cruzeiro/test_account_boundaries.py::test_json_size_unknown_fields_and_framework_errors",
        ),
        (
            "browser member authorization",
            "ofl/cruzeiro/account_auth.py",
            'if account.status != "active" or account.role not in {"member", "owner"}:',
            "if False:",
            "tests/cruzeiro/test_account_boundaries.py::test_status_privileges_and_self_service",
        ),
        (
            "browser owner authorization",
            "ofl/cruzeiro/account_auth.py",
            'if account.status != "active" or account.role != "owner":',
            "if False:",
            "tests/cruzeiro/test_account_boundaries.py::test_status_privileges_and_self_service",
        ),
        (
            "browser own key revocation",
            "ofl/cruzeiro/account_api.py",
            "if row is None or not keys.revoke(",
            "if not keys.revoke(",
            "tests/cruzeiro/test_account_boundaries.py::test_owner_own_key_routes_do_not_revoke_another_holder",
        ),
        (
            "account cursor signature",
            "ofl/cruzeiro/pagination.py",
            'if not hmac.compare_digest(signature, raw[:32]):\n            raise ValueError("invalid signature")\n        cursor = AccountCursor',
            'if False:\n            raise ValueError("invalid signature")\n        cursor = AccountCursor',
            "tests/cruzeiro/test_account_pagination.py::test_all_lists_are_bounded_signed_ordered_and_private",
        ),
        (
            "account cursor actor binding",
            "ofl/cruzeiro/pagination.py",
            "if (cursor.actor, cursor.route, cursor.limit) != (actor, route, limit):",
            "if (cursor.route, cursor.limit) != (route, limit):",
            "tests/cruzeiro/test_account_pagination.py::test_all_lists_are_bounded_signed_ordered_and_private",
        ),
        (
            "account cursor route binding",
            "ofl/cruzeiro/pagination.py",
            "if (cursor.actor, cursor.route, cursor.limit) != (actor, route, limit):",
            "if (cursor.actor, cursor.limit) != (actor, limit):",
            "tests/cruzeiro/test_account_pagination.py::test_all_lists_are_bounded_signed_ordered_and_private",
        ),
        (
            "account cursor limit binding",
            "ofl/cruzeiro/pagination.py",
            "if (cursor.actor, cursor.route, cursor.limit) != (actor, route, limit):",
            "if (cursor.actor, cursor.route) != (actor, route):",
            "tests/cruzeiro/test_account_pagination.py::test_all_lists_are_bounded_signed_ordered_and_private",
        ),
        (
            "browser cache prevention",
            "ofl/cruzeiro/api.py",
            'if path.startswith("/account-api/") or path == INVITE_PREVIEW_PATH:',
            "if path == INVITE_PREVIEW_PATH:",
            "tests/cruzeiro/test_account_pagination.py::test_all_lists_are_bounded_signed_ordered_and_private",
        ),
        (
            "invitation preview cache prevention",
            "ofl/cruzeiro/api.py",
            'if path.startswith("/account-api/") or path == INVITE_PREVIEW_PATH:',
            'if path.startswith("/account-api/"):',
            "tests/cruzeiro/test_invite_preview.py::test_the_preview_needs_no_sign_in_and_never_puts_the_secret_in_the_address",
        ),
        (
            "browser audit request identifier",
            "ofl/cruzeiro/account_auth.py",
            "request_id = UUID(request.state.request_id)",
            "request_id = UUID(int=0)",
            "tests/cruzeiro/test_account_journey.py::test_two_people_and_owner_journey",
        ),
        (
            "browser default rotation overlap",
            "ofl/cruzeiro/account_api.py",
            "Field(default=24, ge=0, le=168)",
            "Field(default=48, ge=0, le=168)",
            "tests/cruzeiro/test_account_pagination.py::test_rotation_default_and_maximum_overlap",
        ),
        (
            "browser missing object classification",
            "ofl/cruzeiro/account_auth.py",
            'raise Problem(404, "not_found", "Object unavailable")',
            'raise Problem(409, "conflict", "Object unavailable")',
            "tests/cruzeiro/test_account_journey.py::test_pending_conflicts_and_missing_objects",
        ),
    ]
)


MUTATIONS.extend(
    [
        (
            "erased key labels",
            "ofl/cruzeiro/accounts.py",
            "SET name = 'Deleted account', revoked_at",
            "SET name = name, revoked_at",
            "tests/cruzeiro/test_account_erasure.py::test_deletion_erases_keys_and_bound_invites",
        ),
        (
            "revoked key labels",
            "ofl/cruzeiro/accounts.py",
            'clock_timestamp()) WHERE user_id = %s",',
            'clock_timestamp()) WHERE user_id = %s AND revoked_at IS NULL",',
            "tests/cruzeiro/test_account_erasure.py::test_deletion_erases_keys_and_bound_invites",
        ),
        (
            "used invite email erasure",
            "ofl/cruzeiro/accounts.py",
            "UPDATE invites SET email = NULL WHERE used_by = %s",
            "UPDATE invites SET email = email WHERE used_by = %s",
            "tests/cruzeiro/test_account_erasure.py::test_deletion_erases_keys_and_bound_invites",
        ),
        (
            "unused invite erasure",
            "ofl/cruzeiro/migrations/003_admission.sql",
            "IF NEW.status = 'deleted' AND OLD.status <> 'deleted' THEN",
            "IF false THEN",
            "tests/cruzeiro/test_account_erasure.py::test_deletion_erases_keys_and_bound_invites",
        ),
        (
            "key label immutability",
            "ofl/cruzeiro/migrations/003_admission.sql",
            "IF NEW.name IS DISTINCT FROM OLD.name AND NOT (",
            "IF false AND NOT (",
            "tests/cruzeiro/test_account_erasure.py::test_database_only_allows_neutral_erasure",
        ),
        (
            "invite email immutability",
            "ofl/cruzeiro/migrations/003_admission.sql",
            "IF NEW.email IS DISTINCT FROM OLD.email AND NOT (",
            "IF false AND NOT (",
            "tests/cruzeiro/test_account_erasure.py::test_database_only_allows_neutral_erasure",
        ),
        (
            "surviving refusal retention",
            "ofl/cruzeiro/accounts.py",
            "HAVING max(r.decided_at) + interval '30 days' > clock_timestamp()",
            "HAVING max(r.decided_at) + interval '30 days' < clock_timestamp()",
            "tests/cruzeiro/test_account_erasure.py::test_refusal_wait_survives_repeated_deletion",
        ),
        (
            "refusal subject domain",
            "ofl/cruzeiro/accounts.py",
            'b"cruzeiro:refusal:v1\\x00"',
            'b"cruzeiro:invite:v1\\x00"',
            "tests/cruzeiro/test_account_erasure.py::test_refusal_wait_survives_repeated_deletion",
        ),
        (
            "surviving refusal enforcement",
            "ofl/cruzeiro/admission.py",
            "if blocked or wait:",
            "if blocked:",
            "tests/cruzeiro/test_account_erasure.py::test_refusal_wait_survives_repeated_deletion",
        ),
        (
            "surviving refusal date",
            "ofl/cruzeiro/account_api.py",
            "if wait:\n",
            "if False:\n",
            "tests/cruzeiro/test_account_erasure.py::test_refusal_wait_survives_repeated_deletion",
        ),
        (
            "expired wait cleanup",
            "ofl/cruzeiro/admission.py",
            "DELETE FROM refusal_waits WHERE can_request_at <= clock_timestamp()",
            "DELETE FROM refusal_waits WHERE false",
            "tests/cruzeiro/test_account_erasure.py::test_expired_wait_is_ignored_and_cleaned",
        ),
        (
            "expired wait admission",
            "ofl/cruzeiro/admission.py",
            "AND w.can_request_at > clock_timestamp()",
            "",
            "tests/cruzeiro/test_account_erasure.py::test_expired_wait_is_ignored_and_cleaned",
        ),
        (
            "pending person queue",
            "ofl/cruzeiro/admission.py",
            " AND u.status = 'pending'",
            "",
            "tests/cruzeiro/test_account_erasure.py::test_pending_queue_excludes_deleted_people",
        ),
        (
            "request cleanup audit",
            "ofl/cruzeiro/admission.py",
            'record(connection, user_id, "request.cleanup", identifier, request_id)',
            "pass",
            "tests/cruzeiro/test_account_erasure.py::test_cleanup_audits_each_request_and_rolls_back",
        ),
        (
            "request cleanup actor",
            "ofl/cruzeiro/admission.py",
            'record(connection, user_id, "request.cleanup", identifier, request_id)',
            'record(connection, identifier, "request.cleanup", identifier, request_id)',
            "tests/cruzeiro/test_account_erasure.py::test_cleanup_audits_each_request_and_rolls_back",
        ),
        (
            "request cleanup target",
            "ofl/cruzeiro/admission.py",
            'record(connection, user_id, "request.cleanup", identifier, request_id)',
            'record(connection, user_id, "request.cleanup", user_id, request_id)',
            "tests/cruzeiro/test_account_erasure.py::test_cleanup_audits_each_request_and_rolls_back",
        ),
        (
            "account commit before the answer",
            "ofl/cruzeiro/account_api.py",
            'Depends(account_session, scope="function")',
            "Depends(account_session)",
            "tests/cruzeiro/test_account_boundaries.py::test_failed_commit_is_never_answered_as_success",
        ),
    ]
)


MUTATIONS.append(
    (
        "expired refusal retention",
        "ofl/cruzeiro/accounts.py",
        "HAVING max(r.decided_at) + interval '30 days' > clock_timestamp()",
        "HAVING max(r.decided_at) + interval '30 days' > '-infinity'::timestamptz",
        "tests/cruzeiro/test_account_erasure.py::test_expired_refusal_leaves_no_subject_wait",
    )
)


MUTATIONS.extend(
    [
        (
            "first sign-in member",
            "ofl/cruzeiro/accounts.py",
            'role = "owner" if identity.owner else "member"',
            'role = "owner"',
            "tests/cruzeiro/test_members.py::test_admission_activates_members_and_rejects_role",
        ),
        (
            "invite ownership preservation",
            "ofl/cruzeiro/invites.py",
            "UPDATE users SET status = 'active'",
            "UPDATE users SET role = 'member', status = 'active'",
            "tests/cruzeiro/test_invites.py::test_invite_entropy_domain_and_verified_email",
        ),
        (
            "MCP authentication before body",
            "ofl/cruzeiro/api.py",
            "await run_in_threadpool(authenticate, request)\n            await check_mcp_request(request)",
            "await check_mcp_request(request)",
            "tests/cruzeiro/test_mcp_transport.py::test_transport_guards_and_auth_before_body",
        ),
        (
            "MCP tool scopes",
            "ofl/cruzeiro/queries.py",
            "if scope and scope not in request.state.verified.key.scopes:",
            "if False:",
            "tests/cruzeiro/test_mcp.py::test_missing_scopes",
        ),
        (
            "MCP batch refusal",
            "ofl/cruzeiro/mcp.py",
            'raise Problem(400, "invalid_request", "JSON-RPC batches are not supported")',
            "message = message[0]",
            "tests/cruzeiro/test_mcp_transport.py::test_transport_guards_and_auth_before_body",
        ),
        (
            "MCP exact origin",
            "ofl/cruzeiro/request_checks.py",
            "if len(origins) != 1 or origins[0] != request.app.state.settings.public_origin:",
            "if False:",
            "tests/cruzeiro/test_mcp_transport.py::test_transport_guards_and_auth_before_body",
        ),
        (
            "MCP body ceiling",
            "ofl/cruzeiro/request_checks.py",
            "MAX_BODY_BYTES = 16 * 1024",
            "MAX_BODY_BYTES = 32 * 1024",
            "tests/cruzeiro/test_mcp_transport.py::test_transport_guards_and_auth_before_body",
        ),
        (
            "upload deadline",
            "ofl/cruzeiro/request_checks.py",
            "asyncio.timeout(BODY_SECONDS)",
            "asyncio.timeout(None)",
            "tests/cruzeiro/test_mcp_transport.py::test_stalled_upload_ends_at_the_deadline",
        ),
        (
            "abandoned upload connection",
            "ofl/cruzeiro/problems.py",
            'headers["Connection"] = "close"',
            "pass",
            "tests/cruzeiro/test_mcp_transport.py::test_stalled_upload_ends_at_the_deadline",
        ),
        (
            "MCP version echo",
            "ofl/cruzeiro/mcp.py",
            "version not in SUPPORTED_PROTOCOL_VERSIONS for version in versions",
            "False for version in versions",
            "tests/cruzeiro/test_mcp_transport.py::test_unsupported_protocol_version_is_not_echoed",
        ),
        (
            "MCP library failure log",
            "ofl/cruzeiro/api.py",
            'request.scope["path"] == "/mcp" and response.status_code >= 500',
            "False",
            "tests/cruzeiro/test_mcp_transport.py::test_library_failure_is_logged_with_its_request_id",
        ),
        (
            "MCP exception text",
            "ofl/cruzeiro/mcp.py",
            'Problem(500, "internal_error", "Unexpected service error")',
            'Problem(500, "internal_error", str(exc))',
            "tests/cruzeiro/test_mcp.py::test_unexpected_failure_and_sdk_logs",
        ),
        (
            "MCP SDK log redaction",
            "ofl/cruzeiro/mcp.py",
            "return not record.pathname.startswith(sdk_path)",
            "return True",
            "tests/cruzeiro/test_mcp.py::test_unexpected_failure_and_sdk_logs",
        ),
    ]
)


MUTATIONS.extend(
    [
        (
            "saved items followed-series status",
            "ofl/cruzeiro/account_auth.py",
            '"followed-series"',
            '"unused-followed-series"',
            "tests/cruzeiro/test_saved_items.py::test_saved_status_and_origin",
        ),
        (
            "saved items saved-comparisons status",
            "ofl/cruzeiro/account_auth.py",
            '"saved-comparisons"',
            '"unused-saved-comparisons"',
            "tests/cruzeiro/test_saved_items.py::test_saved_status_and_origin",
        ),
        (
            "saved items followed_series list ownership",
            "ofl/cruzeiro/followed_series.py",
            '"WHERE user_id = %s",',
            '"WHERE %s::uuid IS NOT NULL",',
            "tests/cruzeiro/test_saved_items.py::test_saved_lists_ownership_pagination_and_no_audit",
        ),
        (
            "saved items followed_series delete ownership",
            "ofl/cruzeiro/followed_series.py",
            "DELETE FROM followed_series WHERE user_id = %s AND series = %s RETURNING series",
            "DELETE FROM followed_series WHERE %s::uuid IS NOT NULL AND series = %s RETURNING series",
            "tests/cruzeiro/test_saved_items.py::test_saved_lists_ownership_pagination_and_no_audit",
        ),
        (
            "saved items followed_series limit",
            "ofl/cruzeiro/followed_series.py",
            "count >= MAX_FOLLOWED_SERIES",
            "count > MAX_FOLLOWED_SERIES",
            "tests/cruzeiro/test_saved_items.py::test_saved_parallel_limits",
        ),
        (
            "saved items followed_series erasure",
            "ofl/cruzeiro/migrations/005_saved_items.sql",
            "DELETE FROM followed_series WHERE user_id = NEW.id;",
            "DELETE FROM followed_series WHERE false;",
            "tests/cruzeiro/test_saved_items.py::test_saved_suspension_and_erasure",
        ),
        (
            "saved items serving grants",
            "ofl/cruzeiro/db.py",
            "GRANT SELECT, INSERT, DELETE ON followed_series, saved_comparisons TO {}",
            "GRANT SELECT, INSERT, DELETE, UPDATE ON followed_series, saved_comparisons TO {}",
            "tests/cruzeiro/test_saved_items_database.py::test_saved_serving_grants",
        ),
        (
            "saved items saved_comparisons list ownership",
            "ofl/cruzeiro/saved_comparisons.py",
            "SELECT id, name, series, period, mode, created_at FROM saved_comparisons WHERE user_id = %s",
            "SELECT id, name, series, period, mode, created_at FROM saved_comparisons WHERE %s::uuid IS NOT NULL",
            "tests/cruzeiro/test_saved_items.py::test_saved_lists_ownership_pagination_and_no_audit",
        ),
        (
            "saved items saved_comparisons delete ownership",
            "ofl/cruzeiro/saved_comparisons.py",
            "DELETE FROM saved_comparisons WHERE user_id = %s AND id = %s RETURNING id",
            "DELETE FROM saved_comparisons WHERE %s::uuid IS NOT NULL AND id = %s RETURNING id",
            "tests/cruzeiro/test_saved_items.py::test_saved_lists_ownership_pagination_and_no_audit",
        ),
        (
            "saved items saved_comparisons limit",
            "ofl/cruzeiro/saved_comparisons.py",
            "count >= MAX_SAVED_COMPARISONS",
            "count > MAX_SAVED_COMPARISONS",
            "tests/cruzeiro/test_saved_items.py::test_saved_parallel_limits",
        ),
        (
            "saved items saved_comparisons erasure",
            "ofl/cruzeiro/migrations/005_saved_items.sql",
            "DELETE FROM saved_comparisons WHERE user_id = NEW.id;",
            "DELETE FROM saved_comparisons WHERE false;",
            "tests/cruzeiro/test_saved_items.py::test_saved_suspension_and_erasure",
        ),
        (
            "saved items private visibility",
            "ofl/cruzeiro/queries.py",
            'metadata is not None and metadata.redistribution != "private"',
            "metadata is not None",
            "tests/cruzeiro/test_saved_items.py::test_saved_visibility_and_missing_snapshot",
        ),
        (
            "saved items stock code membership",
            "ofl/cruzeiro/queries.py",
            "return match is not None and match.group(1) in stock_codes",
            "return match is not None",
            "tests/cruzeiro/test_saved_items.py::test_stock_keys_outside_the_rule_are_refused",
        ),
        (
            "saved items follow visibility",
            "ofl/cruzeiro/account_api.py",
            "require_followable_series(acquire_version(request), body.series)",
            "acquire_version(request)",
            "tests/cruzeiro/test_saved_items.py::test_saved_visibility_and_missing_snapshot",
        ),
        (
            "saved items comparison visibility",
            "ofl/cruzeiro/account_api.py",
            "require_followable_series(version, series)",
            "pass",
            "tests/cruzeiro/test_saved_items.py::test_saved_visibility_and_missing_snapshot",
        ),
        (
            "saved items duplicate at limit",
            "ofl/cruzeiro/followed_series.py",
            "if row is not None:",
            "if False:",
            "tests/cruzeiro/test_saved_items.py::test_saved_parallel_limits",
        ),
        (
            "saved items preserved follow date",
            "ofl/cruzeiro/followed_series.py",
            "created_at=row[1]",
            'created_at=__import__("datetime").datetime.now(__import__("datetime").UTC)',
            "tests/cruzeiro/test_saved_items.py::test_saved_lists_ownership_pagination_and_no_audit",
        ),
        (
            "saved items period constraint",
            "ofl/cruzeiro/migrations/005_saved_items.sql",
            "CHECK (period IN ('all', '2y', '1y', '6m'))",
            "CHECK (true)",
            "tests/cruzeiro/test_saved_items_database.py::test_saved_constraints",
        ),
        (
            "saved items mode constraint",
            "ofl/cruzeiro/migrations/005_saved_items.sql",
            "CHECK (mode IN ('base_100', 'percent_change'))",
            "CHECK (true)",
            "tests/cruzeiro/test_saved_items_database.py::test_saved_constraints",
        ),
        (
            "saved items name length constraint",
            "ofl/cruzeiro/migrations/005_saved_items.sql",
            "char_length(name) BETWEEN 1 AND 120",
            "true",
            "tests/cruzeiro/test_saved_items_database.py::test_saved_constraints",
        ),
        (
            "saved items series count constraint",
            "ofl/cruzeiro/migrations/005_saved_items.sql",
            "cardinality(series) BETWEEN 1 AND 10",
            "true",
            "tests/cruzeiro/test_saved_items_database.py::test_saved_constraints",
        ),
        (
            "saved items null series constraint",
            "ofl/cruzeiro/migrations/005_saved_items.sql",
            "array_position(series, NULL) IS NULL",
            "true",
            "tests/cruzeiro/test_saved_items_database.py::test_saved_constraints",
        ),
        (
            "saved items body extra fields",
            "ofl/cruzeiro/saved_comparisons.py",
            'extra="forbid"',
            'extra="ignore"',
            "tests/cruzeiro/test_saved_items.py::test_saved_bad_bodies",
        ),
        (
            "saved items body repeated series",
            "ofl/cruzeiro/saved_comparisons.py",
            "len(set(value)) != len(value)",
            "False",
            "tests/cruzeiro/test_saved_items.py::test_saved_bad_bodies",
        ),
        (
            "saved items body blank name",
            "ofl/cruzeiro/saved_comparisons.py",
            "if not value.strip():",
            "if False:",
            "tests/cruzeiro/test_saved_items.py::test_saved_bad_bodies",
        ),
        (
            "saved items body zero byte",
            "ofl/cruzeiro/saved_comparisons.py",
            'if "\\x00" in value:',
            "if False:",
            "tests/cruzeiro/test_saved_items.py::test_saved_bad_bodies",
        ),
        (
            "saved items unfollow key shape",
            "ofl/cruzeiro/account_api.py",
            "def unfollow_series(series: Identifier,",
            "def unfollow_series(series: str,",
            "tests/cruzeiro/test_saved_items.py::test_unfollow_rejects_a_key_the_database_cannot_hold",
        ),
    ]
)


MUTATIONS.extend(
    [
        (
            "saved items body minimum series",
            "ofl/cruzeiro/saved_comparisons.py",
            "min_length=1, max_length=10",
            "min_length=0, max_length=10",
            "tests/cruzeiro/test_saved_items.py::test_saved_bad_bodies",
        ),
        (
            "saved items body maximum series",
            "ofl/cruzeiro/saved_comparisons.py",
            "min_length=1, max_length=10",
            "min_length=1, max_length=11",
            "tests/cruzeiro/test_saved_items.py::test_saved_bad_bodies",
        ),
        (
            "saved items body name length",
            "ofl/cruzeiro/saved_comparisons.py",
            "min_length=1, max_length=120",
            "min_length=1, max_length=121",
            "tests/cruzeiro/test_saved_items.py::test_saved_bad_bodies",
        ),
    ]
)


MUTATIONS.extend(
    [
        (
            "download credit CSV catalog",
            "ofl/cruzeiro/representations.py",
            'headers = {"Link": credit_links(version, {series_key: attribution})}',
            'headers = {"Link": ""}',
            "tests/cruzeiro/test_attribution.py::test_csv_links_the_licence_without_changing_its_rows",
        ),
        (
            "download credit public file link",
            "ofl/cruzeiro/queries.py",
            '"Link": credit_links(',
            '"Link": "</api/v1/tables>; rel=describedby" or credit_links(',
            "tests/cruzeiro/test_attribution.py::test_files_only_key_receives_public_credit_for_each_input",
        ),
        (
            "download credit source name",
            "ofl/cruzeiro/representations.py",
            "{terms.name}. {terms.condition}",
            "{terms.condition}",
            "tests/cruzeiro/test_attribution.py::test_files_only_key_receives_public_credit_for_each_input",
        ),
        (
            "download credit reuse condition",
            "ofl/cruzeiro/representations.py",
            "{terms.name}. {terms.condition}",
            "{terms.name}",
            "tests/cruzeiro/test_attribution.py::test_files_only_key_receives_public_credit_for_each_input",
        ),
        (
            "download credit declared licence",
            "ofl/cruzeiro/representations.py",
            "if terms.license:",
            "if False:",
            "tests/cruzeiro/test_attribution.py::test_files_only_key_receives_public_credit_for_each_input",
        ),
        (
            "download credit input series",
            "ofl/cruzeiro/representations.py",
            'title = f"{key}: {terms.name}. {terms.condition}"',
            'title = f"{terms.name}. {terms.condition}"',
            "tests/cruzeiro/test_attribution.py::test_files_only_key_receives_public_credit_for_each_input",
        ),
        (
            "download credit parquet metadata",
            "ofl/publish.py",
            ", KV_METADATA {{attribution: '{credit_json}'}}",
            "",
            "tests/test_publish.py::test_downloaded_files_and_manifest_credit_the_same_inputs",
        ),
        (
            "download credit manifest terms",
            "ofl/publish.py",
            '"attribution": credits',
            '"attribution": {}',
            "tests/test_publish.py::test_downloaded_files_and_manifest_credit_the_same_inputs",
        ),
        (
            "download credit observations manifest terms",
            "ofl/publish.py",
            '"attribution": _credits(registry, open_keys)',
            '"attribution": {}',
            "tests/test_publish.py::test_downloaded_files_and_manifest_credit_the_same_inputs",
        ),
        (
            "download credit hidden runs protected",
            "ofl/publish.py",
            'if snapshot["run_id"] >= first_run',
            "if True",
            "tests/test_publish.py::test_hidden_runs_are_neither_listed_nor_deleted",
        ),
        (
            "download credit withdrawn run refused",
            "ofl/publish.py",
            "if first_run and run_id < first_run:",
            "if False:",
            "tests/test_publish.py::test_a_withdrawn_run_cannot_be_published_again",
        ),
        (
            "download credit B3 private",
            "sources/registry.yml",
            "b3_cotahist: { redistribution: private }",
            "b3_cotahist: { redistribution: derived }",
            "tests/cruzeiro/test_attribution.py::test_b3_is_absent_from_public_series",
        ),
        (
            "download credit legacy page listed only",
            "web/app/page.tsx",
            ': "Listed only"}',
            ': "Charts only"}',
            "tests/test_legacy_page.py",
        ),
        (
            "download credit legacy page source name",
            "web/app/page.tsx",
            "{s.attribution?.name ?? s.source}",
            "{s.source}",
            "tests/test_legacy_page.py",
        ),
        (
            "download credit legacy page B3 statement",
            "web/app/page.tsx",
            "the ANBIMA sandbox are withheld.",
            "inside derived marts; the ANBIMA sandbox is withheld.",
            "tests/test_legacy_page.py",
        ),
        (
            "download credit legacy page chart credits",
            "web/app/page.tsx",
            'chartCredits(series, ["selic_meta", "ipca"])',
            "[]",
            "tests/test_legacy_page.py",
        ),
        (
            "download credit legacy page source condition",
            "web/app/page.tsx",
            "{s.attribution && <p>{s.attribution.condition}</p>}",
            "{null}",
            "tests/test_legacy_page.py",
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


# The whole tests/cruzeiro suite runs once, unmutated, before any mutant. On GitHub runners it took 162 s,
# 162 s and 176 s in the three green runs of 17 December (and 189 s in a run that then failed), and the
# suite keeps growing, so the limit is twice the slowest green run. A mutant run keeps the default 60 s:
# it runs one test, and a mutant that hangs must fail the gate, not wait.
BASELINE_TIMEOUT_SECONDS = 360


def _run(
    directory: Path, test: str | list[str], *, timeout: int = 60
) -> subprocess.CompletedProcess:
    tests = [test] if isinstance(test, str) else test
    environment = os.environ | {
        "PYTHONPATH": str(directory),
        "PYTHONDONTWRITEBYTECODE": "1",
        "MALLOC_ARENA_MAX": "2",
        "OPENBLAS_NUM_THREADS": "1",
        "OMP_NUM_THREADS": "1",
    }
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "--tb=short", *tests],
        cwd=directory,
        env=environment,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def _copy_sources(destination: Path) -> None:
    shutil.copy2(ROOT / "pyproject.toml", destination / "pyproject.toml")
    (destination / "tests").mkdir()
    for filename in ("test_publish.py", "test_legacy_page.py"):
        shutil.copy2(ROOT / "tests" / filename, destination / "tests" / filename)
    shutil.copytree(
        ROOT / "web",
        destination / "web",
        ignore=shutil.ignore_patterns("node_modules", ".next", "research", "cruzeiro"),
    )
    (destination / "web/node_modules").symlink_to(
        ROOT / "web/node_modules", target_is_directory=True
    )
    shutil.copy2(ROOT / "tests/__init__.py", destination / "tests/__init__.py")
    shutil.copytree(ROOT / "sources", destination / "sources")
    shutil.copytree(ROOT / "ofl", destination / "ofl", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copytree(
        ROOT / "tests/cruzeiro",
        destination / "tests/cruzeiro",
        ignore=shutil.ignore_patterns("__pycache__"),
    )


def _apply_mutation(
    directory: Path, name: str, filenames, originals, replacements
) -> dict[str, str]:
    if isinstance(filenames, str):
        filenames = (filenames,)
        originals = (originals,)
        replacements = (replacements,)
    sources = {}
    changed = {}
    for filename, original, replacement in zip(filenames, originals, replacements, strict=True):
        source = changed.get(filename, (ROOT / filename).read_text())
        sources.setdefault(filename, source)
        if original not in source:
            raise ValueError("mutation no longer matches its source: " + name)
        changed[filename] = source.replace(original, replacement, 1)
    for filename, source in changed.items():
        (directory / filename).write_text(source)
    return sources


def main() -> int:
    """Exit successfully only when every security removal makes a real test fail."""
    if not os.environ.get("OFL_CRUZEIRO_TEST_DATABASE_URL"):
        print("OFL_CRUZEIRO_TEST_DATABASE_URL is required; mutation proof cannot be skipped")
        return 2
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--match", help="Run only mutation names containing this text")
    arguments = parser.parse_args()
    selected = [
        mutation for mutation in MUTATIONS if not arguments.match or arguments.match in mutation[0]
    ]
    if not selected:
        parser.error("no mutations match")
    _limits()
    with tempfile.TemporaryDirectory(prefix="cruzeiro-mutations-") as temporary:
        directory = Path(temporary)
        _copy_sources(directory)
        baseline_tests = "tests/cruzeiro"
        if arguments.match:
            baseline_tests = sorted({mutation[4].split("::")[0] for mutation in selected})
        baseline = _run(directory, baseline_tests, timeout=BASELINE_TIMEOUT_SECONDS)
        if baseline.returncode != 0 or " passed" not in baseline.stdout:
            print("Baseline failed; no mutations run")
            print(baseline.stdout)
            return 2
        print("Baseline:", baseline.stdout.strip().splitlines()[-1], flush=True)
        killed = 0
        for name, filename, original, replacement, test in selected:
            sources = _apply_mutation(directory, name, filename, original, replacement)
            try:
                result = _run(directory, test)
            finally:
                for path, source in sources.items():
                    (directory / path).write_text(source)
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
        print(f"Security removals killed: {killed}/{len(selected)}")
        return 0 if killed == len(selected) else 1


if __name__ == "__main__":
    raise SystemExit(main())
