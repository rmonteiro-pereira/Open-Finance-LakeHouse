# ruff: noqa: PLR2004
"""Owner reads, quotas, no-op requests and refusal retention on PostgreSQL."""

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from pydantic import ValidationError

from ofl.cruzeiro.accounts import AdmissionDenied, change_user, list_users, person, sign_in
from ofl.cruzeiro.admission import (
    AccessRequest,
    cleanup_refused,
    decide_request,
    list_requests,
    request_access,
)
from ofl.cruzeiro.invites import InviteRequest, InviteUnavailable, accept_invite, create_invite
from ofl.cruzeiro.keys import (
    KeyLimits,
    KeyRequest,
    KeyUnavailable,
    create,
)
from ofl.cruzeiro.owner_operations import change_limits, list_audit, list_owner_keys


def test_unchanged_signin_has_no_lock_write_or_audit(store, administrator, applicant):
    account, identity = applicant
    with store.connect() as connection:
        before = connection.execute(
            "SELECT xmin::text FROM users WHERE id = %s", (account.id,)
        ).fetchone()
        audit_count = connection.execute("SELECT count(*) FROM audit_log").fetchone()
        with ThreadPoolExecutor(max_workers=1) as executor:
            with store.connect() as locked:
                locked.execute("SELECT pg_advisory_xact_lock(736872916422)")

                def login():
                    with store.connect() as separate:
                        separate.execute("SET LOCAL lock_timeout = '200ms'")
                        return sign_in(separate, identity, store.settings, request_id=uuid4())

                assert executor.submit(login).result(timeout=3).id == account.id
        assert (
            connection.execute(
                "SELECT xmin::text FROM users WHERE id = %s", (account.id,)
            ).fetchone()
            == before
        )
        assert connection.execute("SELECT count(*) FROM audit_log").fetchone() == audit_count


def test_changes_require_admission_and_unchanged_is_noop(store, administrator, applicant):
    account, identity = applicant
    with store.connect() as connection:
        with pytest.raises(AdmissionDenied):
            change_user(
                connection,
                administrator,
                account.id,
                role="member",
                status="active",
                request_id=uuid4(),
            )
        identifier = request_access(
            connection, account.id, identity, AccessRequest(reason="  Data  "), request_id=uuid4()
        )
        assert (
            connection.execute(
                "SELECT reason FROM access_requests WHERE id = %s", (identifier,)
            ).fetchone()[0]
            == "Data"
        )
        decide_request(connection, administrator, identifier, approve=False, request_id=uuid4())
        with pytest.raises(AdmissionDenied):
            change_user(
                connection,
                administrator,
                account.id,
                role="reader",
                status="suspended",
                request_id=uuid4(),
            )
        before = connection.execute(
            "SELECT xmin::text FROM users WHERE id = %s", (administrator,)
        ).fetchone()
        count = connection.execute("SELECT count(*) FROM audit_log").fetchone()
        change_user(
            connection,
            administrator,
            administrator,
            role="owner",
            status="active",
            request_id=uuid4(),
        )
        assert (
            connection.execute(
                "SELECT xmin::text FROM users WHERE id = %s", (administrator,)
            ).fetchone()
            == before
        )
        assert connection.execute("SELECT count(*) FROM audit_log").fetchone() == count
    with pytest.raises(ValidationError):
        AccessRequest(reason=" \t\n ")


def test_invite_creator_must_remain_active_owner(
    store, administrator, admitted_applicant, applicant
):
    account, identity = admitted_applicant
    with store.connect() as connection:
        issued = create_invite(
            connection,
            administrator,
            InviteRequest(role="member"),
            store.settings,
            request_id=uuid4(),
        )
        change_user(
            connection, administrator, account.id, role="owner", status="active", request_id=uuid4()
        )
        change_user(
            connection,
            account.id,
            administrator,
            role="member",
            status="active",
            request_id=uuid4(),
        )
        with pytest.raises(InviteUnavailable, match="^invite unavailable$"):
            accept_invite(
                connection,
                account.id,
                identity,
                issued.credential.get_secret_value(),
                store.settings,
                request_id=uuid4(),
            )
        change_user(
            connection,
            account.id,
            administrator,
            role="owner",
            status="suspended",
            request_id=uuid4(),
        )
        with pytest.raises(InviteUnavailable, match="^invite unavailable$"):
            accept_invite(
                connection,
                account.id,
                identity,
                issued.credential.get_secret_value(),
                store.settings,
                request_id=uuid4(),
            )


def test_owner_pages_are_stable_bounded_and_authorized(store, administrator, applicant, owner):
    account, identity = applicant
    with store.connect() as connection:
        request_access(
            connection, account.id, identity, AccessRequest(reason="Data"), request_id=uuid4()
        )
        create(
            connection,
            owner,
            KeyRequest(name="Data", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
        pending = list_requests(connection, administrator)
        assert [(item.name, item.email, item.reason) for item in pending.items] == [
            (identity.name, identity.email, "Data")
        ]
        held = list_owner_keys(connection, administrator).items[0]
        assert held.user_id == owner and held.holder_email == "member@example.test"
        for operation in (list_requests, list_users, list_owner_keys, list_audit):
            with pytest.raises(AdmissionDenied):
                operation(connection, account.id)
            with pytest.raises(ValueError):
                operation(connection, administrator, limit=10001)
            expected = operation(connection, administrator).items
            seen = []
            cursor = None
            while True:
                page = operation(connection, administrator, cursor=cursor, limit=1)
                seen.extend(page.items)
                cursor = page.next_cursor
                if cursor is None:
                    break
            assert seen == expected
            assert "hash" not in repr(seen)


def test_limits_for_suspended_holder_and_audit_rollback(store, administrator, owner):
    limits = KeyLimits(requests_per_minute=600, requests_per_day=100000, files_per_hour=300)
    for field in KeyLimits.model_fields:
        with pytest.raises(ValidationError):
            KeyLimits(**(limits.model_dump() | {field: getattr(limits, field) + 1}))
        with pytest.raises(ValidationError):
            KeyLimits(**(limits.model_dump() | {field: 0}))
    with store.connect() as connection:
        key = create(
            connection,
            owner,
            KeyRequest(name="Data", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        ).key
        change_user(
            connection, administrator, owner, role="member", status="suspended", request_id=uuid4()
        )
        updated = change_limits(connection, administrator, key.id, limits, request_id=uuid4())
        assert (
            updated.requests_per_minute == 600
            and updated.requests_per_day == 100000
            and updated.files_per_hour == 300
        )
        event = connection.execute(
            "SELECT actor_id, target_id FROM audit_log WHERE action = 'key.limits'"
        ).fetchone()
        assert event == (administrator, key.id)
        with pytest.raises(AdmissionDenied):
            change_limits(connection, owner, key.id, limits, request_id=uuid4())
    with store.connect(migration=True) as connection:
        connection.execute(
            sql.SQL("REVOKE INSERT ON audit_log FROM {}").format(sql.Identifier(store.serving_role))
        )
    with store.connect() as connection:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            change_limits(
                connection,
                administrator,
                key.id,
                KeyLimits(requests_per_minute=1, requests_per_day=1, files_per_hour=1),
                request_id=uuid4(),
            )
        assert list_owner_keys(connection, administrator).items[0].requests_per_minute == 600
        connection.execute(
            "UPDATE api_keys SET revoked_at = clock_timestamp() WHERE id = %s", (key.id,)
        )
        with pytest.raises(KeyUnavailable):
            change_limits(connection, administrator, key.id, limits, request_id=uuid4())


def refuse_old(store, administrator, account, identity):
    """Create a refused application and age it with the migration role."""
    with store.connect() as connection:
        identifier = request_access(
            connection, account.id, identity, AccessRequest(reason="Private"), request_id=uuid4()
        )
        decide_request(connection, administrator, identifier, approve=False, request_id=uuid4())
    with store.connect(migration=True) as connection:
        connection.execute("ALTER TABLE access_requests DISABLE TRIGGER request_decision_once")
        connection.execute(
            "UPDATE access_requests SET decided_at = clock_timestamp() - interval '91 days' WHERE id = %s",
            (identifier,),
        )
        connection.execute("ALTER TABLE access_requests ENABLE TRIGGER request_decision_once")
    return identifier


def test_cleanup_erases_only_old_refused_without_history(store, administrator, applicant):
    account, identity = applicant
    identifier = refuse_old(store, administrator, account, identity)
    with store.connect() as connection:
        assert cleanup_refused(connection, request_id=uuid4()) == 1
        erased = person(connection, account.id)
        assert erased.status == "deleted" and erased.name == "" and erased.email == ""
        assert erased.keycloak_subject != identity.subject
        assert connection.execute(
            "SELECT actor_id, target_id FROM audit_log WHERE action = 'account.delete'"
        ).fetchone() == (account.id, str(account.id))
        assert cleanup_refused(connection, request_id=uuid4()) == 0
        assert (
            connection.execute(
                "SELECT 1 FROM access_requests WHERE id = %s", (identifier,)
            ).fetchone()
            is None
        )


def test_cleanup_keeps_person_with_other_request_and_restricts_delete(
    store, administrator, applicant
):
    account, identity = applicant
    refuse_old(store, administrator, account, identity)
    with store.connect() as connection:
        pending = request_access(
            connection, account.id, identity, AccessRequest(reason="Again"), request_id=uuid4()
        )
        with pytest.raises(psycopg.errors.CheckViolation), connection.transaction():
            connection.execute("DELETE FROM access_requests WHERE id = %s", (pending,))
        assert cleanup_refused(connection, request_id=uuid4()) == 1
        assert person(connection, account.id).status == "pending"
        decide_request(connection, administrator, pending, approve=False, request_id=uuid4())
        assert cleanup_refused(connection, request_id=uuid4()) == 0
        with pytest.raises(psycopg.errors.CheckViolation), connection.transaction():
            connection.execute("DELETE FROM access_requests WHERE id = %s", (pending,))


def test_expired_key_limits_refused(store, administrator, owner):
    with store.connect() as connection:
        key = create(
            connection,
            owner,
            KeyRequest(name="Expired", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        ).key
    with store.connect(migration=True) as connection:
        connection.execute(
            "UPDATE api_keys SET created_at = clock_timestamp() - interval '100 days', expires_at = clock_timestamp() - interval '10 days' WHERE id = %s",
            (key.id,),
        )
    with store.connect() as connection:
        with pytest.raises(KeyUnavailable):
            change_limits(
                connection,
                administrator,
                key.id,
                KeyLimits(requests_per_minute=1, requests_per_day=1, files_per_hour=1),
                request_id=uuid4(),
            )


def test_cleanup_audit_failure_rolls_back_refusal_deletion(store, administrator, applicant):
    account, identity = applicant
    identifier = refuse_old(store, administrator, account, identity)
    with store.connect(migration=True) as connection:
        connection.execute(
            sql.SQL("REVOKE INSERT ON audit_log FROM {}").format(sql.Identifier(store.serving_role))
        )
    with store.connect() as connection:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            cleanup_refused(connection, request_id=uuid4())
        assert person(connection, account.id).status == "refused"
        assert connection.execute(
            "SELECT id FROM access_requests WHERE id = %s", (identifier,)
        ).fetchone() == (identifier,)


@pytest.mark.parametrize("history", ["key", "invite", "request"])
def test_cleanup_preserves_refused_person_with_history(store, administrator, applicant, history):
    account, identity = applicant
    refuse_old(store, administrator, account, identity)
    with store.connect(migration=True) as connection:
        if history == "key":
            connection.execute(
                "INSERT INTO api_keys(id, user_id, name, environment, secret_hash, scopes, expires_at) "
                "VALUES ('Abcdef123456', %s, 'Old', 'dev', decode(repeat('00', 32), 'hex'), ARRAY['catalog:read'], clock_timestamp() + interval '90 days')",
                (account.id,),
            )
        elif history == "invite":
            connection.execute(
                "INSERT INTO invites(id, token_hash, role, created_by, expires_at, used_by, used_at) "
                "VALUES (%s, decode(repeat('00', 32), 'hex'), 'reader', %s, clock_timestamp() + interval '1 day', %s, clock_timestamp())",
                (uuid4(), administrator, account.id),
            )
        else:
            connection.execute(
                "INSERT INTO access_requests(id, user_id, reason, status, decided_by, decided_at) VALUES (%s, %s, 'Other', 'refused', %s, clock_timestamp())",
                (uuid4(), account.id, administrator),
            )
    with store.connect() as connection:
        assert cleanup_refused(connection, request_id=uuid4()) == 1
        assert person(connection, account.id).status == "refused"


def test_user_pages_handle_timestamp_ties_and_full_page(store, administrator):
    with store.connect(migration=True) as connection:
        connection.execute(
            "INSERT INTO users(id, keycloak_subject, email, name, role, status, created_at) SELECT gen_random_uuid(), 'person-' || number, '', "
            "'', 'reader', 'pending', '2020-01-01'::timestamptz FROM generate_series(1, 205) AS number"
        )
    with store.connect() as connection:
        expected = [
            row[0] for row in connection.execute("SELECT id FROM users ORDER BY created_at, id")
        ]
        first = list_users(connection, administrator, limit=200)
        second = list_users(connection, administrator, cursor=first.next_cursor, limit=200)
        assert len(first.items) == 200 and second.next_cursor is None
        assert [item.id for item in first.items + second.items] == expected


def test_owner_key_read_never_selects_digest(store, administrator, owner):
    from ofl.cruzeiro.keys import KeyInfo  # noqa: PLC0415

    with store.connect() as connection:
        create(
            connection,
            owner,
            KeyRequest(name="Safe", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
    with store.connect(migration=True) as connection:
        connection.execute(
            sql.SQL("REVOKE SELECT ON api_keys FROM {}").format(sql.Identifier(store.serving_role))
        )
        connection.execute(
            sql.SQL("GRANT SELECT ({}) ON api_keys TO {}").format(
                sql.SQL(", ".join(KeyInfo.model_fields)), sql.Identifier(store.serving_role)
            )
        )
    with store.connect() as connection:
        assert list_owner_keys(connection, administrator).items[0].name == "Safe"
