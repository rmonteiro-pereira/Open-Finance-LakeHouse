# ruff: noqa: PLR2004
"""Admission entry points against real PostgreSQL and separate-connection races."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from pydantic import ValidationError

from ofl.cruzeiro.accounts import (
    AdmissionConflict,
    AdmissionDenied,
    change_user,
    delete_account,
    person,
    sign_in,
)
from ofl.cruzeiro.admission import AccessRequest, decide_request, request_access
from ofl.cruzeiro.identity import Identity
from ofl.cruzeiro.invites import (
    InviteRequest,
    InviteUnavailable,
    create_invite,
    list_invites,
)
from ofl.cruzeiro.keys import KeyRequest, create, verify


def race(store, operation):
    """Start two independently committed transactions at the same entry point."""
    barrier = Barrier(2)

    def run(index):
        with store.connect() as connection:
            barrier.wait(timeout=10)
            try:
                return operation(connection, index)
            except (AdmissionConflict, InviteUnavailable, psycopg.errors.CheckViolation) as exc:
                return type(exc)

    with ThreadPoolExecutor(max_workers=2) as executor:
        return list(executor.map(run, range(2)))


def test_sign_in_concurrent_bootstrap_and_refresh(store):
    identity = Identity(subject="configured-owner", email="old@example.test", name="Old")
    results = race(
        store,
        lambda connection, _: sign_in(connection, identity, store.settings, request_id=uuid4()),
    )
    assert results[0].id == results[1].id
    assert results[0].role == "owner" and results[0].status == "active"
    with store.connect() as connection:
        refreshed = sign_in(
            connection,
            identity.model_copy(update={"name": "New", "email": "new@example.test"}),
            store.settings,
            request_id=uuid4(),
        )
        visitor = sign_in(
            connection, Identity(subject="visitor"), store.settings, request_id=uuid4()
        )
        assert (refreshed.name, refreshed.email) == ("New", "new@example.test")
        assert (visitor.role, visitor.status) == ("reader", "pending")
        assert connection.execute("SELECT count(*) FROM users").fetchone()[0] == 2


def test_owner_history_survives_deleted_bootstrap(store, administrator, admitted_applicant):
    account, identity = admitted_applicant
    with store.connect() as connection:
        change_user(
            connection, administrator, account.id, role="owner", status="active", request_id=uuid4()
        )
        delete_account(connection, administrator, request_id=uuid4())
        reborn = sign_in(
            connection, Identity(subject="configured-owner"), store.settings, request_id=uuid4()
        )
        assert reborn.id != administrator
        assert (reborn.role, reborn.status) == ("reader", "pending")


def test_access_request_validation_and_account_eligibility(store, administrator, applicant):
    account, identity = applicant
    for reason in ("", "x" * 1001):
        with pytest.raises(ValidationError):
            AccessRequest(reason=reason)
    with store.connect() as connection:
        for bad_identity in (
            identity.model_copy(update={"email_verified": False}),
            identity.model_copy(update={"subject": "another"}),
            identity.model_copy(update={"email": ""}),
        ):
            with pytest.raises(AdmissionDenied):
                request_access(
                    connection,
                    account.id,
                    bad_identity,
                    AccessRequest(reason="Data"),
                    request_id=uuid4(),
                )
        identifier = request_access(
            connection, account.id, identity, AccessRequest(reason="Data"), request_id=uuid4()
        )
        decide_request(connection, administrator, identifier, approve=True, request_id=uuid4())
        change_user(
            connection,
            administrator,
            account.id,
            role="reader",
            status="active",
            request_id=uuid4(),
        )
        with pytest.raises(AdmissionDenied):
            request_access(
                connection, account.id, identity, AccessRequest(reason="Data"), request_id=uuid4()
            )
        change_user(
            connection,
            administrator,
            account.id,
            role="reader",
            status="suspended",
            request_id=uuid4(),
        )
        with pytest.raises(AdmissionDenied):
            request_access(
                connection, account.id, identity, AccessRequest(reason="Data"), request_id=uuid4()
            )


def test_pending_request_race_and_refusal_cooldown(store, administrator, applicant):
    account, identity = applicant
    results = race(
        store,
        lambda connection, _: request_access(
            connection, account.id, identity, AccessRequest(reason="x" * 1000), request_id=uuid4()
        ),
    )
    assert results.count(AdmissionConflict) == 1
    identifier = next(item for item in results if item != AdmissionConflict)
    with store.connect() as connection:
        decide_request(connection, administrator, identifier, approve=False, request_id=uuid4())
        assert person(connection, account.id).status == "refused"
        with pytest.raises(AdmissionConflict):
            request_access(
                connection, account.id, identity, AccessRequest(reason="Again"), request_id=uuid4()
            )
    # Aging a refusal models time passing without weakening the installed trigger.
    with store.connect(migration=True) as connection:
        connection.execute("ALTER TABLE access_requests DISABLE TRIGGER request_decision_once")
        connection.execute(
            "UPDATE access_requests SET decided_at = clock_timestamp() - interval '30 days' WHERE id = %s",
            (identifier,),
        )
        connection.execute("ALTER TABLE access_requests ENABLE TRIGGER request_decision_once")
    with store.connect() as connection:
        assert (
            request_access(
                connection, account.id, identity, AccessRequest(reason="Again"), request_id=uuid4()
            )
            != identifier
        )


def test_concurrent_opposite_decisions_are_once(store, administrator, applicant):
    account, identity = applicant
    with store.connect() as connection:
        identifier = request_access(
            connection, account.id, identity, AccessRequest(reason="Data"), request_id=uuid4()
        )
    results = race(
        store,
        lambda connection, index: decide_request(
            connection,
            administrator,
            identifier,
            approve=bool(index),
            role="member",
            request_id=uuid4(),
        ),
    )
    assert results.count(AdmissionConflict) == 1
    with store.connect() as connection:
        status = connection.execute(
            "SELECT status FROM access_requests WHERE id = %s", (identifier,)
        ).fetchone()[0]
        current = person(connection, account.id)
        assert (current.status, current.role) == (
            ("active", "member") if status == "approved" else ("refused", "reader")
        )
        assert (
            connection.execute(
                "SELECT count(*) FROM audit_log WHERE action IN ('request.approved', 'request.refused')"
            ).fetchone()[0]
            == 1
        )


def test_last_active_owner_concurrent_changes(store, administrator, admitted_applicant):
    account, _ = admitted_applicant
    with store.connect() as connection:
        change_user(
            connection, administrator, account.id, role="owner", status="active", request_id=uuid4()
        )
    owners = [administrator, account.id]
    results = race(
        store,
        lambda connection, index: change_user(
            connection,
            owners[index],
            owners[index],
            role="reader",
            status="active",
            request_id=uuid4(),
        ),
    )
    assert results.count(psycopg.errors.CheckViolation) == 1
    with store.connect() as connection:
        assert (
            connection.execute(
                "SELECT count(*) FROM users WHERE role = 'owner' AND status = 'active'"
            ).fetchone()[0]
            == 1
        )


def test_suspension_and_erasure_stop_keys_and_allow_new_identity(store, administrator, applicant):
    account, identity = applicant
    with store.connect() as connection:
        identifier = request_access(
            connection,
            account.id,
            identity,
            AccessRequest(reason="Private reason"),
            request_id=uuid4(),
        )
        decide_request(connection, administrator, identifier, approve=True, request_id=uuid4())
        change_user(
            connection,
            administrator,
            account.id,
            role="member",
            status="active",
            request_id=uuid4(),
        )
        issued = create(
            connection,
            account.id,
            KeyRequest(name="Data", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        )
        change_user(
            connection,
            administrator,
            account.id,
            role="member",
            status="suspended",
            request_id=uuid4(),
        )
        assert verify(connection, issued.credential.get_secret_value(), store.settings) is None
        change_user(
            connection,
            administrator,
            account.id,
            role="member",
            status="active",
            request_id=uuid4(),
        )
        assert verify(connection, issued.credential.get_secret_value(), store.settings) is not None
        delete_account(connection, account.id, request_id=uuid4())
        erased = person(connection, account.id)
        assert (erased.email, erased.name, erased.status) == ("", "", "deleted")
        assert erased.keycloak_subject != identity.subject
        assert (
            connection.execute(
                "SELECT reason FROM access_requests WHERE user_id = %s", (account.id,)
            ).fetchone()[0]
            == ""
        )
        assert (
            connection.execute(
                "SELECT revoked_at FROM api_keys WHERE id = %s", (issued.key.id,)
            ).fetchone()[0]
            is not None
        )
        replacement = sign_in(connection, identity, store.settings, request_id=uuid4())
        assert replacement.id != account.id and replacement.status == "pending"


def test_actor_authorization_rechecked(store, administrator, admitted_applicant):
    account, _ = admitted_applicant
    with store.connect() as connection:
        for operation in (
            lambda: change_user(
                connection,
                account.id,
                administrator,
                role="reader",
                status="active",
                request_id=uuid4(),
            ),
            lambda: create_invite(
                connection,
                account.id,
                InviteRequest(role="member"),
                store.settings,
                request_id=uuid4(),
            ),
            lambda: list_invites(connection, account.id),
        ):
            with pytest.raises(AdmissionDenied):
                operation()
        change_user(
            connection, administrator, account.id, role="owner", status="active", request_id=uuid4()
        )
        change_user(
            connection,
            administrator,
            account.id,
            role="owner",
            status="suspended",
            request_id=uuid4(),
        )
        with pytest.raises(AdmissionDenied):
            create_invite(
                connection,
                account.id,
                InviteRequest(role="reader"),
                store.settings,
                request_id=uuid4(),
            )


def test_first_visitor_is_never_elected(store):
    with store.connect() as connection:
        visitor = sign_in(
            connection, Identity(subject="visitor"), store.settings, request_id=uuid4()
        )
        assert visitor.role == "reader" and visitor.status == "pending"
        assert not connection.execute("SELECT owner_existed FROM admission_state").fetchone()[0]
