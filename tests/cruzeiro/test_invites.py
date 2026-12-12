# ruff: noqa: PLR2004
"""Admission entry points against real PostgreSQL and separate-connection races."""

from datetime import timedelta
from uuid import uuid4

import pytest
from test_admission import race

from ofl.cruzeiro.accounts import (
    AdmissionDenied,
    change_user,
    person,
)
from ofl.cruzeiro.admission import AccessRequest, request_access
from ofl.cruzeiro.identity import Identity
from ofl.cruzeiro.invites import (
    InviteRequest,
    InviteUnavailable,
    accept_invite,
    create_invite,
    list_invites,
    revoke_invite,
)


def test_invite_single_use_binding_and_pending_closure(store, administrator, applicant):
    account, identity = applicant
    with store.connect() as connection:
        request_access(
            connection, account.id, identity, AccessRequest(reason="Data"), request_id=uuid4()
        )
        issued = create_invite(
            connection,
            administrator,
            InviteRequest(role="member", email="PERSON@EXAMPLE.TEST"),
            store.settings,
            request_id=uuid4(),
        )
        assert issued.invite.expires_at - issued.invite.created_at == timedelta(days=7)
        digest = bytes(connection.execute("SELECT token_hash FROM invites").fetchone()[0])
        assert issued.credential.get_secret_value().encode() not in digest
        with pytest.raises(InviteUnavailable):
            accept_invite(
                connection,
                account.id,
                identity.model_copy(update={"email": "other@example.test"}),
                issued.credential.get_secret_value(),
                store.settings,
                request_id=uuid4(),
            )
    results = race(
        store,
        lambda connection, _: accept_invite(
            connection,
            account.id,
            identity,
            issued.credential.get_secret_value(),
            store.settings,
            request_id=uuid4(),
        ),
    )
    assert results.count(InviteUnavailable) == 1
    with store.connect() as connection:
        assert (person(connection, account.id).role, person(connection, account.id).status) == (
            "member",
            "active",
        )
        assert connection.execute("SELECT status FROM access_requests").fetchone()[0] == "approved"
        assert list_invites(connection, administrator)[0].used_by == account.id


def test_invites_uniform_unavailability_and_no_demotion(store, administrator, admitted_applicant):
    account, identity = admitted_applicant
    with store.connect() as connection:
        change_user(
            connection,
            administrator,
            account.id,
            role="member",
            status="active",
            request_id=uuid4(),
        )
        issued = create_invite(
            connection,
            administrator,
            InviteRequest(role="reader"),
            store.settings,
            request_id=uuid4(),
        )
        accept_invite(
            connection,
            account.id,
            identity,
            issued.credential.get_secret_value(),
            store.settings,
            request_id=uuid4(),
        )
        assert person(connection, account.id).role == "member"
        revoked = create_invite(
            connection,
            administrator,
            InviteRequest(role="reader"),
            store.settings,
            request_id=uuid4(),
        )
        revoke_invite(connection, administrator, revoked.invite.id, request_id=uuid4())
        expired = create_invite(
            connection,
            administrator,
            InviteRequest(role="reader"),
            store.settings,
            request_id=uuid4(),
        )
    with store.connect(migration=True) as connection:
        connection.execute("ALTER TABLE invites DISABLE TRIGGER invite_single_use")
        connection.execute(
            "UPDATE invites SET created_at = statement_timestamp() - interval '8 days', expires_at = statement_timestamp() - interval '1 day' WHERE id = %s",
            (expired.invite.id,),
        )
        connection.execute("ALTER TABLE invites ENABLE TRIGGER invite_single_use")
    with store.connect() as connection:
        for token in (
            "unknown",
            issued.credential.get_secret_value(),
            revoked.credential.get_secret_value(),
            expired.credential.get_secret_value(),
        ):
            with pytest.raises(InviteUnavailable, match="^invite unavailable$"):
                accept_invite(
                    connection, account.id, identity, token, store.settings, request_id=uuid4()
                )
        change_user(
            connection,
            administrator,
            account.id,
            role="member",
            status="suspended",
            request_id=uuid4(),
        )
        with pytest.raises(AdmissionDenied):
            accept_invite(
                connection, account.id, identity, "unknown", store.settings, request_id=uuid4()
            )


def test_invite_entropy_domain_and_verified_email(store, administrator, applicant, monkeypatch):
    import base64  # noqa: PLC0415
    import hmac  # noqa: PLC0415

    account, identity = applicant
    requested = []
    raw = b"a" * 32
    credential = base64.urlsafe_b64encode(raw).decode().rstrip("=")

    def generate(size):
        requested.append(size)
        return credential

    monkeypatch.setattr("ofl.cruzeiro.invites.secrets.token_urlsafe", generate)
    with store.connect() as connection:
        issued = create_invite(
            connection,
            administrator,
            InviteRequest(role="reader"),
            store.settings,
            request_id=uuid4(),
        )
        assert requested == [32]
        digest = bytes(
            connection.execute(
                "SELECT token_hash FROM invites WHERE id = %s", (issued.invite.id,)
            ).fetchone()[0]
        )
        expected = hmac.digest(
            store.settings.key_pepper.get_secret_value().encode(),
            b"cruzeiro:invite:v1\x00" + credential.encode(),
            "sha256",
        )
        assert digest == expected
        for invalid in (
            identity.model_copy(update={"email_verified": False}),
            identity.model_copy(update={"subject": "someone-else"}),
        ):
            with pytest.raises(AdmissionDenied):
                accept_invite(
                    connection, account.id, invalid, credential, store.settings, request_id=uuid4()
                )
        owner_identity = Identity(
            subject="configured-owner", email="owner@example.test", email_verified=True
        )
        accept_invite(
            connection,
            administrator,
            owner_identity,
            credential,
            store.settings,
            request_id=uuid4(),
        )
        assert person(connection, administrator).role == "owner"
