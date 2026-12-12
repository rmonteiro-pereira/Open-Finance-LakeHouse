"""Every admission mutation rolls back when audit insertion fails."""

from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from ofl.cruzeiro.accounts import change_user, delete_account, sign_in
from ofl.cruzeiro.admission import AccessRequest, decide_request, request_access
from ofl.cruzeiro.invites import InviteRequest, accept_invite, create_invite, revoke_invite


@pytest.mark.parametrize(
    "operation", ["signin", "request", "decide", "invite", "accept", "revoke", "change", "delete"]
)
def test_audit_failure_undoes_admission(store, administrator, applicant, operation):
    account, identity = applicant
    with store.connect() as connection:
        identifier = uuid4()
        if operation != "request":
            identifier = request_access(
                connection,
                account.id,
                identity,
                AccessRequest(reason="Private"),
                request_id=uuid4(),
            )
        issued = create_invite(
            connection,
            administrator,
            InviteRequest(role="member"),
            store.settings,
            request_id=uuid4(),
        )
    if operation == "change":
        with store.connect() as connection:
            decide_request(connection, administrator, identifier, approve=True, request_id=uuid4())
    with store.connect(migration=True) as connection:
        connection.execute(
            sql.SQL("REVOKE INSERT ON audit_log FROM {}").format(sql.Identifier(store.serving_role))
        )
        before = [
            connection.execute("SELECT row_to_json(t) FROM " + table + " t ORDER BY id").fetchall()
            for table in ("users", "access_requests", "invites", "api_keys")
        ]
    with store.connect() as connection:
        operations = {
            "signin": lambda: sign_in(
                connection,
                identity.model_copy(update={"name": "Changed"}),
                store.settings,
                request_id=uuid4(),
            ),
            "request": lambda: request_access(
                connection, account.id, identity, AccessRequest(reason="Data"), request_id=uuid4()
            ),
            "decide": lambda: decide_request(
                connection, administrator, identifier, approve=True, request_id=uuid4()
            ),
            "invite": lambda: create_invite(
                connection,
                administrator,
                InviteRequest(role="reader"),
                store.settings,
                request_id=uuid4(),
            ),
            "accept": lambda: accept_invite(
                connection,
                account.id,
                identity,
                issued.credential.get_secret_value(),
                store.settings,
                request_id=uuid4(),
            ),
            "revoke": lambda: revoke_invite(
                connection, administrator, issued.invite.id, request_id=uuid4()
            ),
            "change": lambda: change_user(
                connection,
                administrator,
                account.id,
                role="member",
                status="active",
                request_id=uuid4(),
            ),
            "delete": lambda: delete_account(connection, account.id, request_id=uuid4()),
        }
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            operations[operation]()
    with store.connect(migration=True) as connection:
        after = [
            connection.execute("SELECT row_to_json(t) FROM " + table + " t ORDER BY id").fetchall()
            for table in ("users", "access_requests", "invites", "api_keys")
        ]
        assert after == before
