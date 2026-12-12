"""An invitation expiring during consumption keeps the same public failure."""

from uuid import uuid4

import pytest

from ofl.cruzeiro.invites import InviteRequest, InviteUnavailable, accept_invite, create_invite


def test_expiry_between_lookup_and_update_is_uniform(store, administrator, applicant):
    account, identity = applicant
    with store.connect() as connection:
        issued = create_invite(
            connection,
            administrator,
            InviteRequest(role="reader"),
            store.settings,
            request_id=uuid4(),
        )
    with store.connect(migration=True) as connection:
        connection.execute("ALTER TABLE invites DISABLE TRIGGER invite_single_use")
        connection.execute(
            "UPDATE invites SET expires_at = clock_timestamp() + interval '500 milliseconds' WHERE id = %s",
            (issued.invite.id,),
        )
        connection.execute("ALTER TABLE invites ENABLE TRIGGER invite_single_use")
        connection.execute(
            "CREATE FUNCTION delay_invite_use() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.6); RETURN NEW; END $$"
        )
        connection.execute(
            "CREATE TRIGGER delay_use BEFORE UPDATE ON invites FOR EACH ROW EXECUTE FUNCTION delay_invite_use()"
        )
    with store.connect() as connection:
        with pytest.raises(InviteUnavailable, match="^invite unavailable$"):
            accept_invite(
                connection,
                account.id,
                identity,
                issued.credential.get_secret_value(),
                store.settings,
                request_id=uuid4(),
            )
        assert (
            connection.execute(
                "SELECT used_at FROM invites WHERE id = %s", (issued.invite.id,)
            ).fetchone()[0]
            is None
        )
