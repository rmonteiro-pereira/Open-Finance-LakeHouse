"""Controlled waits across account and key transaction composition."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event
from time import monotonic, sleep
from uuid import uuid4

import pytest

from ofl.cruzeiro.accounts import delete_account, sign_in
from ofl.cruzeiro.identity import Identity
from ofl.cruzeiro.keys import KeyRequest, create


def test_key_then_account_uses_one_lock_order(store, owner):
    started = Event()
    backend = []

    def erase():
        with store.connect() as connection:
            backend.append(connection.info.backend_pid)
            started.set()
            delete_account(connection, owner, request_id=uuid4())

    with ThreadPoolExecutor(max_workers=1) as executor:
        with store.connect() as connection:
            create(
                connection,
                owner,
                KeyRequest(name="Data", scopes=("catalog:read",)),
                store.settings,
                request_id=uuid4(),
            )
            future = executor.submit(erase)
            try:
                assert started.wait(timeout=5)
                deadline = monotonic() + 5
                with store.connect(migration=True) as observer:
                    while monotonic() < deadline:
                        waiting = observer.execute(
                            "SELECT %s = ANY(pg_blocking_pids(%s))",
                            (connection.info.backend_pid, backend[0]),
                        ).fetchone()[0]
                        if waiting:
                            break
                        sleep(0.01)
                    else:
                        pytest.fail("second transaction did not block on the key transaction")
                refreshed = sign_in(
                    connection, Identity(subject=str(owner)), store.settings, request_id=uuid4()
                )
                assert refreshed.id == owner
            finally:
                connection.commit()
        future.result(timeout=5)


def test_direct_owner_changes_wait_before_reading_other_owners(
    store, administrator, admitted_applicant
):
    import psycopg  # noqa: PLC0415

    from ofl.cruzeiro.accounts import change_user  # noqa: PLC0415

    account, _ = admitted_applicant
    with store.connect() as connection:
        change_user(
            connection, administrator, account.id, role="owner", status="active", request_id=uuid4()
        )
    started = Event()
    backend = []

    def demote():
        with store.connect() as connection:
            backend.append(connection.info.backend_pid)
            started.set()
            connection.execute("UPDATE users SET role = 'reader' WHERE id = %s", (account.id,))

    with ThreadPoolExecutor(max_workers=1) as executor:
        with store.connect() as connection:
            connection.execute("UPDATE users SET role = 'reader' WHERE id = %s", (administrator,))
            future = executor.submit(demote)
            try:
                assert started.wait(timeout=5)
                deadline = monotonic() + 5
                with store.connect(migration=True) as observer:
                    while monotonic() < deadline:
                        waiting = observer.execute(
                            "SELECT %s = ANY(pg_blocking_pids(%s))",
                            (connection.info.backend_pid, backend[0]),
                        ).fetchone()[0]
                        if waiting:
                            break
                        assert not future.done(), "second owner changed without waiting"
                        sleep(0.01)
                    else:
                        pytest.fail("second owner change did not block")
            finally:
                connection.commit()
        with pytest.raises(psycopg.errors.CheckViolation):
            future.result(timeout=5)


def wait_for_blocker(store, holder, waiting_pid):
    """Observe the actual database wait before releasing the first transaction."""
    deadline = monotonic() + 5
    with store.connect(migration=True) as observer:
        while monotonic() < deadline:
            if observer.execute(
                "SELECT %s = ANY(pg_blocking_pids(%s))", (holder.info.backend_pid, waiting_pid)
            ).fetchone()[0]:
                return
            sleep(0.01)
    pytest.fail("second operation did not wait for the first transaction")


def test_invite_waits_for_creator_suspension(store, administrator, admitted_applicant):
    from ofl.cruzeiro.accounts import change_user  # noqa: PLC0415
    from ofl.cruzeiro.invites import (  # noqa: PLC0415
        InviteRequest,
        InviteUnavailable,
        accept_invite,
        create_invite,
    )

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
    started = Event()
    backend = []

    def accept():
        with store.connect() as connection:
            backend.append(connection.info.backend_pid)
            started.set()
            accept_invite(
                connection,
                account.id,
                identity,
                issued.credential.get_secret_value(),
                store.settings,
                request_id=uuid4(),
            )

    with ThreadPoolExecutor(max_workers=1) as executor:
        with store.connect() as connection:
            change_user(
                connection,
                account.id,
                administrator,
                role="owner",
                status="suspended",
                request_id=uuid4(),
            )
            future = executor.submit(accept)
            try:
                assert started.wait(5)
                wait_for_blocker(store, connection, backend[0])
            finally:
                connection.commit()
        with pytest.raises(InviteUnavailable):
            future.result(timeout=5)


def test_limits_wait_for_revocation(store, administrator, owner):
    from ofl.cruzeiro.keys import KeyLimits, KeyUnavailable, revoke  # noqa: PLC0415
    from ofl.cruzeiro.owner_operations import change_limits  # noqa: PLC0415

    with store.connect() as connection:
        key = create(
            connection,
            owner,
            KeyRequest(name="Data", scopes=("catalog:read",)),
            store.settings,
            request_id=uuid4(),
        ).key
    started = Event()
    backend = []

    def change():
        with store.connect() as connection:
            backend.append(connection.info.backend_pid)
            started.set()
            change_limits(
                connection,
                administrator,
                key.id,
                KeyLimits(requests_per_minute=1, requests_per_day=1, files_per_hour=1),
                request_id=uuid4(),
            )

    with ThreadPoolExecutor(max_workers=1) as executor:
        with store.connect() as connection:
            revoke(connection, owner, key.id, request_id=uuid4())
            future = executor.submit(change)
            try:
                assert started.wait(5)
                wait_for_blocker(store, connection, backend[0])
            finally:
                connection.commit()
        with pytest.raises(KeyUnavailable):
            future.result(timeout=5)


def test_cleanup_waits_for_new_request(store, administrator, applicant):
    from ofl.cruzeiro.accounts import person  # noqa: PLC0415
    from ofl.cruzeiro.admission import (  # noqa: PLC0415
        AccessRequest,
        cleanup_refused,
        request_access,
    )
    from tests.cruzeiro.test_owner_operations import refuse_old  # noqa: PLC0415

    account, identity = applicant
    refuse_old(store, administrator, account, identity)
    started = Event()
    backend = []

    def cleanup():
        with store.connect() as connection:
            backend.append(connection.info.backend_pid)
            started.set()
            return cleanup_refused(connection, request_id=uuid4())

    with ThreadPoolExecutor(max_workers=1) as executor:
        with store.connect() as connection:
            request_access(
                connection, account.id, identity, AccessRequest(reason="Again"), request_id=uuid4()
            )
            future = executor.submit(cleanup)
            try:
                assert started.wait(5)
                wait_for_blocker(store, connection, backend[0])
            finally:
                connection.commit()
        assert future.result(timeout=5) == 1
    with store.connect() as connection:
        assert person(connection, account.id).status == "pending"
