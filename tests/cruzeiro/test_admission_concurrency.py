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


def test_direct_owner_changes_wait_before_reading_other_owners(store, administrator, applicant):
    import psycopg  # noqa: PLC0415

    from ofl.cruzeiro.accounts import change_user  # noqa: PLC0415

    account, _ = applicant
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
