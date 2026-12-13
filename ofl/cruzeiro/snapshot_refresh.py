"""Application-owned snapshot refresh and expired rate-window maintenance."""

from datetime import UTC, datetime
from threading import Event, Thread
from time import monotonic
from uuid import uuid4

import psycopg

from ofl.platform.logging import get_logger

from .admission import cleanup_refused
from .config import DatabaseSettings
from .rates import prune_windows
from .snapshot import SnapshotReader
from .snapshot_contract import SnapshotError

log = get_logger(__name__)
REFRESH_SECONDS = 300
FIRST_LOAD_RETRY_SECONDS = 15
PRUNE_SECONDS = 3600


class SnapshotRefresh:
    """Run one daemon worker, and join it when the application shuts down."""

    def __init__(self, reader: SnapshotReader, database: DatabaseSettings):
        self.reader = reader
        self.database = database
        self._stop = Event()
        self._thread: Thread | None = None

    def start(self) -> None:
        """Start refreshing immediately; repeated starts never create extra workers."""
        if self._thread is not None:
            raise RuntimeError("snapshot refresh worker already started")
        self._thread = Thread(target=self._run, name="cruzeiro-snapshot", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Cancel HTTP streaming, wake the worker and wait for its exit."""
        self._stop.set()
        self.reader.cancel_refresh()
        if self._thread is not None:
            self._thread.join()

    def _prune(self) -> None:
        with psycopg.connect(
            self.database.database_url.get_secret_value(),
            connect_timeout=3,
            options="-c statement_timeout=5000 -c lock_timeout=3000",
        ) as connection:
            prune_windows(connection, before=datetime.now(UTC))

    def _cleanup_refused(self) -> None:
        with psycopg.connect(
            self.database.database_url.get_secret_value(),
            connect_timeout=3,
            options="-c statement_timeout=5000 -c lock_timeout=3000",
        ) as connection:
            cleanup_refused(connection, request_id=uuid4())

    def _refresh_wait(self) -> int:
        """Retry soon while nothing is loaded, because the service cannot answer until then."""
        try:
            self.reader.acquire()
        except LookupError:
            return FIRST_LOAD_RETRY_SECONDS
        return REFRESH_SECONDS

    def _run(self) -> None:
        next_refresh = monotonic()
        next_prune = monotonic() + PRUNE_SECONDS
        while not self._stop.is_set():
            now = monotonic()
            if now >= next_refresh:
                try:
                    self.reader.refresh()
                except SnapshotError as exc:
                    log.warning(
                        "cruzeiro_snapshot_refresh_refused", reason=str(exc.__cause__ or exc)
                    )
                next_refresh = monotonic() + self._refresh_wait()
            if self._stop.is_set():
                return
            if now >= next_prune:
                try:
                    self._prune()
                except Exception as exc:  # noqa: BLE001 - maintenance must never stop refresh
                    log.warning("cruzeiro_rate_prune_failed", error=type(exc).__name__)
                try:
                    self._cleanup_refused()
                except Exception as exc:  # noqa: BLE001 - maintenance must never stop refresh
                    log.warning("cruzeiro_refusal_cleanup_failed", error=type(exc).__name__)
                next_prune = monotonic() + PRUNE_SECONDS
            self._stop.wait(max(0, min(next_refresh, next_prune) - monotonic()))
