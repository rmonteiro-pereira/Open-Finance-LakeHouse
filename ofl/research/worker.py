"""One-shot/continuous leased worker; no imports or OCR in HTTP request handlers."""

import threading
import time

from ofl.platform.metrics import record_research_disk, record_research_inputs_aside

from .archive import import_archive
from .db import uid
from .imports import import_quotes
from .processing import PAGE_SPACE_BYTES, process_asset
from .storage import StorageFull

FULL_DISK_WAIT_SECONDS = 15 * 60


def report_disk_space(db, store):
    """Raise the alert while a document waits for space or one more page does not fit, and clear it otherwise.

    A large original can wait although a page still fits.
    """
    try:
        store.check_space(PAGE_SPACE_BYTES)
        full = db.has_postponed("process_asset")
    except StorageFull:
        full = True
    record_research_disk(full=full)


def build_observations(db, store):
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake

    from .db import uid

    schema = pa.schema(
        [
            ("id", pa.string()),
            ("candidate_id", pa.string()),
            ("revision", pa.int32()),
            ("date", pa.date32()),
            ("date_end", pa.date32()),
            ("date_precision", pa.string()),
            ("date_text", pa.string()),
            ("subject", pa.string()),
            ("market", pa.string()),
            ("metric", pa.string()),
            ("value", pa.decimal128(38, 12)),
            ("unit", pa.string()),
            ("currency", pa.string()),
            ("evidence", pa.string()),
        ]
    )
    import json

    with db.connect() as con:
        con.execute("SELECT pg_advisory_xact_lock(hashtext('ofl-research-observations'))")
        # Immutable release URI avoids rollback ambiguity across concurrent reviews.
        release = uid()
        uri = str(store.path(f"silver/historical/{release}"))
        count = 0
        with con.cursor(name="approved_observations") as cursor:
            cursor.execute("SELECT * FROM observations WHERE active ORDER BY id")

            def batches():
                nonlocal count
                while rows := cursor.fetchmany(db.settings.batch_rows):
                    store.check_space()
                    for row in rows:
                        row.pop("active")
                        row["evidence"] = json.dumps(row["evidence"])
                    count += len(rows)
                    yield from pa.Table.from_pylist(rows, schema=schema).to_batches()

            write_deltalake(uri, pa.RecordBatchReader.from_batches(schema, batches()))
        con.execute(
            "INSERT INTO releases(id,kind,delta_uri,delta_version) VALUES (%s,'observations',%s,%s)",
            (release, uri, DeltaTable(uri).version()),
        )
        con.execute(
            """INSERT INTO pointers(kind,release_id) VALUES ('observations',%s)
            ON CONFLICT(kind) DO UPDATE SET release_id=excluded.release_id""",
            (release,),
        )
    return {"release": release, "observations": count}


def execute(db, store, job, heartbeat):
    if job["kind"] == "research_check":
        from .workspaces import has_research_access, rerun

        actor = job["payload"]["owner"]
        if not has_research_access(db.settings.roles, actor):
            raise ValueError("scheduled check owner has no research access")
        return rerun(db, store, actor, job["payload"]["workspace_id"])
    payload = job["payload"]
    if job["kind"] == "import":
        rows = db.rows("SELECT source FROM imports WHERE id=%s", (payload["import_id"],))
        if not rows:
            raise ValueError("unknown import")
        if rows[0]["source"] == "b3_cotahist":
            return import_quotes(db, store, payload["import_id"], heartbeat)
        return import_archive(db, store, payload["import_id"], heartbeat)
    if job["kind"] == "library_sync":
        if payload["kind"] == "macro":
            from .macro import sync_macro

            return sync_macro(db, store)
        from .library import sync_library

        return sync_library(
            db,
            store,
            payload["kind"],
            limit=payload.get("limit", 20),
            collection=payload.get("collection"),
            heartbeat=heartbeat,
            retry_refused=payload.get("retry_refused", False),
        )
    if job["kind"] == "process_asset":
        return process_asset(db, store, payload["asset_id"], heartbeat)
    if job["kind"] == "build_observations":
        return build_observations(db, store)
    if job["kind"] == "embed":
        from .search import embed_pending

        return embed_pending(db, payload.get("limit", 1000), heartbeat)
    if job["kind"] == "export":
        from .query import export_quotes

        return export_quotes(db, store, job["id"], payload)
    if job["kind"] == "pipeline":
        from .orchestration import trigger

        return trigger(db.settings, payload["dag"], job["id"])
    raise ValueError("job kind not allowlisted")


LANES = {
    "all": None,
    "default": [
        "import",
        "library_sync",
        "process_asset",
        "build_observations",
        "export",
        "pipeline",
    ],
    "embedding": ["embed"],
    "checks": ["research_check"],
}


def run_once(db, store, *, lane="all"):
    if lane not in LANES:
        raise ValueError("unknown worker lane")
    with db.connect() as guard:
        # Legacy/all workers exclude all named lanes. Named lanes may run together,
        # with one worker per lane; Delta/import work remains serial in default.
        lock = "pg_try_advisory_xact_lock" if lane == "all" else "pg_try_advisory_xact_lock_shared"
        acquired = guard.execute(
            f"SELECT {lock}(hashtext('ofl-research-worker')) AS acquired"
        ).fetchone()["acquired"]
        if acquired:
            acquired = guard.execute(
                "SELECT pg_try_advisory_xact_lock(hashtext(%s)) AS acquired",
                ("ofl-research-worker:" + lane,),
            ).fetchone()["acquired"]
        if not acquired:
            return False
        return _run_claimed(db, store, LANES[lane], guard=guard)


def _run_claimed(db, store, kinds=None, *, guard=None):
    owner = uid()
    job = db.claim(owner, kinds)
    if not job:
        return False
    stop = threading.Event()
    lease_errors = []

    def heartbeat(progress=None):
        if lease_errors:
            raise RuntimeError("lease heartbeat failed") from lease_errors[0]
        if guard is not None:
            guard.execute("SELECT 1")  # keep the advisory-lock transaction alive
        db.heartbeat(job["id"], owner, progress)

    def keep_lease():
        while not stop.wait(db.settings.lease_seconds / 3):
            try:
                heartbeat()
            except Exception as exc:
                lease_errors.append(exc)
                return

    thread = threading.Thread(target=keep_lease, daemon=True)
    thread.start()
    try:
        result = execute(db, store, job, heartbeat)
        heartbeat({"result": result})
        db.finish(job["id"], owner)
    except Exception as exc:
        message = f"{type(exc).__name__}: {exc}"[:2000]
        # Nothing else would try this document again. A schedule or a person asks again for the other kinds.
        if isinstance(exc, StorageFull) and job["kind"] == "process_asset":
            db.postpone(job["id"], owner, message, FULL_DISK_WAIT_SECONDS)
            with db.connect() as con:
                con.execute(
                    "UPDATE assets SET state='queued',error=%s WHERE id=%s",
                    (message, job["payload"]["asset_id"]),
                )
            return True
        db.finish(job["id"], owner, message)
        with db.connect() as con:
            if job["kind"] == "import":
                con.execute(
                    "UPDATE imports SET state='failed',error=%s WHERE id=%s AND state!='published'",
                    (message, job["payload"]["import_id"]),
                )
            if job["kind"] == "process_asset":
                con.execute(
                    "UPDATE assets SET state='failed',error=%s WHERE id=%s",
                    (message, job["payload"]["asset_id"]),
                )
    finally:
        stop.set()
        thread.join(timeout=5)
        if job["kind"] == "library_sync":
            from .library import inputs_aside

            record_research_inputs_aside(len(inputs_aside(db)))
        # The library sync runs on a schedule, so the alert is kept up to date even with no document waiting.
        if job["kind"] in {"library_sync", "process_asset"}:
            report_disk_space(db, store)
    return True


def run(db, store, *, once=False, drain=False, lane="all"):
    if lane not in LANES:
        raise ValueError("unknown worker lane")
    while True:
        from .workspaces import schedule_due

        if lane in {"all", "checks"}:
            schedule_due(db)
        found = run_once(db, store, lane=lane)
        if once or (drain and not found):
            return
        if not found:
            time.sleep(5)
