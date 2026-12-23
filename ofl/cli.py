"""``ofl`` command-line entrypoint.

Examples:
    ofl ingest --series selic
    ofl ingest --domain rates
    ofl ingest                 # all active series
    ofl publish                # public snapshot of gold, to OFL_PUBLISH_*
    ofl registry               # list the registry
    ofl expected-series        # tell the alert service which series must be collected
"""

from __future__ import annotations

import argparse

from ofl.cruzeiro.cli import configure as configure_cruzeiro
from ofl.platform.logging import configure_logging, get_logger
from ofl.registry import load_registry

log = get_logger("ofl.cli")


def _ingest(args: argparse.Namespace) -> int:
    from ofl.ingestion import run_ingestion
    from ofl.platform.http import SourceRefusedError, ingest_command
    from ofl.platform.metrics import record_ingest_failure
    from ofl.quality.contracts import ContractBreach

    reg = load_registry()
    if args.series:
        targets = [reg.series[args.series]]
    elif args.domain:
        targets = [s for s in reg.by_domain(args.domain) if s.is_active]
    else:
        targets = reg.active()

    results = []
    failures = []
    refused_handlers = set()
    with ingest_command(reg.request_limits, targets):
        for series in targets:
            try:
                if series.handler in refused_handlers:
                    raise SourceRefusedError(f"{series.key}: not asked for, its source refused an earlier series")
                results.append(run_ingestion(series))
            except Exception as exc:  # one series must not stop the others
                failures.append(exc)
                if isinstance(exc, SourceRefusedError):
                    refused_handlers.add(series.handler)
                log.exception("ingest_series_failed", series=series.key, reason=type(exc).__name__)
                # A one-series task is reported by its Airflow callback; over several series the callback knows only
                # the command. A contract breach has already raised its own alert.
                if not args.series and not isinstance(exc, ContractBreach):
                    record_ingest_failure(series, reason=type(exc).__name__)
    landed = sum(1 for r in results if not r.get("skipped"))
    log.info("ingest_done", requested=len(targets), landed=landed, failed=len(failures))
    if failures:
        raise failures[0]
    return 0


def _silver(_args: argparse.Namespace) -> int:
    from ofl.platform.spark import build_spark_session
    from ofl.transform.spark.silver import run_silver

    spark = build_spark_session("ofl-silver")
    try:
        result = run_silver(spark)
        log.info("silver_done", merged=result.get("merged"))
    finally:
        spark.stop()
    return 0


def _gold(args: argparse.Namespace) -> int:
    from ofl.transform.gold.runner import run_gold

    result = run_gold(write=not args.dry_run)
    log.info("gold_done", marts=result)
    return 0


def _publish(args: argparse.Namespace) -> int:
    from ofl.publish import PublishError, run_publish

    try:
        manifest = run_publish(run_id=args.run_id, keep=args.keep)
    except PublishError as exc:
        log.error("publish_failed", error=str(exc))
        return 1
    log.info(
        "publish_snapshot",
        run_id=manifest["run_id"],
        marts=[m["name"] for m in manifest["marts"]],
        skipped={s["name"]: s["reason"] for s in manifest["skipped"]},
    )
    return 0


def _stream_produce(args: argparse.Namespace) -> int:
    from ofl.streaming.producer import run_producer

    symbols = [s for s in (args.symbols or "").split(",") if s.strip()] or None
    run_producer(symbols, max_seconds=args.max_seconds, max_events=args.max_events)
    return 0


def _run_seconds(args: argparse.Namespace) -> float | None:
    """``--seconds`` means "cap this run"; ``Trigger.AvailableNow`` ends by itself.

    So an unspecified ``--seconds`` under ``--available-now`` is *no cap* rather
    than the continuous mode's 120s default — otherwise a backlog larger than two
    minutes would be silently truncated mid-drain.
    """
    if args.seconds is not None:
        return args.seconds
    return None if args.available_now else 120.0


def _stream_bronze(args: argparse.Namespace) -> int:
    from ofl.streaming.bronze import build_streaming_session, run_bronze_stream

    spark = build_streaming_session()
    try:
        result = run_bronze_stream(
            spark,
            seconds=_run_seconds(args),
            trigger_interval=args.trigger,
            available_now=args.available_now,
        )
        log.info(
            "stream_bronze_done",
            batches=result["batches"],
            bronze_rows=result["bronze_rows"],
            dead_rows=result["dead_rows"],
        )
    finally:
        spark.stop()
    return 0


def _stream_silver(args: argparse.Namespace) -> int:
    from ofl.streaming.bronze import build_streaming_session
    from ofl.streaming.silver import run_silver_stream

    spark = build_streaming_session("ofl-streaming-silver")
    try:
        result = run_silver_stream(
            spark,
            seconds=_run_seconds(args),
            trigger_interval=args.trigger,
            available_now=args.available_now,
            window=args.window,
            watermark=args.watermark,
        )
        log.info(
            "stream_silver_done",
            batches=result["batches"],
            windows=result["windows"],
            dropped_late=result["dropped_late"],
        )
    finally:
        # The snapshot reads the table back with delta-rs, deliberately *after* the
        # session is gone: an independent reader observing committed state.
        spark.stop()
    if args.snapshot:
        _write_stream_snapshot(result, name=args.snapshot)
    return 0


def _write_stream_snapshot(result: dict, *, name: str) -> None:
    from ofl.streaming.metrics import snapshot, write_snapshot

    write_snapshot(snapshot(result, mode=result.get("mode", "unknown")), name=name)


def _stream_mart(args: argparse.Namespace) -> int:
    from ofl.streaming.mart import build_nrt_mart

    result = build_nrt_mart()
    log.info("stream_mart_done", **result)
    return 0


def _stream_snapshot(args: argparse.Namespace) -> int:
    """Table-only snapshot: no run, just what the silver table looks like now."""
    from ofl.streaming.metrics import snapshot, write_snapshot

    write_snapshot(snapshot(None, mode="observe"), name=args.name)
    return 0


def _registry(_args: argparse.Namespace) -> int:
    reg = load_registry()
    for domain in reg.domains():
        members = ", ".join(s.key for s in reg.by_domain(domain))
        log.info("registry_domain", domain=domain, series=members)
    return 0


def _expected_series(_args: argparse.Namespace) -> int:
    from ofl.platform.metrics import push_expected_series

    push_expected_series(load_registry().active())
    return 0


def _letters(args: argparse.Namespace) -> int:
    from ofl.documents import letters, store
    from ofl.documents.http import PoliteClient
    from ofl.documents.sources import load_managers
    from ofl.platform.http import RequestLimitExceeded

    managers = load_managers()
    if args.manager:
        managers = [m for m in managers if m.id in set(args.manager)]
        if not managers:
            log.error("letters_unknown_manager", asked=args.manager)
            return 2
    backend = store.default_backend()
    if args.action == "coverage":
        rows = letters.coverage(managers, backend)
        for row in rows:
            log.info("letters_coverage", **row)
        with_letters = sum(1 for r in rows if r["letters"])
        log.info(
            "letters_coverage_total",
            managers=len(rows),
            managers_with_letters=with_letters,
            letters=sum(r["letters"] for r in rows),
            bytes=sum(r["bytes"] for r in rows),
        )
        return 0
    limits = load_registry().request_limits.for_letters(downloads=args.limit)
    client = PoliteClient(min_interval=args.interval, limits=limits)
    failed = 0
    refused = 0
    for manager in managers:
        try:
            letters.collect_manager(
                manager, backend=backend, client=client, limit=args.limit, dry_run=args.dry_run
            )
        except RequestLimitExceeded:
            refused += 1
            log.exception("letters_request_limit", manager=manager.id)
        except Exception:  # one manager's site must not stop the others
            failed += 1
            log.exception("letters_manager_failed", manager=manager.id)
    return 1 if refused or failed == len(managers) else 0


def _news(args: argparse.Namespace) -> int:
    from ofl.documents import news, store
    from ofl.documents.http import PoliteClient
    from ofl.platform.http import RequestLimitExceeded

    sources = [s for s in news.load_sources() if s.enabled]
    if args.source:
        sources = [s for s in sources if s.id in set(args.source)]
        if not sources:
            log.error("news_unknown_source", asked=args.source)
            return 2
    backend = store.default_backend()
    client = PoliteClient(min_interval=args.interval, limits=load_registry().request_limits)
    totals = {"sources": len(sources), "new": 0, "failed": 0, "refused": 0}
    for source in sources:
        try:
            counts = news.collect_source(source, backend=backend, client=client)
        except RequestLimitExceeded:
            totals["refused"] += 1
            log.exception("news_request_limit", source=source.id)
            continue
        totals["new"] += counts.get("new", 0)
        totals["failed"] += counts.get("failed", 0)
    log.info("news_run", **totals)
    return 1 if totals["refused"] or totals["failed"] == len(sources) else 0


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    parser = argparse.ArgumentParser(prog="ofl", description="Open-Finance LakeHouse")
    sub = parser.add_subparsers(dest="cmd", required=True)

    ing = sub.add_parser("ingest", help="extract a source to the bronze layer")
    ing.add_argument("--series", help="single series key (e.g. selic)")
    ing.add_argument("--domain", help="all active series in a domain (e.g. rates)")
    ing.set_defaults(func=_ingest)

    sil = sub.add_parser("silver", help="conform bronze -> silver star schema (Spark)")
    sil.set_defaults(func=_silver)

    gold = sub.add_parser("gold", help="build DuckDB gold marts from silver")
    gold.add_argument("--dry-run", action="store_true", help="compute marts without writing")
    gold.set_defaults(func=_gold)

    pub = sub.add_parser("publish", help="push a public snapshot of gold (licence-filtered)")
    pub.add_argument("--run-id", help="snapshot id (default: UTC timestamp)")
    pub.add_argument("--keep", type=int, default=30, help="snapshots to keep in the target")
    pub.set_defaults(func=_publish)

    prod = sub.add_parser("stream-produce", help="capture the live trade feed to _landing")
    prod.add_argument("--symbols", help="comma-separated, e.g. btcusdt,ethusdt")
    prod.add_argument("--max-seconds", type=float, default=120.0, help="wall-clock cap")
    prod.add_argument("--max-events", type=int, default=20_000, help="landed-event cap")
    prod.set_defaults(func=_stream_produce)

    sbr = sub.add_parser("stream-bronze", help="_landing -> bronze Delta (Spark streaming)")
    sbr.add_argument("--seconds", type=float, help="wall-clock cap (default 120s, none with --available-now)")
    sbr.add_argument("--trigger", default="10 seconds", help="micro-batch interval")
    sbr.add_argument(
        "--available-now",
        action="store_true",
        help="Trigger.AvailableNow: drain what exists now, then exit (cron mode)",
    )
    sbr.set_defaults(func=_stream_bronze)

    ssv = sub.add_parser("stream-silver", help="bronze Delta -> event-time OHLC silver")
    ssv.add_argument("--seconds", type=float, help="wall-clock cap (default 120s, none with --available-now)")
    ssv.add_argument("--trigger", default="10 seconds", help="micro-batch interval")
    ssv.add_argument(
        "--available-now",
        action="store_true",
        help="Trigger.AvailableNow: drain bronze, then exit (cron mode)",
    )
    ssv.add_argument("--window", default="1 minute", help="tumbling window width")
    ssv.add_argument("--watermark", default="2 minutes", help="allowed lateness on trade_time")
    ssv.add_argument("--snapshot", metavar="NAME", help="write a metrics snapshot JSON under _metrics/")
    ssv.set_defaults(func=_stream_silver)

    mart = sub.add_parser("stream-mart", help="silver OHLC -> near-real-time DuckDB mart")
    mart.set_defaults(func=_stream_mart)

    snap = sub.add_parser("stream-snapshot", help="metrics snapshot of the silver table (no run)")
    snap.add_argument("--name", default="silver-observed", help="snapshot file stem")
    snap.set_defaults(func=_stream_snapshot)

    reg = sub.add_parser("registry", help="list the source registry")
    reg.set_defaults(func=_registry)

    expected = sub.add_parser("expected-series", help="push the list of active series to the Pushgateway")
    expected.set_defaults(func=_expected_series)

    let = sub.add_parser("letters", help="archive manager letters (documents lane)")
    let.add_argument("action", choices=["collect", "coverage"])
    let.add_argument("--manager", action="append", help="manager id (repeatable); default: all")
    let.add_argument(
        "--limit", type=int, default=20, help="most downloads per manager in this run (default 20)"
    )
    let.add_argument("--interval", type=float, default=3.0, help="seconds between requests to a host")
    let.add_argument("--dry-run", action="store_true", help="list and classify, download nothing")
    let.set_defaults(func=_letters)

    nws = sub.add_parser("news", help="archive news feeds (documents lane)")
    nws.add_argument("action", choices=["collect"])
    nws.add_argument("--source", action="append", help="source id (repeatable); default: all enabled")
    nws.add_argument("--interval", type=float, default=2.0, help="seconds between requests to a host")
    nws.set_defaults(func=_news)

    from ofl.research.cli import configure as configure_research

    configure_research(sub)
    configure_cruzeiro(sub)
    args = parser.parse_args(argv)
    from ofl.platform.lineage import emit_run

    with emit_run(f"ofl_{args.cmd}"):
        return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
