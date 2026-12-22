"""Register database migration commands without loading optional dependencies early."""

import argparse
import sys
from datetime import UTC, datetime


def configure(subparsers: argparse._SubParsersAction) -> None:
    """Add the Cruzeiro service and database commands to the existing CLI."""
    parser = subparsers.add_parser("cruzeiro-migrate", help="apply Cruzeiro database migrations")
    parser.add_argument(
        "--serving-role",
        default="cruzeiro_serving",
        help="pre-provisioned request-serving database role",
    )
    parser.set_defaults(func=_migrate)
    api = subparsers.add_parser("cruzeiro-api", help="serve the public Cruzeiro HTTP API")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=int, default=8000)
    api.set_defaults(func=_serve)
    usage = subparsers.add_parser("cruzeiro-usage", help="report weekly API key use")
    usage.add_argument("--weeks", type=int, default=4, help="ISO weeks including the current week")
    usage.add_argument("--prune", action="store_true", help="delete usage older than retention")
    usage.set_defaults(func=_usage)


def _migrate(args: argparse.Namespace) -> int:
    from .config import DatabaseSettings  # noqa: PLC0415
    from .db import migrate  # noqa: PLC0415

    settings = DatabaseSettings()
    applied = migrate(settings.database_url.get_secret_value(), serving_role=args.serving_role)
    print(f"Cruzeiro migrations applied: {len(applied)}")
    return 0


def _serve(args: argparse.Namespace) -> int:
    import uvicorn  # noqa: PLC0415

    from .api import create_app  # noqa: PLC0415

    uvicorn.run(
        create_app(),
        host=args.host,
        port=args.port,
        workers=1,
        access_log=False,
        server_header=False,
        timeout_graceful_shutdown=10,
    )
    return 0


def _usage(args: argparse.Namespace) -> int:
    import psycopg  # noqa: PLC0415

    from .config import DatabaseSettings  # noqa: PLC0415
    from .rates import USAGE_RETENTION_WEEKS, prune_usage, weekly_usage  # noqa: PLC0415

    if not 1 <= args.weeks <= USAGE_RETENTION_WEEKS:
        print(f"--weeks must be between 1 and {USAGE_RETENTION_WEEKS}", file=sys.stderr)
        return 2
    today = datetime.now(UTC).date()
    settings = DatabaseSettings()
    with psycopg.connect(settings.database_url.get_secret_value()) as connection:
        if args.prune:
            prune_usage(connection, today=today)
        rows = weekly_usage(connection, weeks=args.weeks, today=today)
    print(
        f"{'Key ID':12}  {'ISO week':8}  {'Days':>4}  {'Requests':>8}  {'Errors':>6}  "
        f"{'Families':28}  Kinds (requests)"
    )
    for row in rows:
        year, week, _ = row.monday.isocalendar()
        families = ", ".join(row.families)
        kinds = ", ".join(f"{kind}={count}" for kind, count in sorted(row.kinds.items()))
        print(
            f"{row.key_id:12}  {year:04}-W{week:02}  {row.days_used:4}  "
            f"{row.requests:8}  {row.errors:6}  {families:28}  {kinds}"
        )
    return 0
