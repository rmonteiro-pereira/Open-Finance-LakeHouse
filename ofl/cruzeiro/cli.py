"""Register database migration commands without loading optional dependencies early."""

import argparse


def configure(subparsers: argparse._SubParsersAction) -> None:
    """Add the Cruzeiro migration command to the existing CLI."""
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
