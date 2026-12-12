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


def _migrate(args: argparse.Namespace) -> int:
    from .config import CruzeiroSettings  # noqa: PLC0415
    from .db import migrate  # noqa: PLC0415

    settings = CruzeiroSettings()
    applied = migrate(settings.database_url.get_secret_value(), serving_role=args.serving_role)
    print(f"Cruzeiro migrations applied: {len(applied)}")
    return 0
