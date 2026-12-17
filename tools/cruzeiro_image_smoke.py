"""Smoke test of the cruzeiro-api image: run inside it, with no repository files, against a snapshot served over HTTP.

    docker run --rm -i --network host --entrypoint python <image> - http://127.0.0.1:8765 < tools/cruzeiro_image_smoke.py

The app must import, read the snapshot, and the follow check must accept a plain catalog series and a listed stock
and refuse an unlisted stock. A check that reads a file missing from the image fails here instead of on the cluster.
"""

import sys

import ofl.cruzeiro.api  # noqa: F401 - importing the app is part of the check
from ofl.cruzeiro.config import SnapshotSettings
from ofl.cruzeiro.problems import Problem
from ofl.cruzeiro.queries import require_followable_series
from ofl.cruzeiro.snapshot import SnapshotReader


def main(snapshot_url: str) -> int:
    reader = SnapshotReader(SnapshotSettings(snapshot_url=snapshot_url))
    version = reader.refresh()
    require_followable_series(version, "selic")
    require_followable_series(version, "acao_PETR4")
    try:
        require_followable_series(version, "acao_XXXX9")
    except Problem as problem:
        if problem.status != 404:  # noqa: PLR2004
            raise
    else:
        print("an unlisted stock was accepted")
        return 1
    print(
        f"image smoke test passed: {len(version.series)} series, {len(version.stock_codes)} stocks"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
