"""Build an offline comparison snapshot; never publish this fixture.

Usage: python mock_snapshot.py MOCK_DATA_DIRECTORY OUTPUT_DIRECTORY
Requires polars. The input is the approved mock's series.json and observations.csv.
Serve OUTPUT_DIRECTORY on loopback and set SNAPSHOT_URL only for local comparisons.
"""

import hashlib
import json
import sys
from pathlib import Path

import polars as pl


def write_json(path: Path, value: object) -> None:
    """Write deterministic UTF-8 snapshot metadata."""
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def build_snapshot(source: Path, destination: Path) -> None:
    """Convert mock observations to the public reader's pinned release format."""
    metadata = json.loads((source / "series.json").read_text())
    observations = pl.read_csv(source / "observations.csv", try_parse_dates=True)
    root = destination
    release = "snapshots/local-mock-comparison"
    destination = root / release
    destination.mkdir(parents=True, exist_ok=True)
    observations.write_parquet(destination / "observations.parquet")
    catalog = [catalog_item(item) for item in metadata["series"] if item["layer"] != "ouro"]
    write_json(destination / "series.json", {"schema_version": 1, "series": catalog})
    real = observations.filter(pl.col("series_id") == "juro_real").select(
        pl.col("date").alias("month"), pl.col("value").alias("real_interest_rate")
    )
    real.write_parquet(destination / "real.parquet")
    manifest = {
        "schema_version": 1,
        "run_id": "local-mock-comparison",
        "generated_at": metadata["published_at"],
        "catalog": release + "/series.json",
        "observations": {
            "path": release + "/observations.parquet",
            "sha256": hashlib.sha256(
                (destination / "observations.parquet").read_bytes()
            ).hexdigest(),
            "columns": [
                {"name": "series_id", "type": "VARCHAR"},
                {"name": "date", "type": "DATE"},
                {"name": "value", "type": "DOUBLE"},
            ],
            "rows": observations.height,
            "series": observations["series_id"].n_unique(),
            "bytes": (destination / "observations.parquet").stat().st_size,
        },
        "marts": [{**real_mart(destination, real.height), "path": release + "/real.parquet"}],
        "skipped": [],
    }
    write_json(destination / "manifest.json", manifest)
    write_json(
        root / "latest.json",
        {
            "run_id": "local-mock-comparison",
            "generated_at": metadata["published_at"],
            "manifest": release + "/manifest.json",
        },
    )


def catalog_item(item: dict) -> dict:
    """Preserve series identity without introducing fixture data into production."""
    return {
        **{
            key: item[key]
            for key in [
                "key",
                "source",
                "domain",
                "unit",
                "frequency",
                "rows",
                "first_date",
                "last_date",
            ]
        },
        "name": item["name_en"],
        "expected_back_by": item.get("expected_back_by"),
        "freshness_limit_days": item.get("freshness_limit_days"),
        "redistribution": "open",
        "attribution": item.get("attribution")
        or {
            "name": item["source"],
            "url": "https://ofl.vanir.dev.br",
            "license": None,
            "license_url": None,
            "condition": "Dados locais exclusivos para comparação visual. Não publicar.",
        },
    }


def real_mart(destination: Path, rows: int) -> dict:
    """Describe the mock's real-rate values in the existing public mart shape."""
    content = (destination / "real.parquet").read_bytes()
    return {
        "name": "mart_real_interest",
        "path": "real.parquet",
        "redistribution": "open",
        "download": True,
        "rows": rows,
        "bytes": len(content),
        "sha256": hashlib.sha256(content).hexdigest(),
        "columns": [
            {"name": "month", "type": "DATE"},
            {"name": "real_interest_rate", "type": "DOUBLE"},
        ],
        "inputs": ["selic_meta", "ipca"],
    }


if __name__ == "__main__":
    build_snapshot(Path(sys.argv[1]), Path(sys.argv[2]))
