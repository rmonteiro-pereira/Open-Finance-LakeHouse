"""The stored days that a person took out on purpose, kept with their reasons in ``sources/withdrawn_days.yml``."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field

from ofl.registry import load_registry, sources_dir


class Withdrawal(BaseModel):
    """Days of one series that must leave its table, for one symbol or for all of them."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    series: str
    symbol: str | None = None
    reason: str = Field(min_length=1)
    days: tuple[date, ...] = Field(min_length=1)


def load_withdrawals(path: Path | None = None) -> list[Withdrawal]:
    source = path or sources_dir() / "withdrawn_days.yml"
    data = yaml.safe_load(source.read_text(encoding="utf-8"))
    withdrawals = [Withdrawal(**withdrawal) for withdrawal in data["withdrawals"]]
    known_series = load_registry().series
    for withdrawal in withdrawals:
        if withdrawal.series not in known_series:
            raise ValueError(f"{source.name}: the registry has no series {withdrawal.series!r}")
    return withdrawals
