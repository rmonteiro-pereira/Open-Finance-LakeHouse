"""Typed loader for ``sources/registry.yml`` — the project's single source of truth.

This replaces Kedro's catalog + per-source ``parameters_*.yml`` sprawl. Ingestion,
Airflow DAG generation, and the silver ``dim_series`` dimension all read from here.
"""

from __future__ import annotations

import math
import os
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, PositiveInt, field_validator

_DEFAULT_REGISTRY = "sources/registry.yml"

#: Redistribution tiers, least to most restrictive. See ``ofl.publish``.
REDISTRIBUTION_TIERS = ("open", "derived", "private")

SECONDS_PER_UNIT = {"h": 3_600, "d": 86_400}

#: How old the newest data date may be before the series counts as late, when it sets no budget of its own.
#: A date marks the start of its period, and slower series come out weeks after the period ends. The daily budget
#: covers a holiday next to a weekend: after 23 December the next session can be the 28th, collected on the 29th.
FRESHNESS_BY_FREQUENCY = {
    "daily": "7d",
    "weekly": "14d",
    "monthly": "75d",
    "quarterly": "200d",
    "annual": "800d",
}


class Series(BaseModel):
    """One registered data series (or grouped multi-symbol/​multi-bond source)."""

    key: str
    domain: str
    handler: str
    name: str
    category: str = "uncategorized"
    unit: str = "unknown"
    frequency: str = "unknown"
    fact: str = "observation"  # target silver fact: observation | security_price | treasury

    # handler-specific
    sgs_id: int | None = None
    symbols: list[dict[str, Any]] = Field(default_factory=list)
    bonds: list[dict[str, Any]] = Field(default_factory=list)

    max_value: float | None = None
    start_date: str | None = None  # ISO floor for the backfill walk (resolved from handler default)
    status: str = "active"  # active | planned | paused (kept in the registry, not collected)
    # Optional freshness budget (e.g. "40d", "72h") for the staleness alert, for a series
    # whose releases do not fit the budget of its `frequency` in FRESHNESS_BY_FREQUENCY.
    freshness_sla: str | None = None
    # Set when the source stops the survey every year at a known moment and starts again in January.
    # `ofl.copom_calendar.expected_back_by` turns it into the day until which the silence is not lateness.
    survey_pause: Literal["after_last_copom_meeting"] | None = None
    # open | derived | private: what the public snapshot may carry. Resolved from the
    # handler default; a source nobody classified is private.
    redistribution: str | None = None
    extra: dict[str, Any] = Field(default_factory=dict)

    @property
    def is_active(self) -> bool:
        return self.status == "active"

    @field_validator("freshness_sla")
    @classmethod
    def _check_freshness_budget(cls, budget: str | None) -> str | None:
        if budget is not None and not re.fullmatch(r"[1-9]\d*[hd]", budget):
            raise ValueError(f"freshness_sla must be hours or days, such as '72h' or '10d', not {budget!r}")
        # The public catalog gives the limit in whole days, so part of a day would be lost there.
        if budget is not None and int(budget[:-1]) * SECONDS_PER_UNIT[budget[-1]] % SECONDS_PER_UNIT["d"]:
            raise ValueError(f"freshness_sla must be whole days, such as '72h' or '10d', not {budget!r}")
        return budget

    @property
    def freshness_limit_seconds(self) -> int | None:
        """How old the newest data date may be, or None for a frequency nobody gave a budget."""
        budget = self.freshness_sla or FRESHNESS_BY_FREQUENCY.get(self.frequency)
        return int(budget[:-1]) * SECONDS_PER_UNIT[budget[-1]] if budget else None

    @property
    def freshness_limit_days(self) -> int | None:
        """The same limit in whole days, as the public catalog gives it."""
        seconds = self.freshness_limit_seconds
        return seconds // SECONDS_PER_UNIT["d"] if seconds else None


class HostRequestLimit(BaseModel):
    """Most requests one run may send to a host. A run that asked for a back-fill gets ``per_backfill_run``.

    ``normal_requests`` and ``handlers`` say what a run usually sends and which series send it. They
    give the limit of a command that collects several of those series.
    """

    model_config = ConfigDict(extra="forbid")

    per_run: PositiveInt
    per_backfill_run: PositiveInt | None = None
    normal_requests: PositiveInt = 1
    handlers: list[str] = Field(default_factory=list)


class RequestLimits(BaseModel):
    """Request limits per host, with one default for a host that has no entry."""

    model_config = ConfigDict(extra="forbid")

    default: PositiveInt = 10
    letters_listing: PositiveInt = 40
    command_margin: float = Field(default=1.5, ge=1)
    hosts: dict[str, HostRequestLimit] = Field(default_factory=dict)

    def limit_for(self, host: str, *, backfill: bool = False) -> int:
        limit = self.hosts.get(host)
        if limit is None:
            return self.default
        if backfill and limit.per_backfill_run is not None:
            return limit.per_backfill_run
        return limit.per_run

    def command_limit_for(self, host: str, targets: list[Series]) -> int:
        """Limit of one command over ``targets``: their normal requests plus the margin.

        It always leaves room for one series at its full ``per_run`` while the others run normally, so
        a series that keeps retrying cannot get a healthy one refused.
        """
        limit = self.hosts.get(host)
        if limit is None:
            return self.default
        series_on_host = sum(1 for series in targets if series.handler in limit.handlers)
        with_margin = math.ceil(series_on_host * limit.normal_requests * self.command_margin)
        other_series = max(series_on_host - 1, 0)
        one_at_its_limit = other_series * limit.normal_requests + limit.per_run
        return max(with_margin, one_at_its_limit)

    def for_letters(self, downloads: int) -> RequestLimits:
        """Limits of a letters run: the listing, then two requests per download because a link may redirect."""
        return self.model_copy(update={"default": self.letters_listing + 2 * downloads})


class Registry(BaseModel):
    version: int
    request_limits: RequestLimits = Field(default_factory=RequestLimits)
    defaults: dict[str, Any] = Field(default_factory=dict)
    series: dict[str, Series]

    def active(self) -> list[Series]:
        return [s for s in self.series.values() if s.is_active]

    def by_domain(self, domain: str) -> list[Series]:
        return [s for s in self.series.values() if s.domain == domain]

    def by_handler(self, handler: str) -> list[Series]:
        return [s for s in self.series.values() if s.handler == handler]

    def domains(self) -> list[str]:
        return sorted({s.domain for s in self.series.values()})

    def handlers(self) -> list[str]:
        """Distinct source handlers — the per-source DAG (blast-radius) axis."""
        return sorted({s.handler for s in self.series.values()})


def _coerce(key: str, body: dict[str, Any]) -> Series:
    known = set(Series.model_fields) - {"key", "extra"}
    fields = {k: v for k, v in body.items() if k in known}
    extra = {k: v for k, v in body.items() if k not in known}
    return Series(key=key, extra=extra, **fields)


def _default_path() -> str:
    # Lazy import so the registry can be loaded without pydantic-settings/env.
    try:
        from ofl.config import get_settings

        return get_settings().registry_path
    except Exception:
        return _DEFAULT_REGISTRY


#: Repo root (parent of the ``ofl`` package) — used to resolve a relative
#: registry path independently of the process CWD.
_REPO_ROOT = Path(__file__).resolve().parent.parent


def sources_dir() -> Path:
    """Folder holding the source lists.

    In a checkout, and in the research image (which installs the project editable from
    ``/app``), it is ``sources/`` next to the package. The batch images install the
    package into site-packages while the lists stay in ``/app/sources``, which is where
    ``OFL_REGISTRY`` points; so that variable's folder wins when it is set.
    """
    registry = os.getenv("OFL_REGISTRY")
    if registry:
        return Path(registry).resolve().parent
    return _REPO_ROOT / "sources"


@lru_cache
def load_registry(path: str | None = None) -> Registry:
    p = Path(path or _default_path())
    # A relative path (the default) is resolved against the repo root, not the
    # CWD: the Airflow dag-processor parses DAGs from a different CWD and its
    # image lacks pydantic-settings (so the OFL_REGISTRY override is unavailable),
    # which otherwise leaves the bare "sources/registry.yml" unresolvable.
    if not p.is_absolute() and not p.exists():
        p = _REPO_ROOT / p
    raw = yaml.safe_load(p.read_text(encoding="utf-8"))
    defaults = raw.get("defaults", {})
    series = {key: _coerce(key, body) for key, body in raw.get("series", {}).items()}
    # Resolve handler-level defaults onto each series (per-series value wins).
    for s in series.values():
        if s.start_date is None:
            s.start_date = defaults.get(s.handler, {}).get("start_date")
        if s.redistribution is None:
            s.redistribution = defaults.get(s.handler, {}).get("redistribution", "private")
        if s.redistribution not in REDISTRIBUTION_TIERS:
            raise ValueError(f"{s.key}: unknown redistribution tier {s.redistribution!r}")
    return Registry(
        version=raw["version"],
        request_limits=raw.get("request_limits", {}),
        defaults=defaults,
        series=series,
    )
