"""Coverage report: upstream decision counts vs. OLDP case counts.

Answers "how much of what a source publishes is in OLDP?" without
re-scraping: each case provider reports how many decisions its source
holds for a date range (:meth:`CaseProvider.count_cases` — a hit counter
or API total), and the OLDP API is asked how many cases it holds for the
same courts and range (the provider's
:meth:`CaseProvider.coverage_court_filter`). The ratio per date bucket
shows ingestion gaps (outages, missing years, broken providers).

The OLDP side is counted with the public, read-only cases API
(``/api/cases/?court__state=…`` or ``?court=…`` plus
``date_after``/``date_before``), so no token is needed. That API lists
accepted cases only: cases still pending review count as missing.
"""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass, field
from datetime import date, timedelta

from oldp_ingestor.client import OLDPClient
from oldp_ingestor.providers.lookup import LookupCapability, filter_courts

logger = logging.getLogger(__name__)

GROUP_BY_CHOICES = ("year", "month", "none")

#: The anonymous cases API lists accepted cases only. Cases created through
#: the API wait in review as ``pending`` and count as missing until accepted.
OLDP_SCOPE_NOTE = (
    "OLDP column: public (accepted) cases only; cases pending review count as missing"
)


def date_buckets(date_from: str, date_to: str, group_by: str) -> list[tuple[str, str]]:
    """Split ``[date_from, date_to]`` into inclusive calendar buckets.

    Args:
        date_from: Start date ``YYYY-MM-DD`` (inclusive).
        date_to: End date ``YYYY-MM-DD`` (inclusive).
        group_by: ``"year"``, ``"month"`` or ``"none"`` (one bucket).

    Returns:
        ``(from, to)`` ISO date pairs, oldest first. The first and last
        bucket are clipped to the requested range.
    """
    if group_by not in GROUP_BY_CHOICES:
        raise ValueError(f"group_by must be one of {GROUP_BY_CHOICES}")
    start, end = date.fromisoformat(date_from), date.fromisoformat(date_to)
    if end < start:
        raise ValueError("date_to is before date_from")
    if group_by == "none":
        return [(start.isoformat(), end.isoformat())]

    buckets = []
    cur = start
    while cur <= end:
        if group_by == "year":
            nxt = date(cur.year + 1, 1, 1)
        else:
            nxt = date(cur.year + cur.month // 12, cur.month % 12 + 1, 1)
        last = min(nxt - timedelta(days=1), end)
        buckets.append((cur.isoformat(), last.isoformat()))
        cur = nxt
    return buckets


@dataclass
class OldpScope:
    """The OLDP courts a provider feeds, as countable query targets.

    Attributes:
        state_ids: States counted as a whole (one query each).
        court_ids: Further courts outside those states (one query each).
    """

    state_ids: list[int] = field(default_factory=list)
    court_ids: list[int] = field(default_factory=list)

    @property
    def empty(self) -> bool:
        return not self.state_ids and not self.court_ids


class OldpCaseCounter:
    """Counts OLDP cases per court scope and date range via the REST API.

    Args:
        client: OLDP API client. Only ``GET`` list endpoints are used, so an
            anonymous client against the public instance works.
    """

    PAGE_SIZE = 500

    def __init__(self, client: OLDPClient):
        self.client = client
        self._courts: list[dict] | None = None

    def courts(self) -> list[dict]:
        """All OLDP courts (``/api/courts/``), fetched once."""
        if self._courts is None:
            courts: list[dict] = []
            while True:
                data = self.client.get(
                    "/api/courts/",
                    params={"limit": self.PAGE_SIZE, "offset": len(courts)},
                )
                results = data.get("results", [])
                courts.extend(results)
                if not data.get("next") or not results:
                    break
            self._courts = courts
        return self._courts

    def matching_courts(self, court_filter: dict) -> list[dict]:
        """Courts matching *court_filter* (``state_ids``/``court_types``/``slugs``)."""
        cap = LookupCapability(keys=(), court_filter=court_filter)
        return filter_courts(self.courts(), cap)

    def scope(self, court_filter: dict) -> OldpScope:
        """Resolve a provider court filter into state and court queries.

        Whole states are counted with one ``court__state`` query; courts
        matched by ``court_types``/``slugs`` outside those states are
        counted one by one.
        """
        state_ids = list(court_filter.get("state_ids", []))
        rest = {k: v for k, v in court_filter.items() if k != "state_ids"}
        court_ids = []
        if rest:
            court_ids = [
                c["id"]
                for c in self.matching_courts(rest)
                if c.get("state") not in state_ids
            ]
        return OldpScope(state_ids=state_ids, court_ids=court_ids)

    def count(
        self, scope: OldpScope, date_from: str | None, date_to: str | None
    ) -> int:
        """Number of OLDP cases in *scope* decided within the date range."""
        dates = {}
        if date_from:
            dates["date_after"] = date_from
        if date_to:
            dates["date_before"] = date_to
        queries = [{"court__state": sid} for sid in scope.state_ids] + [
            {"court": cid} for cid in scope.court_ids
        ]
        total = 0
        for query in queries:
            data = self.client.get("/api/cases/", params={"limit": 1, **query, **dates})
            total += int(data.get("count") or 0)
        return total


def court_ids_of(counter: OldpCaseCounter, court_filter: dict) -> set[int]:
    """OLDP court ids a filter covers (whole states expanded)."""
    return {c["id"] for c in counter.matching_courts(court_filter)}


def overlapping_providers(
    name: str, filters: dict[str, dict], counter: OldpCaseCounter
) -> list[str]:
    """Other providers whose OLDP courts overlap *name*'s.

    Their cases are counted on the OLDP side of *name* too, so the
    coverage ratio of either one is only meaningful for the group.
    """
    own = court_ids_of(counter, filters.get(name, {}))
    if not own:
        return []
    return sorted(
        other
        for other, flt in filters.items()
        if other != name and flt and own & court_ids_of(counter, flt)
    )


@dataclass
class CoverageRow:
    """Counts for one provider and date bucket."""

    provider: str
    date_from: str
    date_to: str
    source: int | None = None
    oldp: int | None = None
    error: str = ""

    @property
    def ratio(self) -> float | None:
        if self.source is None or self.oldp is None or self.source == 0:
            return None
        return self.oldp / self.source

    def to_dict(self) -> dict:
        d = asdict(self)
        d["ratio"] = None if self.ratio is None else round(self.ratio, 4)
        d["missing"] = (
            None
            if self.source is None or self.oldp is None
            else max(self.source - self.oldp, 0)
        )
        return d


@dataclass
class ProviderCoverage:
    """Coverage of one provider over all requested buckets."""

    provider: str
    court: str | None = None
    note: str = ""
    shared_with: list[str] = field(default_factory=list)
    error: str = ""
    supported: bool = True
    rows: list[CoverageRow] = field(default_factory=list)

    def totals(self) -> CoverageRow:
        """Sum of all buckets; counts are ``None`` if any bucket failed."""
        first = self.rows[0].date_from if self.rows else ""
        last = self.rows[-1].date_to if self.rows else ""
        total = CoverageRow(self.provider, first, last)
        sources = [r.source for r in self.rows]
        oldps = [r.oldp for r in self.rows]
        total.source = None if None in sources or not sources else sum(sources)
        total.oldp = None if None in oldps or not oldps else sum(oldps)
        return total

    @property
    def has_errors(self) -> bool:
        """Failed counts; a provider that cannot count is not an error."""
        return self.supported and (bool(self.error) or any(r.error for r in self.rows))

    def to_dict(self) -> dict:
        return {
            "provider": self.provider,
            "court": self.court,
            "note": self.note,
            "shared_with": self.shared_with,
            "error": self.error,
            "supported": self.supported,
            "total": self.totals().to_dict(),
            "rows": [r.to_dict() for r in self.rows],
        }


def measure(
    name: str,
    provider,
    counter: OldpCaseCounter,
    buckets: list[tuple[str, str]],
    court: str | None = None,
    shared_with: list[str] | None = None,
) -> ProviderCoverage:
    """Count source and OLDP decisions of one provider per bucket.

    Failures are recorded per bucket (``error``) so one flaky request does
    not lose the rest of the report.
    """
    result = ProviderCoverage(
        provider=name,
        court=court,
        note=provider.COVERAGE_NOTE,
        shared_with=shared_with or [],
    )
    if not provider.supports_count():
        result.error = "provider does not support counting"
        result.supported = False
        return result
    if court:
        court_filter = provider.coverage_court_filter_for(court)
        if court_filter is None:
            result.error = f"provider cannot count per court ({court!r})"
            return result
    else:
        court_filter = provider.coverage_court_filter()
    if not court_filter:
        result.error = "provider declares no OLDP court filter"
        return result
    try:
        scope = counter.scope(court_filter)
    except Exception as exc:  # noqa: BLE001 — reported in the payload
        result.error = f"OLDP courts: {type(exc).__name__}: {exc}"
        return result
    if scope.empty:
        result.error = "no OLDP courts match the provider's court filter"
        return result

    for date_from, date_to in buckets:
        row = CoverageRow(name, date_from, date_to)
        errors = []
        try:
            row.source = provider.count_cases(date_from, date_to)
        except Exception as exc:  # noqa: BLE001 — reported in the payload
            logger.warning(
                "%s: source count %s..%s failed: %s", name, date_from, date_to, exc
            )
            errors.append(f"source: {type(exc).__name__}: {exc}")
        try:
            row.oldp = counter.count(scope, date_from, date_to)
        except Exception as exc:  # noqa: BLE001 — reported in the payload
            errors.append(f"oldp: {type(exc).__name__}: {exc}")
        row.error = "; ".join(errors)
        logger.info(
            "%s %s..%s: source=%s oldp=%s",
            name,
            date_from,
            date_to,
            row.source,
            row.oldp,
        )
        result.rows.append(row)
    return result


def _fmt_int(value: int | None) -> str:
    return "-" if value is None else f"{value:,}"


def _fmt_ratio(row: CoverageRow) -> str:
    return "-" if row.ratio is None else f"{row.ratio:.0%}"


def _label(rep: ProviderCoverage) -> str:
    return rep.provider + (f":{rep.court}" if rep.court else "")


def format_table(reports: list[ProviderCoverage]) -> str:
    """Human-readable table: one block per provider, one line per bucket."""
    # Wide enough for "sn:Oberlandesgericht Dresden" and the like.
    w = max([14, *(len(_label(rep)) for rep in reports)])
    lines = []
    header = (
        f"{'Provider':<{w}} {'From':<10} {'To':<10} {'Source':>9} {'OLDP':>9} "
        f"{'Cov.':>6}  Notes"
    )
    lines.append(header)
    lines.append("-" * len(header))
    for rep in reports:
        label = _label(rep)
        if rep.error:
            lines.append(
                f"{label:<{w}} {'':<10} {'':<10} {'':>9} {'':>9} {'':>6}  {rep.error}"
            )
            continue
        for row in [*rep.rows, rep.totals()] if len(rep.rows) > 1 else rep.rows:
            is_total = row not in rep.rows
            lines.append(
                f"{label:<{w}} {('total' if is_total else row.date_from):<10} "
                f"{('' if is_total else row.date_to):<10} "
                f"{_fmt_int(row.source):>9} {_fmt_int(row.oldp):>9} "
                f"{_fmt_ratio(row):>6}  {row.error}".rstrip()
            )
        notes = []
        if rep.note:
            notes.append(rep.note)
        if rep.shared_with:
            notes.append("OLDP count shared with " + ", ".join(rep.shared_with))
        for note in notes:
            lines.append(f"{'':<{w}} note: {note}")
        lines.append("")
    lines.append(OLDP_SCOPE_NOTE)
    return "\n".join(lines).rstrip() + "\n"
