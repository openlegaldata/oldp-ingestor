"""Batch lookup: fetch a list of missing decisions by file number.

``lookup search`` / ``lookup ingest`` handle one decision per call and
leave the loop to the caller. This module is that loop for a worklist,
e.g. the decisions that OLDP citations point to but OLDP does not hold.

For every worklist item it

1. skips the item if an earlier run already settled it (the state file),
2. picks the lookup provider that covers the item's court,
3. skips the item if OLDP already has a case for that court and file number,
4. searches the provider and keeps the candidates of that court and date,
5. skips candidates whose ``source_url`` is in the provider's delivered
   state (``delivered_<provider>.json``, shared with the cron runs),
6. fetches the rest and posts them to the sink.

Every outcome is appended to ``lookup_batch.jsonl`` in the state
directory. That file is both the result log and the memory of the next
run: settled items cost no request, "not found" is asked again only
after a waiting period, errors are retried on the next run.

The module holds no network code of its own. Providers, the sink and the
OLDP lookups are passed in, so the loop can be tested without them.
"""

from __future__ import annotations

import json
import logging
import os
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

import requests

from oldp_ingestor.court_analysis import extract_type_code
from oldp_ingestor.providers.delivered import NullDeliveredSet
from oldp_ingestor.providers.http_client import BlockedHostError
from oldp_ingestor.providers.lookup import (
    LookupCapability,
    filter_courts,
    normalise_file_number,
)
from oldp_ingestor.validation import sanitise_case, validate_case

logger = logging.getLogger("oldp_ingestor.lookup")

STATE_FILE = "lookup_batch.jsonl"

#: The decision is in OLDP. Never asked again.
INGESTED = "ingested"
EXISTS = "exists"
#: The source was asked and has no usable answer. Asked again only after
#: ``retry_after_days``: sources publish late and backfill.
NOT_FOUND = "not_found"
AMBIGUOUS = "ambiguous"
UNAVAILABLE = "unavailable"
INVALID = "invalid"
NO_PROVIDER = "no_provider"
#: Something broke (network, upstream, OLDP API). Retried on the next run.
ERROR = "error"

SETTLED = frozenset({INGESTED, EXISTS})
RETRY_LATER = frozenset({NOT_FOUND, AMBIGUOUS, UNAVAILABLE, INVALID, NO_PROVIDER})


@dataclass
class WorklistItem:
    """One decision to look up.

    Attributes:
        file_number: Aktenzeichen as cited.
        ecli: ECLI, for providers that can search by it.
        court: OLDP court code, slug or name ("BGH", "olgk", "Oberlandesgericht
            Köln"). Picks the provider and filters the candidates.
        date: Decision date (YYYY-MM-DD). Only decisions of that date are
            ingested; without it every decision under the file number is.
        provider: Lookup provider to use instead of routing by ``court``.
        raw: The input record, echoed in the result.
    """

    file_number: str = ""
    ecli: str = ""
    court: str = ""
    date: str = ""
    provider: str = ""
    raw: dict = field(default_factory=dict)

    @property
    def key(self) -> str:
        """Identity of the item across runs (ignores spacing and case)."""
        return "|".join(
            (
                (self.court or self.provider).strip().lower(),
                normalise_file_number(self.file_number),
                self.ecli.strip().upper(),
                self.date.strip(),
            )
        )

    @property
    def label(self) -> str:
        return " ".join(p for p in (self.court, self.file_number or self.ecli) if p)


def read_worklist(lines: Iterable[str]) -> Iterator[WorklistItem]:
    """Parse a JSON Lines worklist.

    One object per line with ``file_number`` and/or ``ecli`` plus the
    optional ``court``, ``date`` and ``provider``. Blank lines and lines
    starting with ``#`` are skipped. Other keys are kept in ``raw``.

    Raises:
        ValueError: A line is not a JSON object (with its line number).
    """
    for line_no, line in enumerate(lines, start=1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            record = json.loads(line)
        except ValueError as exc:
            raise ValueError(f"worklist line {line_no}: not JSON ({exc})") from exc
        if not isinstance(record, dict):
            raise ValueError(f"worklist line {line_no}: not a JSON object")
        yield WorklistItem(
            file_number=str(record.get("file_number") or "").strip(),
            ecli=str(record.get("ecli") or "").strip(),
            court=str(record.get("court") or "").strip(),
            date=str(record.get("date") or "").strip(),
            provider=str(record.get("provider") or "").strip(),
            raw=record,
        )


class BatchState:
    """Append-only JSON Lines log of item outcomes; the last one per key counts.

    Appending keeps a long run cheap (no rewrite per item) and loses at
    most the item in flight when the process is killed.

    Args:
        path: The state file, or ``None`` to keep outcomes in memory only
            (repeated items within one run are still recognised).
    """

    def __init__(self, path: str | None) -> None:
        self.path = path
        self._last: dict[str, dict] = {}
        if path and os.path.isfile(path):
            with open(path, encoding="utf-8") as f:
                for line in f:
                    try:
                        record = json.loads(line)
                    except ValueError:
                        # A run killed mid-write leaves a cut last line.
                        continue
                    if isinstance(record, dict) and record.get("key"):
                        self._last[record["key"]] = record

    def __len__(self) -> int:
        return len(self._last)

    def get(self, key: str) -> dict | None:
        return self._last.get(key)

    def record(self, record: dict) -> None:
        self._last[record["key"]] = record
        if not self.path:
            return
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")


def _norm_name(name: str) -> str:
    return " ".join((name or "").split()).lower()


class CourtIndex:
    """OLDP courts, for resolving worklist courts and checking candidates.

    Args:
        courts: Court records of the OLDP courts API (``id``, ``name``,
            ``code``, ``slug``, ``court_type``, ``state``, ``aliases``).
    """

    def __init__(self, courts: list[dict]) -> None:
        self._by_ref: dict[str, dict] = {}
        self._by_name: dict[str, set[int]] = {}
        for court in courts:
            for ref in (court.get("code"), court.get("slug")):
                if ref:
                    self._by_ref.setdefault(str(ref).lower(), court)
            names = [court.get("name", ""), *(court.get("aliases") or "").splitlines()]
            for name in names:
                if _norm_name(name):
                    self._by_name.setdefault(_norm_name(name), set()).add(court["id"])
        self._by_id = {court["id"]: court for court in courts}

    def resolve(self, ref: str) -> dict | None:
        """The court for a code, slug, name or alias; ``None`` if unknown
        or if the name stands for several courts."""
        court = self._by_ref.get((ref or "").strip().lower())
        if court:
            return court
        ids = self._by_name.get(_norm_name(ref), set())
        return self._by_id[next(iter(ids))] if len(ids) == 1 else None

    def matches(self, candidate_name: str, court: dict) -> bool | None:
        """Whether a candidate's court name means *court*.

        Returns:
            ``True`` if the name is a name or alias of *court*; ``False``
            if it is one of another court, or names another court type;
            ``None`` if the name is unknown to OLDP (cannot tell).
        """
        ids = self._by_name.get(_norm_name(candidate_name))
        if ids:
            return court["id"] in ids
        type_code = extract_type_code(candidate_name or "")
        if type_code and court.get("court_type") and type_code != court["court_type"]:
            return False
        return None


@dataclass
class BatchOptions:
    """Knobs of one batch run.

    Attributes:
        providers: Only work on items routed to these providers.
        limit: Stop after this many items were sent to a provider (0 = all).
        max_per_item: Most decisions to ingest for one item without a date;
            more candidates than this are reported as ``ambiguous``.
        retry_after_days: Ask again for ``not_found`` and similar outcomes
            once they are this old.
        max_provider_errors: Stop using a provider for the rest of the run
            after this many errors in a row.
    """

    providers: frozenset[str] = frozenset()
    limit: int = 0
    max_per_item: int = 3
    retry_after_days: int = 90
    max_provider_errors: int = 3


class LookupBatch:
    """Works a worklist through the lookup providers.

    Args:
        provider_caps: Lookup provider name -> its ``LookupCapability``,
            in routing order (the first provider covering a court wins).
        make_provider: Builds the provider instance for a name. Called
            once per provider and run; the instance is closed afterwards.
        sink: Receives the cases (``write_case``).
        state: Outcomes of earlier runs.
        load_courts: Returns the OLDP court records. Only called when an
            item names a court.
        make_delivered: Returns the delivered state for a provider name.
        oldp_has_case: ``(court, item) -> bool``, asks OLDP whether it holds
            the decision; ``None`` disables the check.
        options: See :class:`BatchOptions`.
        now: Clock, for tests.
    """

    def __init__(
        self,
        *,
        provider_caps: dict[str, LookupCapability],
        make_provider: Callable[[str], object],
        sink,
        state: BatchState,
        load_courts: Callable[[], list[dict]],
        make_delivered: Callable[[str], object] | None = None,
        oldp_has_case: Callable[[dict, WorklistItem], bool] | None = None,
        options: BatchOptions | None = None,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self.provider_caps = provider_caps
        self.make_provider = make_provider
        self.sink = sink
        self.state = state
        self.load_courts = load_courts
        self.make_delivered = make_delivered or (lambda name: NullDeliveredSet())
        self.oldp_has_case = oldp_has_case
        self.options = options or BatchOptions()
        self.now = now or (lambda: datetime.now(timezone.utc))
        self._courts: CourtIndex | None = None
        self.counts: Counter[str] = Counter()
        self.by_provider: dict[str, Counter[str]] = {}
        self.disabled: dict[str, str] = {}
        self.results: list[dict] = []

    # -- routing -------------------------------------------------------

    def _court_index(self) -> CourtIndex:
        if self._courts is None:
            self._courts = CourtIndex(self.load_courts())
        return self._courts

    def _route(self, item: WorklistItem) -> tuple[str | None, dict | None, str]:
        """Provider and court record for an item.

        Returns:
            ``(provider, court, reason)``; ``provider`` is ``None`` when no
            lookup provider covers the item, with the reason.
        """
        court = self._court_index().resolve(item.court) if item.court else None
        if item.provider:
            if item.provider not in self.provider_caps:
                return None, court, f"unknown lookup provider {item.provider!r}"
            return item.provider, court, ""
        if not item.court:
            return None, None, "item has neither court nor provider"
        if court is None:
            return None, None, f"court {item.court!r} is not an OLDP court"
        for name, cap in self.provider_caps.items():
            if filter_courts([court], cap):
                return name, court, ""
        return None, court, f"no lookup provider covers {court.get('name')!r}"

    # -- state ---------------------------------------------------------

    def _settled(self, item: WorklistItem) -> str | None:
        """Why an earlier outcome makes this item a skip, or ``None``."""
        prior = self.state.get(item.key)
        if not prior:
            return None
        status = prior.get("status")
        if status in SETTLED:
            return "skipped_done"
        if status in RETRY_LATER:
            try:
                at = datetime.fromisoformat(prior.get("at", ""))
            except ValueError:
                return None
            age = self.now() - at
            if age < timedelta(days=self.options.retry_after_days):
                return "skipped_recent"
        return None

    def _finish(
        self,
        item: WorklistItem,
        status: str,
        provider: str | None = None,
        reason: str = "",
        **extra,
    ) -> None:
        record = {
            "key": item.key,
            "status": status,
            "at": self.now().isoformat(timespec="seconds"),
            "provider": provider or "",
        }
        if reason:
            record["reason"] = reason
        record.update({k: v for k, v in extra.items() if v})
        record["item"] = item.raw
        self.state.record(record)
        self.results.append(record)
        self.counts[status] += 1
        if provider:
            self.by_provider.setdefault(provider, Counter())[status] += 1
        logger.info(
            "%s: %s%s%s",
            item.label or "?",
            status,
            f" via {provider}" if provider else "",
            f" ({reason})" if reason else "",
        )

    # -- the loop ------------------------------------------------------

    def run(self, items: Iterable[WorklistItem]) -> dict:
        """Process the worklist and return the run summary."""
        queues: dict[str, list[tuple[WorklistItem, dict | None]]] = {}
        seen: set[str] = set()
        for item in items:
            self.counts["items"] += 1
            if not (item.file_number or item.ecli):
                self._finish(item, INVALID, reason="no file_number or ecli")
                continue
            if item.key in seen:
                self.counts["duplicates"] += 1
                continue
            seen.add(item.key)
            skip = self._settled(item)
            if skip:
                self.counts[skip] += 1
                continue
            provider, court, reason = self._route(item)
            if provider is None:
                self._finish(item, NO_PROVIDER, reason=reason)
                continue
            if self.options.providers and provider not in self.options.providers:
                self.counts["other_provider"] += 1
                continue
            queues.setdefault(provider, []).append((item, court))

        budget = self.options.limit or None
        for provider_name, queue in queues.items():
            if budget is not None and budget <= 0:
                self.counts["over_limit"] += len(queue)
                continue
            used = self._run_provider(provider_name, queue, budget)
            if budget is not None:
                budget -= used

        return self.summary()

    def _run_provider(
        self,
        name: str,
        queue: list[tuple[WorklistItem, dict | None]],
        budget: int | None,
    ) -> int:
        """Work one provider's items; returns how many reached the provider."""
        provider = None
        delivered = None
        used = 0
        errors_in_a_row = 0
        try:
            for position, (item, court) in enumerate(queue):
                if name in self.disabled:
                    self.counts["deferred"] += len(queue) - position
                    break
                if budget is not None and used >= budget:
                    self.counts["over_limit"] += len(queue) - position
                    break

                if court and self.oldp_has_case and item.file_number:
                    try:
                        if self.oldp_has_case(court, item):
                            self._finish(item, EXISTS, name, reason="already in OLDP")
                            continue
                    except Exception as exc:  # noqa: BLE001 — check is optional
                        logger.warning("OLDP check failed for %s: %s", item.label, exc)

                if provider is None:
                    provider = self.make_provider(name)
                    delivered = self.make_delivered(name)
                used += 1
                try:
                    self._lookup(name, provider, delivered, item, court)
                    errors_in_a_row = 0
                except BlockedHostError as exc:
                    self._finish(item, ERROR, name, reason=f"blocked: {exc}")
                    self.disabled[name] = f"host blocked: {exc}"
                except Exception as exc:  # noqa: BLE001 — one item must not end the run
                    self._finish(
                        item, ERROR, name, reason=f"{type(exc).__name__}: {exc}"
                    )
                    errors_in_a_row += 1
                    if errors_in_a_row >= self.options.max_provider_errors > 0:
                        self.disabled[name] = f"{errors_in_a_row} errors in a row"
        finally:
            close = getattr(provider, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:  # noqa: BLE001 — best-effort cleanup
                    pass
        return used

    def _lookup(self, name, provider, delivered, item: WorklistItem, court) -> None:
        """Search, select, fetch and post one item. Raises on upstream errors."""
        keys = self.provider_caps[name].keys
        ecli = item.ecli if "ecli" in keys else ""
        if not (item.file_number or ecli):
            self._finish(item, INVALID, name, reason=f"{name} cannot search by ECLI")
            return

        try:
            candidates = provider.lookup_search(
                file_number=item.file_number or None,
                ecli=ecli or None,
                court_hint=(court or {}).get("slug") or item.court or None,
                date=item.date or None,
                limit=max(10, self.options.max_per_item + 1),
            )
        except ValueError as exc:
            # The provider rejects the query itself (not its kind of file number).
            self._finish(item, INVALID, name, reason=str(exc))
            return
        if not candidates:
            self._finish(item, NOT_FOUND, name)
            return

        chosen, reason = self._select(candidates, item, court)
        if not chosen:
            status = AMBIGUOUS if reason.startswith("ambiguous") else NOT_FOUND
            self._finish(item, status, name, reason=reason)
            return

        outcomes: list[str] = []
        notes: list[str] = []
        doc_ids: list[str] = []
        for candidate in chosen:
            outcome, note = self._ingest(provider, delivered, item, candidate)
            outcomes.append(outcome)
            doc_ids.append(candidate["doc_id"])
            if note:
                notes.append(note)

        # The best outcome decides: one ingested decision settles the item.
        for status in (INGESTED, EXISTS, ERROR, INVALID, UNAVAILABLE, NOT_FOUND):
            if status in outcomes:
                break
        self._finish(item, status, name, reason="; ".join(notes), doc_ids=doc_ids)

    def _select(
        self, candidates: list[dict], item: WorklistItem, court: dict | None
    ) -> tuple[list[dict], str]:
        """Candidates to ingest for an item, or the reason there are none."""
        if court:
            index = self._court_index()
            kept = [
                c
                for c in candidates
                if index.matches(c.get("court_name", ""), court) is not False
            ]
            if not kept:
                courts = sorted({c.get("court_name", "") for c in candidates})
                return [], f"other court: {', '.join(courts)}"
            candidates = kept
        elif len({_norm_name(c.get("court_name", "")) for c in candidates}) > 1:
            courts = sorted({c.get("court_name", "") for c in candidates})
            return [], f"ambiguous: courts {', '.join(courts)} and no court given"

        if item.date:
            # A candidate without a date is checked after the fetch.
            kept = [c for c in candidates if c.get("date") in ("", item.date)]
            if not kept:
                dates = sorted({c.get("date", "") for c in candidates})
                return [], f"other date: {', '.join(dates)}"
            return kept, ""

        if len(candidates) > self.options.max_per_item:
            return [], f"ambiguous: {len(candidates)} decisions and no date given"
        return candidates, ""

    def _ingest(
        self, provider, delivered, item: WorklistItem, candidate: dict
    ) -> tuple[str, str]:
        """Fetch one candidate and post it. Returns ``(outcome, note)``."""
        doc_id = candidate["doc_id"]
        source_url = provider.lookup_source_url(doc_id)
        if source_url and delivered.is_known(source_url):
            return EXISTS, "already delivered"

        case = provider.lookup_fetch(doc_id)
        if case is None:
            return UNAVAILABLE, f"{doc_id}: document not retrievable"
        if item.date and case.get("date") != item.date:
            return NOT_FOUND, f"{doc_id}: other date {case.get('date')}"

        case = sanitise_case(case)
        problem = validate_case(case)
        if problem:
            return INVALID, f"{doc_id}: {problem}"
        if provider.SOURCE.get("name"):
            case["source"] = provider.SOURCE

        try:
            self.sink.write_case(case)
            outcome = INGESTED
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code != 409:
                detail = ""
                if exc.response is not None:
                    detail = f" - {exc.response.text[:200]}"
                return ERROR, f"{doc_id}: OLDP API: {exc}{detail}"
            outcome = EXISTS
        # Only a URL known before the fetch can save a fetch next time.
        if source_url:
            delivered.add(case.get("source_url", ""))
        return outcome, ""

    # -- reporting -----------------------------------------------------

    def summary(self) -> dict:
        """Counts of the run; ``partial`` if anything errored or was cut short."""
        failed = self.counts[ERROR] or self.disabled
        return {
            "status": "partial" if failed else "ok",
            "counts": dict(sorted(self.counts.items())),
            "providers": {
                name: dict(sorted(counts.items()))
                for name, counts in sorted(self.by_provider.items())
            },
            "disabled_providers": self.disabled,
            "state_file": self.state.path or "",
        }
