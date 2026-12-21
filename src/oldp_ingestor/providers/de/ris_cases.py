"""RIS case law provider.

Fetches court decisions from the Rechtsinformationsportal des Bundes
(RIS) API endpoint ``GET /v1/rechtsprechung``.

The API renamed its case-law endpoints in October 2026: the former
``/v1/case-law`` paths now return ``410 Gone`` and point at
``/v1/rechtsprechung``. Filter parameters were renamed at the same time
(``courtType`` -> ``court``, ``decisionDateFrom/To`` -> ``dateFrom/To``),
and the detail payload switched to German field names (``leitsatz``,
``orientierungssatz``, ...).

API docs: https://docs.rechtsinformationen.bund.de/
"""

import logging
import re
from datetime import date, timedelta

import requests

from oldp_ingestor.providers.base import CaseProvider
from oldp_ingestor.providers.de.ris_common import (
    BASE_URL,
    MAX_PAGE_SIZE,
    MIN_CONTENT_LENGTH,
    RISBaseClient,
    extract_body,
)
from oldp_ingestor.providers.lookup import (
    LookupCapability,
    LookupMixin,
    normalise_file_number,
)

logger = logging.getLogger(__name__)

#: Base path of all case-law endpoints (list, detail, ``.html``, ``courts``).
CASE_LAW_PATH = "/v1/rechtsprechung"


def html_path(document_number: str, record: dict | None = None) -> str:
    """API path of a decision's HTML rendering.

    Uses the ``text/html`` ``contentUrl`` from the record's ``encoding`` list
    (list items and the detail payload both carry it). Without one, falls back
    to ``/v1/rechtsprechung/{nr}/{nr}.html``, the layout RIS serves since
    2026-12; the former ``/v1/rechtsprechung/{nr}.html`` now returns 404.

    Args:
        document_number: The RIS document number.
        record: List item or detail payload of the decision, if at hand.

    Returns:
        Path relative to the API base URL.
    """
    for enc in (record or {}).get("encoding") or []:
        if enc.get("encodingFormat") == "text/html" and enc.get("contentUrl"):
            return enc["contentUrl"]
    return f"{CASE_LAW_PATH}/{document_number}/{document_number}.html"


def case_source_url(base_url: str, document_number: str) -> str:
    """Stable ``source_url`` of a RIS decision in OLDP.

    Kept in the original ``/v1/rechtsprechung/{nr}.html`` form even though RIS
    moved the HTML: cases already in OLDP carry this URL, and changing it would
    make the same decision look like a different source.
    """
    return f"{base_url}{CASE_LAW_PATH}/{document_number}.html"


# RIS lists some decisions before their text is published: the HTML body
# then holds only the ``<h1 id="title">`` heading ("BAG, Urteil vom
# 5. August 2026 - 7 AZR 288/24"), with norms and lower courts in the
# ``<head>``. Such a case would be created with the heading as its only text
# and never updated (existing cases come back as 409), so it is skipped and
# picked up by a later run once the text is there.
_TITLE_RE = re.compile(r"<h1\b[^>]*>.*?</h1>", re.DOTALL | re.IGNORECASE)
_TAG_RE = re.compile(r"<[^>]+>")


def _has_text_beyond_title(body: str) -> bool:
    """Return True if *body* has any text outside the ``<h1>`` heading."""
    return bool(_TAG_RE.sub("", _TITLE_RE.sub("", body)).strip())


# All federal courts indexed by the RIS API. The codes match both the
# RIS ``court`` filter and the OLDP ``court_type`` column, so a
# single list serves the upstream query and the OLDP-side coverage
# declaration used by the lookup mixin.
_RIS_COURT_TYPES = ("BGH", "BFH", "BVerwG", "BAG", "BSG", "BPatG", "BVerfG")
# Lookup court hints come as RIS code or as OLDP slug ("bgh").
_RIS_COURT_BY_LOWER = {code.lower(): code for code in _RIS_COURT_TYPES}

#: ``totalItems`` on the list endpoint is capped at this value (the search
#: backend stops counting there). Counts that reach it are split by date.
_RIS_TOTAL_CAP = 10_000

#: Lower bound used when a capped count has to be split but no
#: ``date_from`` was given (the oldest RIS decisions are from the 1950s).
_RIS_EARLIEST_DATE = "1949-01-01"


# Override court labels that the RIS API returns with a redundant
# seat-city suffix. The legacy ``/v1/case-law/courts`` endpoint emitted
# entries like ``id="BGH Karlsruhe" label="Bundesgerichtshof Karlsruhe"``
# for every German federal court — the trailing city is the court's
# seat, not part of the institutional name. Posting the label verbatim
# to the OLDP API yielded 400 ``court_not_found`` (e.g. prod
# 2026-05-28 02:15:13 for ``Bundesgerichtshof Karlsruhe``: OLDP only
# knows the canonical name without the seat suffix).
#
# Keys are RIS court codes (the ``courtName`` field on each case item
# and the ``id`` field on the courts endpoint). Values are the canonical
# OLDP court names.
#
# Since the October 2026 API rename the codes are bare (``BGH``) and the
# courts endpoint labels some courts with the abbreviation only
# (``id="BVerwG" label="BVerwG"``), which OLDP cannot resolve either —
# so the bare codes are mapped explicitly too. The seat-suffixed keys are
# kept for documents that still carry the old codes.
_RIS_COURT_LABEL_OVERRIDES: dict[str, str] = {
    "BGH": "Bundesgerichtshof",
    "BFH": "Bundesfinanzhof",
    "BVerwG": "Bundesverwaltungsgericht",
    "BPatG": "Bundespatentgericht",
    "BAG": "Bundesarbeitsgericht",
    "BSG": "Bundessozialgericht",
    "BVerfG": "Bundesverfassungsgericht",
    "BGH Karlsruhe": "Bundesgerichtshof",
    "BFH München": "Bundesfinanzhof",
    "BVerwG Leipzig": "Bundesverwaltungsgericht",
    "BPatG München": "Bundespatentgericht",
    "BAG Erfurt": "Bundesarbeitsgericht",
    "BSG Kassel": "Bundessozialgericht",
    "BVerfG Karlsruhe": "Bundesverfassungsgericht",
}


class RISCaseProvider(LookupMixin, RISBaseClient, CaseProvider):
    """Fetches case law from the RIS API.

    Date filters are sent to the API as ``dateFrom`` / ``dateTo`` (honoured
    server-side since the ``/v1/rechtsprechung`` rename). They are also
    re-checked client-side via
    :meth:`~oldp_ingestor.providers.base.CaseProvider._is_within_date_range`
    as a safety net: the legacy endpoint silently ignored its date
    parameters and always returned the newest 10,000 decisions.

    Because the API returns results in **descending** date order (newest
    first), iteration stops as soon as a decision date falls before
    ``date_from``, avoiding unnecessary page fetches.

    Args:
        court: Optional court code filter (e.g. ``"BGH"``).
        date_from: Optional start date filter (ISO 8601).
        date_to: Optional end date filter (ISO 8601).
        limit: Maximum number of cases to return (client-side).
        request_delay: Delay in seconds between API requests.
        proxy: Optional HTTP proxy URL (e.g. ``"http://user:pass@host:port"``).
    """

    # The federal courts publish weeks to months after the decision date
    # (2026-12-01: RIS listed 70 decisions dated November, 218 dated October,
    # against ~350 a month once complete). With the 7-day default the cron
    # run saw almost none of them: from March to September 2026 OLDP got
    # 3-67 federal decisions a month out of 300-420.
    LOOKBACK_DAYS = 90

    SOURCE = {
        "name": "Rechtsinformationssystem des Bundes (RIS)",
        "homepage": BASE_URL,
    }

    # Citation-based lookup capability. ``court_types`` doubles as both
    # the OLDP coverage declaration (these court_type codes are the
    # exact federal-court codes OLDP carries) and the upstream filter
    # used in :meth:`lookup_search`.
    LOOKUP_CAPABILITY = LookupCapability(
        keys=("file_number", "ecli", "court"),
        court_filter={"court_types": list(_RIS_COURT_TYPES)},
        cost="low",
    )

    def __init__(
        self,
        court: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int | None = None,
        request_delay: float = 0.2,
        proxy: str | None = None,
    ):
        super().__init__(request_delay=request_delay, proxy=proxy)
        self.court = court
        self.date_from = date_from
        self.date_to = date_to
        self.limit = limit
        self._court_labels: dict[str, str] | None = None

    def _fetch_courts(self) -> list[dict]:
        """``GET /v1/rechtsprechung/courts`` as a list of ``{id, label, count}``.

        The endpoint returns a plain JSON list, not a hydra collection.
        """
        data = self._get_json(f"{CASE_LAW_PATH}/courts")
        return data if isinstance(data, list) else data.get("member", [])

    @classmethod
    def coverage_court_filter_for(cls, court: str) -> dict | None:
        """``--court BGH`` counts the OLDP court of that federal court type."""
        return {"court_types": [court]} if court in _RIS_COURT_TYPES else None

    def count_cases(self, date_from: str | None, date_to: str | None) -> int:
        """Count decisions via ``totalItems`` (or the courts endpoint).

        Without a date range the per-court ``count`` of
        ``/v1/rechtsprechung/courts`` is exact. With a range, the list
        endpoint's ``totalItems`` is used; it is capped at 10,000, so a
        capped range is split in half until every part is below the cap.
        """
        if not date_from and not date_to:
            return sum(
                int(c.get("count") or 0)
                for c in self._fetch_courts()
                if not self.court or c.get("id") == self.court
            )
        return self._count_range(date_from, date_to)

    def _count_range(self, date_from: str | None, date_to: str | None) -> int:
        params: dict = {"size": 1, "pageIndex": 0}
        if self.court:
            params["court"] = self.court
        if date_from:
            params["dateFrom"] = date_from
        if date_to:
            params["dateTo"] = date_to
        total = int(self._get_json(CASE_LAW_PATH, **params).get("totalItems") or 0)
        if total < _RIS_TOTAL_CAP:
            return total
        start = date.fromisoformat(date_from or _RIS_EARLIEST_DATE)
        end = date.fromisoformat(date_to) if date_to else date.today()
        if end <= start:
            # A single day with >= 10,000 decisions cannot be split further.
            return total
        mid = start + (end - start) // 2
        return self._count_range(start.isoformat(), mid.isoformat()) + (
            self._count_range((mid + timedelta(days=1)).isoformat(), end.isoformat())
        )

    def _fetch_court_labels(self) -> dict[str, str]:
        """Fetch court code-to-label mapping from ``GET /v1/rechtsprechung/courts``.

        The endpoint returns a JSON list of objects with ``id`` (court code)
        and ``label`` (full name).

        Returns:
            Dict mapping court codes (e.g. ``"BGH"``) to full names
            (e.g. ``"Bundesgerichtshof"``).
        """
        return {
            c["id"]: c["label"]
            for c in self._fetch_courts()
            if "id" in c and "label" in c
        }

    def _resolve_court_name(self, court_code: str) -> str:
        """Resolve a court code to its full name, with lazy loading and fallback.

        Overrides in :data:`_RIS_COURT_LABEL_OVERRIDES` take precedence —
        the RIS API ships federal-court labels with a seat-city suffix
        that OLDP cannot resolve (see the override table for context).

        If the courts endpoint fails, an empty dict is cached for the lifetime
        of this provider instance (one CLI run).  Subsequent calls fall back to
        the raw court code — this is intentional fail-open behaviour that
        preserves data with degraded court names rather than aborting the run.
        """
        if court_code in _RIS_COURT_LABEL_OVERRIDES:
            return _RIS_COURT_LABEL_OVERRIDES[court_code]
        if self._court_labels is None:
            try:
                self._court_labels = self._fetch_court_labels()
            except requests.RequestException as exc:
                logger.warning("Failed to fetch court labels: %s", exc)
                self._court_labels = {}
        return self._court_labels.get(court_code, court_code)

    def _fetch_case_html(
        self, document_number: str, record: dict | None = None
    ) -> str | None:
        """Fetch HTML content for a case decision.

        A failed download is recorded as a source error, so a run in which
        RIS stops serving the HTML ends ``partial`` instead of a clean ``ok``
        with zero cases.

        Args:
            document_number: The RIS document number.
            record: List item or detail payload, for its HTML ``contentUrl``
                (see :func:`html_path`).

        Returns:
            Extracted body HTML, or ``None`` on failure.
        """
        try:
            html = self._get_text(html_path(document_number, record))
            body = extract_body(html)
            if len(body) < MIN_CONTENT_LENGTH:
                logger.debug(
                    "Skipping %s: content too short (%d chars)",
                    document_number,
                    len(body),
                )
                return None
            if not _has_text_beyond_title(body):
                logger.info(
                    "Skipping %s: no decision text yet (heading only)",
                    document_number,
                )
                return None
            return body
        except requests.RequestException as exc:
            self.record_source_error(
                "Failed to fetch HTML for case %s: %s",
                document_number,
                exc,
                logger=logger,
            )
            return None

    def _fetch_case_detail(self, document_number: str) -> dict | None:
        """Fetch case detail JSON for abstract fields.

        Returns:
            Detail dict, or ``None`` on failure.
        """
        try:
            return self._get_json(f"{CASE_LAW_PATH}/{document_number}")
        except requests.RequestException as exc:
            logger.debug("Failed to fetch detail for case %s: %s", document_number, exc)
            return None

    #: Abstract source fields in priority order. The detail payload uses
    #: German names since the ``/v1/rechtsprechung`` rename; the English
    #: names of the legacy ``/v1/case-law`` payload are kept as fallbacks
    #: at the same priority (Leitsatz = guidingPrinciple, Orientierungssatz
    #: = headnote, sonstiger Orientierungssatz = otherHeadnote).
    ABSTRACT_FIELDS = (
        "leitsatz",
        "guidingPrinciple",
        "orientierungssatz",
        "headnote",
        "sonstigerOrientierungssatz",
        "otherHeadnote",
        "tenor",
    )

    @classmethod
    def _build_abstract(cls, detail: dict) -> str | None:
        """Extract the best abstract text from a case detail response.

        Prefers the Leitsatz (``leitsatz`` / ``guidingPrinciple``), then the
        Orientierungssatz, the other Orientierungssatz, and finally the
        ``tenor``.  Returns ``None`` if all are empty.
        Truncates to 50 000 characters.
        """
        for field in cls.ABSTRACT_FIELDS:
            value = detail.get(field)
            if value and isinstance(value, str) and value.strip():
                return value.strip()[:50000]
        return None

    @staticmethod
    def _map_case(
        item: dict, content: str, abstract: str | None, source_url: str = ""
    ) -> dict:
        """Map RIS case-law fields to OLDP case dict format."""
        file_numbers = item.get("fileNumbers", [])
        file_number = file_numbers[0] if file_numbers else ""

        case: dict = {
            "court_name": item.get("courtName", ""),
            "file_number": file_number,
            "date": item.get("decisionDate", ""),
            "content": content,
            "source_url": source_url,
        }

        # Optional fields
        if item.get("documentType"):
            case["type"] = item["documentType"]
        if item.get("ecli"):
            case["ecli"] = item["ecli"]
        if item.get("headline"):
            case["title"] = item["headline"]
        if abstract:
            case["abstract"] = abstract

        return case

    def get_cases(self) -> list[dict]:
        """Fetch case law from ``GET /v1/rechtsprechung``.

        Paginates through the list endpoint, fetches HTML content and
        detail for each decision, and returns mapped case dicts.
        """
        cases = []
        page_index = 0
        total_items = None

        while True:
            params: dict = {"size": MAX_PAGE_SIZE, "pageIndex": page_index}
            if self.court:
                params["court"] = self.court
            if self.date_from:
                params["dateFrom"] = self.date_from
            if self.date_to:
                params["dateTo"] = self.date_to

            try:
                data = self._get_json(CASE_LAW_PATH, **params)
            except requests.HTTPError as exc:
                if exc.response is not None and exc.response.status_code == 422:
                    # The API returns 422 when pageIndex exceeds the 10 000-item cap.
                    logger.debug(
                        "422 on page %d — reached API boundary, stopping", page_index
                    )
                    break
                raise
            members = data.get("member", [])

            if not members:
                break

            if total_items is None:
                total_items = data.get("totalItems", "?")
                logger.info("Fetching cases (total available: %s)...", total_items)

            logger.info(
                "Page %d: processing %d items (%d/%s)...",
                page_index,
                len(members),
                len(cases) + len(members),
                total_items,
            )

            done = False
            for member in members:
                item = member.get("item", member)
                document_number = item.get("documentNumber", "")

                if not document_number:
                    logger.debug("Skipping case with missing documentNumber")
                    continue

                # Client-side safety net for the date filter (see class docstring).
                # Results are in descending date order, so once we pass date_from
                # all remaining pages are also out of range.
                decision_date = item.get("decisionDate", "")
                if not self._is_within_date_range(decision_date):
                    if (
                        self.date_from
                        and decision_date
                        and decision_date < self.date_from
                    ):
                        logger.info(
                            "Reached cases before date_from (%s) at %s, stopping",
                            self.date_from,
                            decision_date,
                        )
                        done = True
                        break
                    continue

                # Fetch HTML content
                content = self._fetch_case_html(document_number, item)
                if content is None:
                    continue

                # Fetch detail for abstract (optional)
                detail = self._fetch_case_detail(document_number)
                abstract = self._build_abstract(detail) if detail else None

                # Resolve court name
                court_code = item.get("courtName", "")
                if court_code:
                    item = dict(item)  # avoid mutating original
                    item["courtName"] = self._resolve_court_name(court_code)

                case = self._map_case(
                    item,
                    content,
                    abstract,
                    source_url=case_source_url(self.base_url, document_number),
                )
                cases.append(case)

                if self.limit and len(cases) >= self.limit:
                    return cases

            if done:
                break

            # Check if there's a next page
            view = data.get("view", {})
            if not view.get("next"):
                break
            page_index += 1

        return cases

    # ------------------------------------------------------------------
    # Targeted citation-based lookup (LookupMixin)
    # ------------------------------------------------------------------

    @staticmethod
    def _normalise_file_number(fn: str) -> str:
        """Normalise an Aktenzeichen for exact-match comparison.

        Strips whitespace and collapses internal runs so ``"VI ZR 123/22"``
        and ``"VI  ZR 123/22"`` compare equal. Case-insensitive on the
        senate letters (lowercase is unusual but documents do appear with
        both forms).
        """
        return normalise_file_number(fn)

    def lookup_search(
        self,
        file_number: str | None = None,
        ecli: str | None = None,
        court_hint: str | None = None,
        date: str | None = None,
        limit: int = 10,
    ) -> list[dict]:
        """Search RIS for candidates matching a citation.

        Uses the list endpoint's ``fileNumber`` / ``ecli`` filters. The
        file-number filter matches by prefix (``VI ZR 127`` lists
        ``VI ZR 127/10``, ``VI ZR 127/11``, ...), so candidates are still
        filtered client-side to the exact file number. (``searchTerm``,
        used before, is a full-text search: 680 hits for
        ``VI ZR 127/22`` on 2026-12-21, the exact one not on page one.)

        ``court_hint`` is only applied when it matches a known RIS court
        code (``court`` filter, any case, so the OLDP slug ``bgh`` works
        too); arbitrary court names are ignored rather than producing a
        confusing empty result.
        """
        if not (file_number or ecli):
            raise ValueError("lookup_search requires file_number or ecli")

        # Prefer the more specific identifier.
        params: dict = {"size": min(max(int(limit) * 3, 30), MAX_PAGE_SIZE)}
        if ecli:
            params["ecli"] = ecli
        else:
            params["fileNumber"] = file_number
        court = _RIS_COURT_BY_LOWER.get((court_hint or "").strip().lower())
        if court:
            params["court"] = court

        data = self._get_json(CASE_LAW_PATH, **params)
        members = data.get("member", [])

        norm_fn = self._normalise_file_number(file_number) if file_number else ""

        candidates: list[dict] = []
        for member in members:
            item = member.get("item", member)
            item_ecli = item.get("ecli", "") or ""
            item_fns = [
                self._normalise_file_number(f) for f in item.get("fileNumbers", [])
            ]

            if ecli and item_ecli != ecli:
                continue
            if file_number and norm_fn not in item_fns:
                continue

            doc_number = item.get("documentNumber", "")
            if not doc_number:
                continue

            file_numbers = item.get("fileNumbers", [])
            candidates.append(
                {
                    "doc_id": doc_number,
                    "court_name": self._resolve_court_name(item.get("courtName", "")),
                    "file_number": file_numbers[0] if file_numbers else "",
                    "date": item.get("decisionDate", "") or "",
                    "ecli": item_ecli,
                    "type": item.get("documentType", "") or "",
                    "snippet": (item.get("headline", "") or "")[:200],
                }
            )
            if len(candidates) >= limit:
                break
        return candidates

    def lookup_source_url(self, doc_id: str) -> str | None:
        return case_source_url(self.base_url, doc_id)

    def lookup_fetch(self, doc_id: str) -> dict | None:
        """Fetch a full RIS case by ``documentNumber``.

        Reuses the same HTML + detail + abstract pipeline as
        :meth:`get_cases`, returning a case dict with the same shape.
        ``None`` is returned when the HTML body is missing or shorter
        than :data:`MIN_CONTENT_LENGTH` — both signal a structurally
        broken document that the caller should treat as ``not_found``
        rather than retrying.
        """
        detail = self._fetch_case_detail(doc_id) or {}
        content = self._fetch_case_html(doc_id, detail)
        if content is None:
            return None

        # Compose a search-item-shaped dict for _map_case from the detail
        # payload. The ``/v1/rechtsprechung`` detail uses German field names
        # (``aktenzeichenListe``, ``datum``, ...); the legacy English names
        # are kept as fallbacks.
        def _first(*keys):
            for key in keys:
                if detail.get(key):
                    return detail[key]
            return None

        item = {
            "courtName": self._resolve_court_name(_first("courtName", "gericht") or ""),
            "fileNumbers": _first("fileNumbers", "aktenzeichenListe") or [],
            "decisionDate": _first("decisionDate", "datum") or "",
            "documentType": _first("documentType", "dokumenttyp") or "",
            "ecli": detail.get("ecli", "") or "",
            "headline": _first("headline", "kurztitel") or "",
        }
        abstract = self._build_abstract(detail) if detail else None
        return self._map_case(
            item, content, abstract, source_url=case_source_url(self.base_url, doc_id)
        )
