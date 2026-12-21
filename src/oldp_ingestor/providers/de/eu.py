"""Provider for EUR-Lex (European Court of Justice case law).

Fetches case law from EUR-Lex using the CELLAR SPARQL endpoint for ECLI search
and the EUR-Lex HTML endpoint for full-text content.

Two-step pipeline:
1. SPARQL query to CELLAR for ECLI identifiers + metadata (paginated)
2. HTML full text from EUR-Lex per CELEX number -> content

Content is fetched from EUR-Lex (eur-lex.europa.eu/legal-content/) as the
primary source, with CELLAR (publications.europa.eu/resource/celex/) as
fallback. The SPARQL endpoint is public and requires no authentication.
"""

import datetime
import logging
import re
from urllib.parse import urljoin

import lxml.html
import requests
from lxml import etree

from oldp_ingestor.providers.base import CaseProvider
from oldp_ingestor.providers.lookup import (
    LookupCapability,
    LookupMixin,
    normalise_file_number,
)
from oldp_ingestor.providers.scraper_common import ScraperBaseClient

logger = logging.getLogger(__name__)

EURLEX_BASE_URL = "https://eur-lex.europa.eu"
CELLAR_BASE_URL = "https://publications.europa.eu"
CELLAR_SPARQL_URL = "https://publications.europa.eu/webapi/rdf/sparql"
EURLEX_SPARQL_PAGE_SIZE = 100
EURLEX_MIN_CONTENT_LEN = 10

# EUR-Lex occasionally answers a 200 with its portal *shell* instead of the
# document: the consent/login navigation wall, or an Official-Journal index
# page. Both are ~60-80 KB of site chrome that easily clear the length check
# but contain no judgment text — persisting them stores garbage cases
# (observed in prod 2026-06-03..04 and 2026-08-25). These markers appear in the
# shell but never in a genuine DE/TXT/HTML judgment rendition (verified against
# real judgments, which contain zero occurrences).
_EURLEX_NAVWALL_MARKER = "Skip to main content"
_EURLEX_OJ_INDEX_MARKER = "How to verify the authenticity of the Official Journal"

# CELEX sector 6 type code -> German case type name
_CELEX_TYPE_NAMES = {
    "CJ": "Urteil",
    "CO": "Beschluss",
    "CC": "Schlussantrag des Generalanwalts",
    "CS": "Pfändung",
    "CT": "Drittwiderspruch",
    "CV": "Gutachten",
    "CX": "Beschluss",
    "CD": "Entscheidung",
    "CP": "Stellungnahme",
    "CN": "Mitteilung neue Rechtssache",
    "CA": "Mitteilung Urteil",
    "CB": "Mitteilung Beschluss",
    "CU": "Mitteilung Gutachtenantrag",
    "CG": "Mitteilung: Gutachten",
    "TJ": "Urteil",
    "TO": "Beschluss",
    "TC": "Schlussantrag des Generalanwalts",
    "TT": "Drittwiderspruch",
    "TN": "Mitteilung neue Rechtssache",
    "TA": "Mitteilung Urteil",
    "TB": "Mitteilung Beschluss",
    "FJ": "Urteil",
    "FO": "Beschluss",
    "FT": "Drittwiderspruch",
    "FN": "Mitteilung neue Rechtssache",
    "FA": "Mitteilung Urteil",
    "FB": "Mitteilung Beschluss",
}

# ECLI court code -> German court name
_ECLI_COURT_NAMES = {
    "C": "Europäischer Gerichtshof",
    "T": "Gericht der Europäischen Union",
    "F": "Gericht für den öffentlichen Dienst der Europäischen Union",
}

# Unicode non-breaking hyphen (U+2011) used in EUR-Lex file numbers
_UNICODE_DASH = chr(8209)

# Lookup input. A case number, optionally with the court letter and a
# trailing procedure suffix ("C-131/12", "T-123/15", "309/85",
# "C-660/17 P"); an ECLI ("ECLI:EU:C:2014:317"); a sector-6 CELEX id.
_CASE_NUMBER_RE = re.compile(
    r"^(?:(?P<court>[ctf])-)?(?P<number>\d{1,4})/(?P<year>\d{2})\b"
)
_EU_ECLI_RE = re.compile(r"^ECLI:EU:[A-Z]:\d{4}:\d+$")
_CELEX_ID_RE = re.compile(r"^6\d{4}[A-Z]{2}\d{4}(?:\(\d+\))?$")


class EuCaseProvider(LookupMixin, ScraperBaseClient, CaseProvider):
    """Fetches case law from EUR-Lex (European Court of Justice).

    Uses the CELLAR SPARQL endpoint for ECLI search and EUR-Lex HTML
    endpoint for full-text content (with CELLAR as fallback).

    Supports server-side date filtering via SPARQL ``FILTER`` clauses on
    the ``?date`` variable. When date_from/date_to are set, the SPARQL
    query includes ``FILTER(?date >= "..."^^xsd:date)`` /
    ``FILTER(?date <= "..."^^xsd:date)`` so only matching ECLIs are
    returned from the CELLAR endpoint.

    Args:
        username: EUR-Lex web service username (unused, kept for CLI compat).
        password: EUR-Lex web service password (unused, kept for CLI compat).
        date_from: Optional start date filter (YYYY-MM-DD). Added as
            ``FILTER(?date >= ...)`` in the SPARQL query for server-side
            filtering.
        date_to: Optional end date filter (YYYY-MM-DD). Added as
            ``FILTER(?date <= ...)`` in the SPARQL query for server-side
            filtering.
        limit: Maximum number of cases to return.
        request_delay: Delay in seconds between requests.
    """

    SOURCE = {
        "name": "EUR-Lex",
        "homepage": "https://eur-lex.europa.eu/",
    }

    # OLDP state "Europäische Union" (courts EuGH, EuG, EuGöD).
    COVERAGE_COURT_FILTER = {"state_ids": [19]}
    COVERAGE_NOTE = (
        "distinct ECLIs in CELLAR by document date (all languages; OLDP only "
        "keeps those with German text)"
    )

    LOOKUP_CAPABILITY = LookupCapability(
        keys=("file_number", "ecli"),
        court_filter={"state_ids": [19]},
        cost="medium",
    )

    def __init__(
        self,
        username: str = "",
        password: str = "",
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int | None = None,
        request_delay: float = 0.2,
        proxy: str | None = None,
    ):
        super().__init__(
            base_url=EURLEX_BASE_URL, request_delay=request_delay, proxy=proxy
        )
        self.username = username
        self.password = password
        self.date_from = date_from or ""
        self.date_to = date_to or ""
        self.limit = limit

    def _build_sparql_query(self, limit: int, offset: int) -> str:
        """Build SPARQL query for ECLI search with optional date filters."""
        return (
            _sparql_query(
                "SELECT DISTINCT ?ecli ?date ?celex", self.date_from, self.date_to
            )
            + f"""
ORDER BY DESC(?date)
LIMIT {limit}
OFFSET {offset}"""
        )

    def _sparql_select(self, query: str) -> dict:
        """Run *query* against the CELLAR SPARQL endpoint, return its JSON."""
        resp = self._get(
            CELLAR_SPARQL_URL,
            params={"query": query, "format": "application/json"},
        )
        return resp.json()

    def count_cases(self, date_from: str | None, date_to: str | None) -> int:
        """Count distinct ECLIs in CELLAR for a document-date range.

        Runs the listing query of :meth:`_search_eclis` as one
        ``COUNT(DISTINCT ?ecli)`` SPARQL query, so the number matches what
        an ingest of the range would list (after its ECLI dedup).
        """
        data = self._sparql_select(
            _sparql_query("SELECT (COUNT(DISTINCT ?ecli) AS ?n)", date_from, date_to)
        )
        bindings = data.get("results", {}).get("bindings", [])
        if not bindings or "n" not in bindings[0]:
            raise ValueError("SPARQL count response has no ?n binding")
        return int(bindings[0]["n"]["value"])

    def _search_eclis(self) -> list[dict]:
        """Search CELLAR SPARQL endpoint for ECLI identifiers and metadata.

        Returns list of dicts with keys: ecli, date, celex.

        The CELLAR SPARQL endpoint is known to drop TLS connections
        mid-read (observed in prod 2026-05-16 04:15 UTC). A failed page
        request is treated as end-of-run: we return whatever pages have
        already been collected so the rest of ``get_cases()`` can proceed
        and cron picks up next time. The exception is logged at WARNING
        so genuine outages are still visible.
        """
        results: list[dict] = []
        offset = 0
        effective_limit = self.limit or 10000

        while len(results) < effective_limit:
            page_size = min(EURLEX_SPARQL_PAGE_SIZE, effective_limit - len(results))
            query = self._build_sparql_query(page_size, offset)

            try:
                data = self._sparql_select(query)
            except ValueError as exc:
                # Malformed/partial JSON body — treat the same as a network
                # drop: end the run cleanly with what we have.
                logger.warning(
                    "SPARQL response was not valid JSON at offset %d for %s: %s — "
                    "treating as end-of-run, returning %d ECLI(s) collected so far",
                    offset,
                    CELLAR_SPARQL_URL,
                    exc,
                    len(results),
                )
                break
            except (
                requests.RequestException,
                ConnectionError,
                TimeoutError,
                OSError,
            ) as exc:
                # Transient network failure (TLS reset, DNS, timeout, ...).
                # Treat as end-of-run: keep pages already collected and let
                # the caller process them. Cron will retry next run.
                logger.warning(
                    "SPARQL fetch failed at offset %d for %s: %s: %s — "
                    "treating as end-of-run, returning %d ECLI(s) collected so far",
                    offset,
                    CELLAR_SPARQL_URL,
                    type(exc).__name__,
                    exc,
                    len(results),
                )
                break

            bindings = data.get("results", {}).get("bindings", [])

            if not bindings:
                break

            page_results = [
                {
                    "ecli": b["ecli"]["value"],
                    "date": b.get("date", {}).get("value", ""),
                    "celex": b.get("celex", {}).get("value", ""),
                }
                for b in bindings
                if "ecli" in b
            ]
            results.extend(page_results)

            logger.info(
                "SPARQL page (offset %d): found %d ECLIs (total %d)",
                offset,
                len(page_results),
                len(results),
            )

            if len(page_results) < page_size:
                break

            offset += page_size

        if self.limit and len(results) > self.limit:
            results = results[: self.limit]

        deduped = _dedupe_by_ecli(results)
        if len(deduped) < len(results):
            logger.info("Deduplicated %d -> %d ECLIs", len(results), len(deduped))
        return deduped

    def _try_fetch_html(self, url: str, celex: str) -> tuple[str | None, bool]:
        """Try to fetch and parse HTML content from a URL.

        Returns ``(content, permanent_failure)``:
          * success: ``(html, False)``
          * transient (status 202 still-processing, WAF challenge,
            connection error): ``(None, False)`` — eligible for retry
            next run, no count against the retry budget
          * permanent (404, non-2xx that isn't 202, parse error,
            content shorter than threshold but a 200 response):
            ``(None, True)`` — counted against the retry budget so
            permanently-broken CELEX numbers eventually stop being
            re-fetched.
        """
        try:
            resp = self._get(
                url, headers={"Accept": "text/html", "Accept-Language": "de"}
            )
        except Exception as exc:
            logger.warning(
                "Failed to fetch HTML for CELEX %s from %s: %s", celex, url, exc
            )
            return None, False  # network errors are transient

        # 202 = "document still being prepared by EUR-Lex" — comes back
        # later. Don't burn a retry slot. Logged at INFO since this is an
        # expected transient state, not an error.
        if resp.status_code == 202:
            logger.info(
                "CELEX %s not ready yet on %s (status 202, will retry)",
                celex,
                url,
            )
            return None, False

        if resp.status_code != 200:
            # 404 on EUR-Lex/CELLAR is the dominant fail mode for CELEX
            # numbers whose HTML rendering hasn't shipped (still indexing,
            # ``_EXT`` variants, recent judgments). Together with the
            # mandatory CELLAR fallback this produced ~30 WARNINGs/week
            # in prod (2026-05-28..06-04) with no actionable signal.
            # Log expected 404s at INFO; keep WARNING for the rare 5xx /
            # 403 that may indicate an upstream incident.
            log_level = logging.INFO if resp.status_code == 404 else logging.WARNING
            logger.log(
                log_level,
                "Failed to fetch HTML for CELEX %s from %s: %d Client Error: %s "
                "for url: %s",
                celex,
                url,
                resp.status_code,
                resp.reason,
                url,
            )
            return None, True  # 4xx/5xx other than 202 → permanent

        # Detect AWS WAF challenge page (returns 200 but with JS challenge)
        if "aws-waf-token" in resp.text:
            logger.warning("WAF challenge detected for CELEX %s at %s", celex, url)
            return None, False  # WAF clears, retry next run

        # Detect EUR-Lex "site shell" responses: a 200 that returned the portal
        # nav/login wall or an Official-Journal index page instead of the
        # judgment. These clear the length check but hold no decision
        # text. Treat as transient (like the WAF challenge) so the CELLAR
        # fallback is still tried and the CELEX is re-fetched next run — rather
        # than persisting site chrome as case content.
        if _looks_like_eurlex_chrome(resp.text):
            logger.warning(
                "CELEX %s at %s returned the EUR-Lex site shell "
                "(nav-wall/OJ index), not a judgment — will retry",
                celex,
                url,
            )
            return None, False

        if len(resp.text) < EURLEX_MIN_CONTENT_LEN:
            logger.warning(
                "Empty/missing content for CELEX %s (status %d, url %s)",
                celex,
                resp.status_code,
                url,
            )
            return None, True

        try:
            return _extract_html_content(resp.text, url), False
        except Exception as exc:
            logger.warning("Failed to parse HTML for CELEX %s: %s", celex, exc)
            return None, True

    def _fetch_case_content(self, celex: str) -> tuple[tuple[str, str] | None, bool]:
        """Fetch HTML full text for a CELEX number.

        Tries EUR-Lex first (primary source), falls back to CELLAR if
        EUR-Lex fails (e.g. WAF returns). Strips ``_RES`` suffix from
        CELEX before constructing URLs (these variants always 404).

        Returns ``(payload, permanent_failure)``:
          * ``payload = (content, source_url)`` on success, ``None`` otherwise.
          * ``permanent_failure = True`` only when *both* sources gave a
            permanent failure; if either was transient we'll keep retrying.
        """
        # Strip _RES suffix (always 404s on both EUR-Lex and CELLAR)
        base_celex = re.sub(r"_RES$", "", celex)

        # Try EUR-Lex first (primary source)
        eurlex_url = (
            f"{EURLEX_BASE_URL}/legal-content/DE/TXT/HTML/?uri=CELEX:{base_celex}"
        )
        content, eurlex_permanent = self._try_fetch_html(eurlex_url, base_celex)
        if content is not None:
            return (content, eurlex_url), False

        # Fallback to CELLAR if EUR-Lex fails
        cellar_url = f"{CELLAR_BASE_URL}/resource/celex/{base_celex}"
        content, cellar_permanent = self._try_fetch_html(cellar_url, base_celex)
        if content is not None:
            return (content, cellar_url), False

        return None, eurlex_permanent and cellar_permanent

    def get_cases(self) -> list[dict]:
        """Fetch cases from EUR-Lex: SPARQL search -> EUR-Lex HTML content.

        Metadata (date, file_number, type) is extracted from SPARQL + CELEX
        (file number: ``_extract_file_number_from_celex``).
        Content HTML is fetched from EUR-Lex (fallback: CELLAR) via CELEX.
        """
        cases: list[dict] = []

        search_results = self._search_eclis()
        logger.info("Found %d ECLI(s) to process.", len(search_results))

        for item in search_results:
            ecli = item["ecli"]
            celex = item["celex"]

            if not celex:
                logger.warning("No CELEX for %s, skipping", ecli)
                continue

            if self.failure_tracker.should_skip(celex):
                continue

            fetched, permanent_failure = self._fetch_case_content(celex)
            if fetched is None:
                if permanent_failure:
                    self.failure_tracker.record_failure(
                        celex, "fetch+fallback both returned permanent failure"
                    )
                continue
            content, source_url = fetched

            if len(content) < EURLEX_MIN_CONTENT_LEN:
                logger.warning(
                    "Skipping %s: content too short (%d chars)", ecli, len(content)
                )
                self.failure_tracker.record_failure(
                    celex, f"content too short ({len(content)} chars)"
                )
                continue

            case = _build_case(item, content, source_url)
            if case is None:
                logger.warning("Skipping %s: no case number in CELEX %s", ecli, celex)
                self.failure_tracker.record_failure(celex, "no case number in CELEX")
                continue

            self.failure_tracker.record_success(celex)
            cases.append(case)

            if self.limit and len(cases) >= self.limit:
                break

        return cases

    # ------------------------------------------------------------------
    # Targeted citation-based lookup (LookupMixin)
    # ------------------------------------------------------------------

    def _lookup_items(self, sparql_filter: str) -> list[dict]:
        """Run the listing query with one extra ``FILTER``; ECLI-deduped."""
        data = self._sparql_select(
            _sparql_query(
                "SELECT DISTINCT ?ecli ?date ?celex", None, None, sparql_filter
            )
        )
        return _dedupe_by_ecli(
            [
                {
                    "ecli": b["ecli"]["value"],
                    "date": b.get("date", {}).get("value", ""),
                    "celex": re.sub(r"_RES$", "", b.get("celex", {}).get("value", "")),
                }
                for b in data.get("results", {}).get("bindings", [])
                if "ecli" in b
            ]
        )

    def lookup_search(
        self,
        file_number: str | None = None,
        ecli: str | None = None,
        court_hint: str | None = None,
        date: str | None = None,
        limit: int = 10,
    ) -> list[dict]:
        """Look up EU court documents by case number or ECLI (one SPARQL query).

        A case number (``C-131/12``) finds every document of that case that
        has an ECLI: the judgment or order and the Advocate General's
        opinion, told apart by ``type`` and ``date``. A procedure suffix
        (``C-660/17 P``) is ignored, because CELEX ids do not carry it.
        """
        if ecli:
            if not _EU_ECLI_RE.match(ecli):
                raise ValueError(f"Not an EU ECLI (ECLI:EU:C:2014:317): {ecli!r}")
            items = self._lookup_items(f'FILTER(STR(?ecli) = "{ecli}")')
            wanted = None
        elif file_number:
            wanted, pattern = _celex_pattern(file_number)
            items = self._lookup_items(f'FILTER(REGEX(STR(?celex), "{pattern}"))')
        else:
            raise ValueError("EUR-Lex lookup requires file_number or ecli")

        candidates: list[dict] = []
        for item in sorted(items, key=lambda i: i["date"]):
            celex = item["celex"]
            listed = _extract_file_number_from_celex(celex)
            if not listed or (wanted and normalise_file_number(listed) != wanted):
                continue
            self._remember_lookup_entry(celex, item)
            case_type = _get_case_type_from_celex(celex)
            court_name = _get_court_name_from_ecli(item["ecli"])
            candidates.append(
                {
                    "doc_id": celex,
                    "court_name": court_name,
                    "file_number": listed,
                    "date": item["date"],
                    "ecli": item["ecli"],
                    "type": case_type,
                    "snippet": f"{court_name}, {case_type} vom {item['date']}"[:200],
                }
            )
        return candidates[:limit]

    def lookup_source_url(self, doc_id: str) -> str | None:
        return f"{EURLEX_BASE_URL}/legal-content/DE/TXT/HTML/?uri=CELEX:{doc_id}"

    def lookup_fetch(self, doc_id: str) -> dict | None:
        """Fetch a document by CELEX id (the id of a search candidate).

        Uses the ECLI and date kept by :meth:`lookup_search`; in a new
        process one SPARQL query gets them again. Then the German HTML
        (EUR-Lex, else CELLAR).
        """
        item = self._recall_lookup_entry(doc_id)
        if item is None:
            if not _CELEX_ID_RE.match(doc_id):
                raise ValueError(f"Not a case-law CELEX id: {doc_id!r}")
            items = self._lookup_items(f'FILTER(STR(?celex) = "{doc_id}")')
            if not items:
                return None
            item = items[0]
        fetched, _permanent = self._fetch_case_content(item["celex"])
        if fetched is None:
            return None
        content, source_url = fetched
        if len(content) < EURLEX_MIN_CONTENT_LEN:
            return None
        return _build_case(item, content, source_url)


def _build_case(item: dict, content: str, source_url: str) -> dict | None:
    """Case dict for one SPARQL item (``ecli``, ``date``, ``celex``).

    ``None`` if the CELEX id holds no case number.
    """
    celex = item["celex"]
    file_number = _extract_file_number_from_celex(celex)
    if not file_number:
        return None
    case: dict = {
        "court_name": _get_court_name_from_ecli(item["ecli"]),
        "file_number": file_number,
        "date": item["date"],
        "content": content,
        "ecli": item["ecli"],
        "source_url": source_url,
    }
    case_type = _get_case_type_from_celex(celex)
    if case_type:
        case["type"] = case_type
    return case


def _dedupe_by_ecli(results: list[dict]) -> list[dict]:
    """One item per ECLI.

    SPARQL can return an ECLI twice, with and without the ``_RES`` CELEX
    suffix (``62024CJ0008`` and ``62024CJ0008_RES``); the one without is
    kept.
    """
    seen_eclis: dict[str, dict] = {}
    for item in results:
        ecli = item["ecli"]
        if ecli not in seen_eclis:
            seen_eclis[ecli] = item
        elif "_RES" in seen_eclis[ecli].get("celex", "") and "_RES" not in item.get(
            "celex", ""
        ):
            seen_eclis[ecli] = item
    return list(seen_eclis.values())


def _celex_pattern(file_number: str) -> tuple[str, str]:
    """Normalised case number and CELEX regex for a cited EU case number.

    ``"C-131/12"`` -> ``("c-131/12", "^62012C[A-Z]0131")``. The two-digit
    year is the year the case was lodged; anything later than next year
    is read as 19xx. A number without a court letter (``309/85``, used
    before 1989 and for opinion procedures) is searched at the Court of
    Justice.

    Raises:
        ValueError: *file_number* is not an EU case number.
    """
    normalised = normalise_file_number(file_number)
    match = _CASE_NUMBER_RE.match(normalised)
    if not match:
        raise ValueError(f"Not an EU case number (C-131/12): {file_number!r}")
    year = int(match.group("year"))
    year += 1900 if year > (datetime.date.today().year + 1) % 100 else 2000
    court = (match.group("court") or "c").upper()
    number = int(match.group("number"))
    return match.group(0), f"^6{year}{court}[A-Z]{number:04d}"


def _sparql_query(
    select: str, date_from: str | None, date_to: str | None, extra_filter: str = ""
) -> str:
    """SPARQL *select* over sector-6 works (ECLI, date, CELEX) in a date range.

    Shared by the paginated listing and the coverage count so both see the
    same set of decisions. Either date may be empty/``None`` (open end).
    *extra_filter* is a further ``FILTER(...)`` clause (lookups).
    """
    filters = [extra_filter] if extra_filter else []
    if date_from:
        filters.append(f'FILTER(?date >= "{date_from}"^^xsd:date)')
    if date_to:
        filters.append(f'FILTER(?date <= "{date_to}"^^xsd:date)')
    filter_clause = "\n  ".join(filters)

    return f"""\
PREFIX cdm: <http://publications.europa.eu/ontology/cdm#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
{select}
WHERE {{
  ?work cdm:case-law_ecli ?ecli .
  ?work cdm:work_date_document ?date .
  ?work cdm:resource_legal_id_celex ?celex .
  {filter_clause}
}}"""


def _parse_eclis_from_sparql(json_data: dict) -> list[str]:
    """Parse ECLI values from a SPARQL JSON response."""
    bindings = json_data.get("results", {}).get("bindings", [])
    return [b["ecli"]["value"] for b in bindings if "ecli" in b]


def _parse_case_details_from_xml(xml_bytes: bytes, ecli: str) -> dict:
    """Parse case metadata from EUR-Lex XML detail page.

    Returns dict with keys: date, title, file_number, type, ecli.
    Raises on missing required fields.
    """
    tree = etree.fromstring(xml_bytes)

    # Date
    date_values = tree.xpath("//WORK_DATE_DOCUMENT/VALUE/text()")
    date = date_values[0] if date_values else ""

    # Title — find EXPRESSION_TITLE matching DEU language
    title = _extract_title(tree)

    # File number — from title regex or SAMEAS fallback
    file_number = _extract_file_number(tree, title)

    # Case type from CELEX number
    case_type = ""
    celex_values = tree.xpath("//RESOURCE_LEGAL_ID_CELEX/VALUE/text()")
    if celex_values:
        case_type = _get_case_type_from_celex(celex_values[0])

    return {
        "date": date,
        "title": title,
        "file_number": file_number,
        "type": case_type,
        "ecli": ecli,
    }


def _extract_title(tree) -> str:
    """Extract German title from XML tree, taking first part before '#'."""
    for expr_title in tree.xpath("//EXPRESSION_TITLE"):
        titles = expr_title.xpath("./VALUE/text()")
        langs = expr_title.getparent().xpath(
            "./EXPRESSION_USES_LANGUAGE/IDENTIFIER/text()"
        )
        if len(titles) == 1 and len(langs) == 1 and langs[0] == "DEU":
            # Title may contain '#'-separated parts; use only first
            return titles[0].split("#")[0].strip()
    return ""


def _extract_file_number(tree, title: str) -> str:
    """Extract file number from title regex or SAMEAS fallback."""
    # Pattern: letter + dash (ASCII or Unicode U+2011) + digits/digits
    dash_group = "(" + re.escape(_UNICODE_DASH) + "|-)"
    fn_pattern = re.compile("[A-Z]" + dash_group + r"([0-9]{1,5})/([0-9]{2})")

    # Try last '#'-part of full title for file number (legacy used last part)
    fn_matches = list(fn_pattern.finditer(title))

    if len(fn_matches) == 1:
        file_number = fn_matches[0].group(0)
    elif len(fn_matches) > 1:
        file_number = ",".join(m.group(0) for m in fn_matches)
    else:
        # Fallback: extract from SAMEAS/URI with type="case"
        file_number = ""
        for t in tree.xpath('//SAMEAS/URI/TYPE[text()="case"]'):
            ids = t.getparent().xpath("./IDENTIFIER/text()")
            if ids:
                file_number = ids[0]
                break

        if not file_number:
            logger.warning("Cannot extract file number from title: %s", title)
            file_number = ""

    # Replace Unicode non-breaking hyphen with ASCII dash
    return file_number.replace(_UNICODE_DASH, "-")


def _extract_file_number_from_celex(celex: str) -> str:
    """Derive the case number (file number) from a sector-6 CELEX id.

    CELEX: ``6`` + year the case was lodged + type (``CJ``, ``CC``, ``TJ``,
    ...) + 4-digit case number + optional suffix (``_RES``, ``(01)``):

    - ``62025CC0309`` -> ``C-309/25``, ``62015TJ0123`` -> ``T-123/15``
    - Court of Justice before 1989, when there was no General Court and no
      prefix: ``61985CJ0309`` -> ``309/85``
    - Opinion procedures (``CV``, Gutachten) have no prefix either:
      ``62015CV0001`` -> ``1/15``

    The ECLI's last part is a running number of the court's decisions in the
    year of the decision, not the case number (``ECLI:EU:C:2026:1032`` is
    case C-309/25), so it must not be used. For joined cases the CELEX names
    only the lead case, and the appeal suffix (``C-660/17 P``) is not in it.

    Returns an empty string if the CELEX is not a case-law id.
    """
    match = re.match(r"^6([0-9]{4})([A-Z]{1,2})([0-9]{4})", celex or "")
    if not match:
        return ""
    year, type_code, number = match.group(1), match.group(2), int(match.group(3))
    court = type_code[0]
    if court not in _ECLI_COURT_NAMES:
        return ""
    if type_code == "CV" or (court == "C" and int(year) < 1989):
        return f"{number}/{year[2:]}"
    return f"{court}-{number}/{year[2:]}"


def _get_court_name_from_ecli(ecli: str) -> str:
    """Map ECLI court code to German court name.

    ECLI format: ECLI:EU:{court}:{year}:{number}
    Court codes: C (EuGH), T (EuG), F (EuGöD).
    Falls back to 'Europäischer Gerichtshof' for unknown codes.
    """
    parts = ecli.split(":")
    if len(parts) >= 3:
        court_code = parts[2]
        name = _ECLI_COURT_NAMES.get(court_code)
        if name:
            return name
        logger.debug("Unknown ECLI court code: %s", court_code)
    return _ECLI_COURT_NAMES["C"]


def _get_case_type_from_celex(celex: str) -> str:
    """Map CELEX number to German case type name.

    CELEX format: sector(1 digit) + year(4 digits) + type(1-2 letters) + ...
    Only sector 6 (case law) is supported.
    """
    match = re.search(r"^([0-9])([0-9]{4})([A-Z]{1,2})", celex)
    if not match:
        return ""

    sector = match.group(1)
    type_code = match.group(3)

    if sector != "6":
        logger.debug("Unsupported CELEX sector: %s", sector)
        return ""

    return _CELEX_TYPE_NAMES.get(type_code, "")


def _looks_like_eurlex_chrome(html_text: str) -> bool:
    """True if the response is the EUR-Lex site shell, not a judgment.

    Guards against two observed failure modes where EUR-Lex answers a
    200 with portal chrome instead of the decision: the consent/login
    navigation wall (marked by ``Skip to main content``) and the
    Official-Journal index page (marked by the OJ verification banner). A real
    DE/TXT/HTML judgment rendition contains neither marker.
    """
    return _EURLEX_NAVWALL_MARKER in html_text or _EURLEX_OJ_INDEX_MARKER in html_text


def _extract_html_content(html_text: str, source_url: str) -> str | None:
    """Extract <body> content from EUR-Lex HTML page with link processing."""
    # Some EUR-Lex pages include <?xml encoding=...?> declarations that
    # lxml.html.fromstring() rejects on str input. Strip them.
    cleaned = re.sub(r"<\?xml[^?]*\?>", "", html_text)
    tree = lxml.html.fromstring(cleaned)

    for body in tree.xpath("//body"):
        # Process links: make relative absolute, remove non-http/non-anchor
        for link in body.xpath(".//a[@href]"):
            href = link.attrib["href"]
            if href.startswith("#"):
                pass  # keep anchor links
            elif href.startswith("http"):
                pass  # keep absolute links
            elif href.startswith("."):
                link.attrib["href"] = urljoin(source_url, href)
            else:
                del link.attrib["href"]

        # Strip JS event handler attributes (EUR-Lex uses onclick on footnotes)
        for el in body.xpath(".//*[@onclick or @onerror or @onload]"):
            for attr in ("onclick", "onerror", "onload"):
                if attr in el.attrib:
                    del el.attrib[attr]

        # Remove <script> elements
        for script in body.xpath(".//script"):
            script.getparent().remove(script)

        # Serialize body children as HTML
        return "".join(
            etree.tostring(child, encoding="unicode") for child in body.iterchildren()
        )

    return None
