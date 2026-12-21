"""Provider for gesetze-bayern.de (Bavaria).

Fetches case law from the Bavarian legal database.
Data format: ZIP files containing XML documents (ISO-8859-1 encoding).
"""

import logging
import re

import lxml.html
import requests
from lxml import etree

from oldp_ingestor.providers.base import CaseProvider
from oldp_ingestor.providers.lookup import (
    LookupCapability,
    LookupMixin,
    file_number_matches,
)
from oldp_ingestor.providers.scraper_common import ScraperBaseClient

logger = logging.getLogger(__name__)

BY_BASE_URL = "https://www.gesetze-bayern.de"

# Court name normalization: Bavaria XML uses short names like "VGH München"
# that the OLDP court resolver can't match. Map to full names used in the DB.
_COURT_NAME_MAP = {
    "VGH München": "Bayerischer Verwaltungsgerichtshof",
    "BayObLG München": "Bayerisches Oberstes Landesgericht",
    "VerfGH München": "Bayerischer Verfassungsgerichtshof",
}

# Case type abbreviation expansion
_TYPE_MAP = {
    "Bes": "Beschluss",
    "Urt": "Urteil",
    "Ent": "Entscheidung",
}

# Hit counter above the result list: "4146 Treffer in 4146 Gerichtsentscheidungen".
_HIT_COUNT_RE = re.compile(r"([\d.]+)\s+Treffer\s+in\s+([\d.]+)\s+Gerichtsentscheidung")
_ZERO_HITS_MARKER = "keine Übereinstimmungen gefunden"

# Second line of a hit: "Beschluss vom 15.12.2026 – 102 Sch 126/26 e".
_HIT_SUBTITLE_RE = re.compile(
    r"^(?P<type>.+?) vom (?P<date>\d{1,2})\.(?P<month>\d{1,2})\.(?P<year>\d{4})"
    r"\s*[–-]\s*(?P<file_number>.+)$"
)
# Bavarian courts mark electronic files with a trailing "e"
# ("102 Sch 126/26 e"); citations usually leave it out.
_E_FILE_SUFFIX_RE = re.compile(r"\s+e$")

CONTENT_TAGS = [
    ("tenor", "Tenor"),
    ("tatbestand", "Tatbestand"),
    ("entschgruende", "Entscheidungsgründe"),
    ("gruende", "Gründe"),
    ("abwmeinung", "Abw. Meinung"),
    ("sonstlt", "Sonstige Literatur"),
]


def _expand_case_type(type_str: str) -> str:
    """Expand abbreviation: Bes->Beschluss, Urt->Urteil, etc."""
    result = type_str
    for abbr, full in _TYPE_MAP.items():
        result = result.replace(abbr, full)
    return result


class ByCaseProvider(LookupMixin, ScraperBaseClient, CaseProvider):
    """Fetches case law from gesetze-bayern.de.

    Uses session-based navigation with cookie state. Pages through
    search results, downloads ZIP/XML for each case.

    Supports server-side date filtering via POST to ``/Search`` with
    ``SearchFields.DatumVon`` / ``SearchFields.DatumBis`` form fields
    (DD.MM.YYYY format). The POST also requires a
    ``__RequestVerificationToken`` (ASP.NET CSRF token) extracted from
    the search form HTML.

    Args:
        date_from: Optional start date (YYYY-MM-DD). Sent as
            ``SearchFields.DatumVon`` (DD.MM.YYYY) for server-side filtering.
        date_to: Optional end date (YYYY-MM-DD). Sent as
            ``SearchFields.DatumBis`` (DD.MM.YYYY) for server-side filtering.
        limit: Maximum number of cases to return.
        request_delay: Delay in seconds between requests.
    """

    SOURCE = {"name": "Gesetze Bayern", "homepage": "https://www.gesetze-bayern.de"}

    COVERAGE_COURT_FILTER = {"state_ids": [4]}
    COVERAGE_NOTE = "gesetze-bayern.de hit counter (document type Rechtsprechung)"

    LOOKUP_CAPABILITY = LookupCapability(
        keys=("file_number",),
        court_filter={"state_ids": [4]},
        cost="medium",
    )

    def __init__(
        self,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int | None = None,
        request_delay: float = 0.2,
        proxy: str | None = None,
    ):
        super().__init__(base_url=BY_BASE_URL, request_delay=request_delay, proxy=proxy)
        self.date_from = date_from or ""
        self.date_to = date_to or ""
        self.limit = limit
        self._search_token: str | None = None

    @staticmethod
    def _to_german_date(iso_date: str) -> str:
        """Convert YYYY-MM-DD to DD.MM.YYYY."""
        parts = iso_date.split("-")
        if len(parts) == 3:
            return f"{parts[2]}.{parts[1]}.{parts[0]}"
        return iso_date

    def _init_search_session(self) -> requests.Response:
        """Initialize session and submit search with optional date filter.

        Sets the DOKTYP=rspr filter, then if dates are set, fetches the
        search form to extract the CSRF token and POSTs with date fields.

        Returns:
            The response of the last request, i.e. the first hit list page
            (both the filter GET and the search POST redirect to it).
        """
        resp = self._get("/Search/Filter/DOKTYP/rspr")

        if not self.date_from and not self.date_to:
            return resp

        token = self._fetch_search_token()

        # Submit search with date fields
        logger.info(
            "Submitting BY search with dates: %s to %s",
            self.date_from,
            self.date_to,
        )
        return self._post_search(token, date_from=self.date_from, date_to=self.date_to)

    def _fetch_search_token(self) -> str:
        """Fetch the search form and return its ASP.NET CSRF token."""
        resp = self._get("/Search/Hitlist")
        tree = lxml.html.fromstring(resp.text)
        tokens = tree.xpath('//input[@name="__RequestVerificationToken"]/@value')
        return tokens[0] if tokens else ""

    def _post_search(
        self,
        token: str,
        date_from: str = "",
        date_to: str = "",
        file_number: str = "",
    ) -> requests.Response:
        """POST the search form; the response is the first hit list page."""
        return self._post(
            "/Search",
            data={
                "SearchFields.Content": "",
                "SearchFields.DatumVon": (
                    self._to_german_date(date_from) if date_from else ""
                ),
                "SearchFields.DatumBis": (
                    self._to_german_date(date_to) if date_to else ""
                ),
                "SearchFields.Aktenzeichen": file_number,
                "SearchFields.Norm": "",
                "__RequestVerificationToken": token,
            },
        )

    @staticmethod
    def _parse_hit_count(html: str) -> int:
        """Parse the decision total from the hit list header.

        Returns 0 for the "keine Übereinstimmungen gefunden" page and raises
        ``ValueError`` when neither the counter nor that message is present
        (layout change or error page).
        """
        match = _HIT_COUNT_RE.search(html)
        if match:
            return int(match.group(2).replace(".", ""))
        if _ZERO_HITS_MARKER in html:
            return 0
        raise ValueError("gesetze-bayern.de hit list has no hit counter")

    def count_cases(self, date_from: str | None, date_to: str | None) -> int:
        """Number of decisions gesetze-bayern.de lists for a date range.

        Runs the same search as :meth:`get_cases` (two or three requests)
        and reads the hit counter of the first result page. The search
        lives in the server-side session, so cookies are cleared first:
        otherwise an open-ended count would reuse the previous date search.
        """
        self.session.cookies.clear()
        saved = self.date_from, self.date_to
        self.date_from, self.date_to = date_from or "", date_to or ""
        try:
            return self._parse_hit_count(self._init_search_session().text)
        finally:
            self.date_from, self.date_to = saved

    def _get_ids_from_page(self, page: int) -> list[str]:
        """Fetch page and extract document IDs via regex."""
        url = f"{self.base_url}/Search/Page/{page}"
        resp = self._get(url)

        if "/Search/Hitlist" not in resp.url:
            logger.warning("Unexpected redirect to %s", resp.url)
            return []

        return re.findall(r"/Content/Document/(.*?)\?hl=true", resp.text)

    def _get_zip_url(self, doc_id: str) -> str:
        """ZIP download URL for a document."""
        return f"{self.base_url}/Content/Zip/{doc_id}"

    def _document_url(self, doc_id: str) -> str:
        """Public URL of a document; the ``source_url`` of its case."""
        return f"{self.base_url}/Content/Document/{doc_id}"

    def _download_xml(self, doc_id: str) -> str | None:
        """Download the ZIP of a document and return its XML.

        Request errors propagate. ``None`` means the ZIP holds no XML.
        """
        zip_url = self._get_zip_url(doc_id)
        try:
            return self._get_xml_from_zip(zip_url, encoding="utf-8-sig")
        except UnicodeDecodeError:
            # Older docs are iso-8859-1 encoded (no BOM)
            return self._get_xml_from_zip(zip_url, encoding="iso-8859-1")

    def _parse_case_from_xml(self, xml_str: str, source_url: str) -> dict | None:
        """Parse Bavaria XML and return OLDP case dict."""
        # XML from ZIP is UTF-8 (with optional BOM, stripped by utf-8-sig decode).
        # Re-encode to bytes for lxml; strip any legacy iso-8859-1 declaration.
        xml_bytes = xml_str.encode("utf-8")
        xml_bytes = xml_bytes.replace(b'encoding="iso-8859-1"', b'encoding="utf-8"')
        tree = etree.fromstring(xml_bytes)

        court_type = self._xpath_text(tree, "//metadaten/gericht/gertyp", default="")
        court_location = self._xpath_text(
            tree, "//metadaten/gericht/gerort", default=""
        )
        court_name = f"{court_type} {court_location}".strip()
        court_name = _COURT_NAME_MAP.get(court_name, court_name)

        case_type_raw = self._xpath_text(tree, "//metadaten/doktyp", default="")
        case_type = _expand_case_type(case_type_raw)

        # Date format is already YYYY-MM-DD in Bavaria XML
        date = self._xpath_text(tree, "//metadaten/entsch-datum", default="")

        file_number = self._xpath_text(tree, "//metadaten/aktenzeichen", default="")

        # Build content from textdaten sections
        content = self._build_content_html(
            tree, CONTENT_TAGS, xpath_tpl="//textdaten/{tag}/body"
        )

        # Build abstract from leitsatz
        abstract = self._build_content_html(
            tree,
            [("leitsatz", "Leitsatz")],
            xpath_tpl="//textdaten/{tag}/body",
            with_headline=False,
        )

        # Build title from titelzeile
        title_html = self._build_content_html(
            tree,
            [("titelzeile", "")],
            xpath_tpl="//textdaten/{tag}/body",
            with_headline=False,
        )
        title = self.strip_tags(title_html).strip() if title_html else ""

        if not content.strip():
            return None

        case: dict = {
            "court_name": court_name,
            "file_number": file_number,
            "date": date,
            "content": content,
            "source_url": source_url,
        }

        if case_type:
            case["type"] = case_type
        if title:
            case["title"] = title
        if abstract.strip():
            case["abstract"] = abstract

        return case

    def get_cases(self) -> list[dict]:
        """Paginate through search results and download cases."""
        cases: list[dict] = []

        self._init_search_session()

        page = 1
        empty_pages = 0

        while True:
            try:
                ids = self._get_ids_from_page(page)
            except requests.RequestException as exc:
                logger.warning("Failed to fetch page %d: %s", page, exc)
                break

            if not ids:
                empty_pages += 1
                if empty_pages >= 2:
                    break
                page += 1
                continue

            empty_pages = 0
            logger.info("Page %d: found %d doc IDs", page, len(ids))

            for doc_id in ids:
                if self.failure_tracker.should_skip(doc_id):
                    continue

                try:
                    xml_str = self._download_xml(doc_id)
                except requests.RequestException as exc:
                    # Network failures are not counted toward retry limit:
                    # they're host-level and likely transient.
                    logger.warning("Failed to download ZIP for %s: %s", doc_id, exc)
                    continue

                if xml_str is None:
                    continue

                source_url = self._document_url(doc_id)
                try:
                    case = self._parse_case_from_xml(xml_str, source_url)
                except Exception as exc:
                    logger.warning("Failed to parse XML for %s: %s", doc_id, exc)
                    self.failure_tracker.record_failure(doc_id, exc)
                    continue

                if case is not None:
                    self.failure_tracker.record_success(doc_id)
                    cases.append(case)

                if self.limit and len(cases) >= self.limit:
                    return cases

            page += 1

        return cases

    # ------------------------------------------------------------------
    # Targeted citation-based lookup (LookupMixin)
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_hits(html: str) -> list[dict]:
        """Parse the decisions of one hit list page.

        A hit is two lines: ``<court>: <headline>`` (the link to the
        document) and ``<type> vom <date> – <file number>``.
        """
        tree = lxml.html.fromstring(html)
        hits: list[dict] = []
        for item in tree.xpath('//li[contains(@class, "hitlistItem")]'):
            hrefs = item.xpath('.//p[contains(@class, "hltitel")]//a/@href')
            doc_id = ""
            if hrefs:
                m = re.search(r"/Content/Document/([^?#]+)", hrefs[0])
                doc_id = m.group(1) if m else ""
            if not doc_id:
                continue
            title = " ".join(
                item.xpath('string(.//p[contains(@class, "hltitel")])').split()
            )
            court, sep, headline = title.partition(": ")
            if not sep:
                court, headline = "", title
            subtitle = " ".join(
                item.xpath('string(.//p[contains(@class, "hlSubTitel")])').split()
            )
            m = _HIT_SUBTITLE_RE.match(subtitle)
            hits.append(
                {
                    "doc_id": doc_id,
                    # The hit list drops the seat of the three Munich courts
                    # ("BayObLG" for the XML's "BayObLG München").
                    "court_name": _COURT_NAME_MAP.get(
                        court, _COURT_NAME_MAP.get(f"{court} München", court)
                    ),
                    "file_number": m.group("file_number").strip() if m else "",
                    "date": (
                        f"{m.group('year')}-{int(m.group('month')):02d}"
                        f"-{int(m.group('date')):02d}"
                        if m
                        else ""
                    ),
                    "ecli": "",
                    "type": m.group("type") if m else "",
                    "snippet": headline[:200],
                }
            )
        return hits

    def lookup_search(
        self,
        file_number: str | None = None,
        ecli: str | None = None,
        court_hint: str | None = None,
        date: str | None = None,
        limit: int = 10,
    ) -> list[dict]:
        """Look up a Bavarian decision by Aktenzeichen.

        The search form has an Aktenzeichen field that matches by prefix
        (``102 Sch 126`` finds ``102 Sch 126/26 e``), so the first hit list
        page is filtered to the exact file number. The first call sets up
        the server-side session (document type filter and CSRF token, two
        requests); every further call on the same instance is one POST.
        """
        if not file_number:
            raise ValueError(
                "gesetze-bayern.de lookup requires file_number (ecli not supported)"
            )

        if self._search_token is None:
            self._get("/Search/Filter/DOKTYP/rspr")
            self._search_token = self._fetch_search_token()
        html = self._post_search(self._search_token, file_number=file_number).text

        candidates = [
            hit
            for hit in self._parse_hits(html)
            if file_number_matches(file_number, hit["file_number"])
            or file_number_matches(
                file_number, _E_FILE_SUFFIX_RE.sub("", hit["file_number"])
            )
        ]
        return candidates[:limit]

    def lookup_source_url(self, doc_id: str) -> str | None:
        return self._document_url(doc_id)

    def lookup_fetch(self, doc_id: str) -> dict | None:
        """Fetch a decision by its gesetze-bayern.de document id (one ZIP)."""
        xml_str = self._download_xml(doc_id)
        if xml_str is None:
            return None
        return self._parse_case_from_xml(xml_str, self._document_url(doc_id))
