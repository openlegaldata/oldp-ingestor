"""Provider for Sächsisches Oberverwaltungsgericht Bautzen.

Fetches case law from justiz.sachsen.de/ovgentschweb/. Since the portal
relaunch (2026-11; the old ``searchlist.phtml`` / ``document.phtml`` pages
return 404) the search is a single POST to ``answers.php`` with a day-level
date range. The result list carries everything but the text: file number,
decision type, date, subject area, the official Leitsatz (if any) and the
PDF link. The text comes from the PDF.
"""

import logging
import re

import lxml.html
import requests

from oldp_ingestor.providers.base import CaseProvider
from oldp_ingestor.providers.scraper_common import ScraperBaseClient

logger = logging.getLogger(__name__)

SN_OVG_BASE_URL = "https://www.justiz.sachsen.de/ovgentschweb"
SN_OVG_COURT_NAME = "Sächsisches Oberverwaltungsgericht"

# "3 B 36/26, Beschluss vom 01.10.2026 (Waffenrecht)". The file number part
# can list several numbers ("4 A 1/25, 4 A 2/25"), hence the greedy group;
# the subject area in brackets can contain commas, but follows the date.
_HEADING_RE = re.compile(
    r"^(?P<file_number>.+), (?P<type>\S+) vom (?P<date>\d{1,2}\.\d{1,2}\.\d{4})"
    r"(?: \((?P<area>.*)\))?$"
)
_NO_RESULTS = "keine Eintr"  # "Es wurden keine Einträge gefunden!"


class SnOvgCaseProvider(ScraperBaseClient, CaseProvider):
    """Fetches case law from the Sachsen OVG decision database.

    One POST to ``answers.php`` (``funkt=search``) with ``datumvon`` /
    ``datumbis`` (ISO dates, honoured server-side at day level) returns all
    matching decisions on one page. Each decision's PDF is then downloaded
    and its text extracted.

    Args:
        date_from: Only include decisions on or after this date (YYYY-MM-DD).
        date_to: Only include decisions on or before this date (YYYY-MM-DD).
        limit: Maximum number of cases to return.
        request_delay: Delay in seconds between requests.
    """

    SOURCE = {
        "name": "Sächsisches Oberverwaltungsgericht",
        "homepage": "https://www.justiz.sachsen.de/ovgentschweb/",
    }

    # The portal publishes two to three months after the decision date
    # (2026-12-01: newest listed decision dated 2026-10-01; September and
    # August still below the usual 25-35 a month). Each run re-downloads the
    # PDFs in the window (~100) and existing cases come back as 409.
    LOOKBACK_DAYS = 120

    # Skip PDFs of decisions OLDP already has (needs --state-dir). Without
    # it each run downloads the ~100 PDFs of the window again, and the
    # portal answers bursts with 403 (2026-12-03 backfill: 183 of 584).
    TRACK_DELIVERED = True

    COVERAGE_COURT_FILTER = {"slugs": ["ovgsn"]}
    COVERAGE_NOTE = "answers.php result rows (one search per range)"

    def __init__(
        self,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int | None = None,
        request_delay: float = 0.2,
        proxy: str | None = None,
    ):
        super().__init__(
            base_url=SN_OVG_BASE_URL, request_delay=request_delay, proxy=proxy
        )
        self.date_from = date_from or ""
        self.date_to = date_to or ""
        self.limit = limit

    def _search(self, date_from: str, date_to: str) -> list[dict]:
        """POST the search for a day-level date range and parse the result list.

        Empty ``date_from`` / ``date_to`` leave that side of the range open.

        Returns one dict per listed decision with ``doc_id`` (PDF file stem),
        ``file_number``, ``type``, ``date`` (ISO), ``area``, ``abstract``
        (Leitsatz or None) and ``pdf_url`` (None if the row has no PDF).
        Raises ``ValueError`` if the answer is neither a result list nor the
        portal's "no entries" message, so a changed page is not mistaken for
        an empty one.
        """
        data = {
            "funkt": "search",
            "verfart": "",
            "feldnorm": "",
            "feldgrund": "",
            "akz": "",
            "stichwort": "",
            "datumvon": date_from,
            "datumbis": date_to,
            "ecli": "",
            "entschart": "",
        }
        text = self._post("/answers.php", data=data).text
        if _NO_RESULTS in text:
            return []
        if "tEntschList" not in text:
            raise ValueError("answers.php returned no result list")
        return self._parse_results(text)

    @staticmethod
    def _parse_results(html_text: str) -> list[dict]:
        tree = lxml.html.fromstring(html_text)
        entries: list[dict] = []
        for cell in tree.xpath('//table[@id="tEntschList"]//td[h4]'):
            heading = " ".join(cell.xpath("string(h4)").split())
            m = _HEADING_RE.match(heading)
            if not m:
                logger.warning("Unparsed OVG result heading: %r", heading)
                continue
            abstract = None
            ls = cell.xpath('.//p[starts-with(@id, "lst_")]')
            if ls:
                abstract = " ".join(ls[0].text_content().split()) or None
            pdf_url = None
            doc_id = None
            for href in cell.xpath('.//a[contains(@href, "documents/")]/@href'):
                if href.lower().endswith(".pdf"):
                    path = href[2:] if href.startswith("./") else href.lstrip("/")
                    pdf_url = f"{SN_OVG_BASE_URL}/{path}"
                    doc_id = path.rsplit("/", 1)[-1][: -len(".pdf")]
                    break
            entries.append(
                {
                    "doc_id": doc_id,
                    "file_number": m.group("file_number").strip(),
                    "type": m.group("type"),
                    "date": "{2}-{1:0>2}-{0:0>2}".format(*m.group("date").split(".")),
                    "area": m.group("area"),
                    "abstract": abstract,
                    "pdf_url": pdf_url,
                }
            )
        return entries

    def count_cases(self, date_from: str | None, date_to: str | None) -> int:
        """Count the decisions the portal lists for a date range.

        One ``answers.php`` search; every listed row counts (also rows
        without a PDF, which :meth:`get_cases` skips).
        """
        return len(self._search(date_from or "", date_to or ""))

    def _build_case(self, entry: dict) -> tuple[dict | None, bool]:
        """Download the PDF of one entry and build the case dict.

        Returns ``(case_or_None, permanent_failure)``. A network or server
        error on the PDF is transient; an unreadable or empty PDF is
        permanent.
        """
        try:
            content = self._extract_text_from_pdf(entry["pdf_url"])
        except requests.RequestException as exc:
            logger.warning("Failed to fetch PDF for %s: %s", entry["file_number"], exc)
            return None, False
        except Exception as exc:
            logger.warning(
                "Failed to extract PDF for %s: %s", entry["file_number"], exc
            )
            return None, True

        if not content or len(content) < 10:
            logger.debug("No content in PDF for %s, skipping", entry["file_number"])
            return None, True

        case: dict = {
            "court_name": SN_OVG_COURT_NAME,
            "file_number": entry["file_number"],
            "date": entry["date"],
            "content": content,
            "source_url": entry["pdf_url"],
            "type": entry["type"],
        }
        if entry["abstract"]:
            case["abstract"] = entry["abstract"]
        return case, False

    def get_cases(self) -> list[dict]:
        """Search the OVG portal and fetch the PDF of each listed decision."""
        cases: list[dict] = []

        logger.info("Searching OVG Bautzen...")
        try:
            entries = self._search(self.date_from, self.date_to)
        except (requests.RequestException, ValueError) as exc:
            self.record_source_error("Search failed: %s", exc)
            return cases

        logger.info("Found %d document(s)", len(entries))
        known = 0

        for entry in entries:
            if not entry["pdf_url"]:
                logger.info("No PDF listed for %s, skipping", entry["file_number"])
                continue
            # The server filters by day; this only guards against a portal
            # that ignores the range.
            if not self._is_within_date_range(entry["date"]):
                continue
            if self.delivered.is_known(entry["pdf_url"]):
                known += 1
                continue
            if self.failure_tracker.should_skip(entry["doc_id"]):
                continue

            case, permanent_failure = self._build_case(entry)
            if case is not None:
                self.failure_tracker.record_success(entry["doc_id"])
                cases.append(case)
            elif permanent_failure:
                self.failure_tracker.record_failure(
                    entry["doc_id"], "PDF without usable text"
                )

            if self.limit and len(cases) >= self.limit:
                break

        if known:
            logger.info("Skipped %d document(s) already in OLDP", known)
        return cases
