"""Provider for Bremen court decisions.

Fetches case law from 5 Bremen court portals (SixCMS-based) with identical
HTML structure. Content is PDF-only; text is extracted via pymupdf.

Courts:
  - OLG Bremen (oberlandesgericht.bremen.de)
  - OVG Bremen (oberverwaltungsgericht.bremen.de)
  - VG Bremen (verwaltungsgericht.bremen.de)
  - LAG Bremen (landesarbeitsgericht.bremen.de)
  - StGH Bremen (staatsgerichtshof.bremen.de)
"""

import logging
import re

import lxml.html
import requests
from lxml import etree
from lxml.cssselect import CSSSelector

from oldp_ingestor.providers.base import CaseProvider
from oldp_ingestor.providers.lookup import (
    LookupCapability,
    LookupMixin,
    file_number_matches,
)
from oldp_ingestor.providers.scraper_common import ScraperBaseClient

logger = logging.getLogger(__name__)

COURTS = {
    "olg": {
        "base_url": "https://oberlandesgericht.bremen.de",
        "path": "/entscheidungen/entscheidungsuebersicht-2335",
        "court_name": "Hanseatisches Oberlandesgericht in Bremen",
    },
    "ovg": {
        "base_url": "https://oberverwaltungsgericht.bremen.de",
        "path": "/entscheidungen/entscheidungsuebersicht-11265",
        "court_name": "Oberverwaltungsgericht der Freien Hansestadt Bremen",
    },
    "vg": {
        "base_url": "https://verwaltungsgericht.bremen.de",
        "path": "/entscheidungen/entscheidungsuebersicht-13039",
        "court_name": "Verwaltungsgericht der Freien Hansestadt Bremen",
    },
    "lag": {
        "base_url": "https://landesarbeitsgericht.bremen.de",
        "path": "/entscheidungen/entscheidungsuebersicht-11508",
        "court_name": "Landesarbeitsgericht Bremen",
    },
    "stgh": {
        "base_url": "https://staatsgerichtshof.bremen.de",
        "path": "/entscheidungen/entscheidungsuebersicht-11569",
        "court_name": "Staatsgerichtshof der Freien Hansestadt Bremen",
    },
}

HB_PAGE_SIZE = 100

# OLDP slug of each court in COURTS (Bremen's AG/LG/FG/SG/ArbG are not
# published on these portals, so ``state_ids: [7]`` would over-match).
HB_OLDP_SLUGS = {
    "olg": "olghb",
    "ovg": "ovghb",
    "vg": "vg-bremen",
    "lag": "laghb",
    "stgh": "stghhb",
}


class BremenCaseProvider(LookupMixin, ScraperBaseClient, CaseProvider):
    """Fetches case law from Bremen court portals.

    All five Bremen court portals use identical SixCMS HTML structure.
    Decisions are PDF-only; text is extracted via pymupdf.

    The listings have no server-side date filter: every page is walked and
    rows are filtered client-side by their ``data-date`` attribute.

    Args:
        court: Filter to single court key (olg, ovg, vg, lag, stgh).
            If None, all courts are scraped.
        date_from: Only include decisions on or after this date (YYYY-MM-DD).
            Applied client-side via the ``data-date`` row attribute.
        date_to: Only include decisions on or before this date (YYYY-MM-DD).
            Applied client-side via the ``data-date`` row attribute.
        limit: Maximum number of cases to return.
        request_delay: Delay in seconds between requests.
    """

    SOURCE = {
        "name": "Justiz Bremen",
        "homepage": "https://www.justiz.bremen.de",
    }

    COVERAGE_COURT_FILTER = {"slugs": list(HB_OLDP_SLUGS.values())}
    COVERAGE_NOTE = "listing rows filtered by data-date (portals have no date search)"

    # No search upstream: a lookup walks the listing of the court(s) (100
    # rows per request) and matches locally. The rows are cached, so a
    # batch walks each listing once.
    LOOKUP_CAPABILITY = LookupCapability(
        keys=("file_number", "court"),
        court_filter={"slugs": list(HB_OLDP_SLUGS.values())},
        cost="medium",
    )

    @classmethod
    def coverage_court_filter_for(cls, court: str) -> dict | None:
        """``--court ovg`` (a key of COURTS) counts that court's OLDP slug."""
        slug = HB_OLDP_SLUGS.get(court.lower())
        return {"slugs": [slug]} if slug else None

    def __init__(
        self,
        court: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int | None = None,
        request_delay: float = 0.2,
        proxy: str | None = None,
    ):
        # base_url is set per court during scraping
        super().__init__(base_url="", request_delay=request_delay, proxy=proxy)
        self.court = court
        self.date_from = date_from or ""
        self.date_to = date_to or ""
        self.limit = limit
        self._listing_dates_cache: dict[str, list[str]] = {}
        self._listing_rows_cache: dict[str, list[dict]] = {}

    def _get_courts(self) -> list[dict]:
        """Return list of court configs to scrape."""
        if self.court:
            key = self.court.lower()
            if key not in COURTS:
                logger.error("Unknown court '%s', valid: %s", key, list(COURTS))
                return []
            return [COURTS[key]]
        return list(COURTS.values())

    def _fetch_listing_page(
        self, base_url: str, path: str, skip: int
    ) -> lxml.html.HtmlElement:
        """Fetch one page of the listing and return parsed tree."""
        url = f"{base_url}{path}?max={HB_PAGE_SIZE}&skip={skip}"
        resp = self._get(url)
        return lxml.html.fromstring(resp.text.replace("\r\n", "\n"))

    def _parse_listing_rows(
        self, tree: lxml.html.HtmlElement, court_cfg: dict
    ) -> list[dict]:
        """Parse search-result rows from a listing page."""
        rows = CSSSelector("tr.search-result")(tree)
        cases = []
        for row in rows:
            try:
                case = self._parse_row(row, court_cfg)
                if case:
                    cases.append(case)
            except Exception as exc:
                logger.warning("Failed to parse row: %s", exc)
        return cases

    def _parse_row_meta(self, row, court_cfg: dict) -> dict | None:
        """Read one ``<tr class="search-result">`` row, without any request.

        Returns the case fields the row carries (``court_name``,
        ``file_number``, ``date``, optional ``type`` and ``title``) plus
        ``pdf_link`` and ``detail_href`` (either may be ``None``), or
        ``None`` for a row without a file number.
        """
        tds = row.findall("td")
        if len(tds) < 2:
            return None

        # Left td: date, file_number, norms, legal_area, type
        # Fields are separated by <br> tags; text_content() loses them.
        # Serialize inner HTML and split on <br> to get fields.
        left_td = tds[0]
        left_html = etree.tostring(left_td, encoding="unicode", method="html")
        # Split on <br>, strip tags and whitespace
        parts = re.split(r"<br\s*/?>", left_html, flags=re.IGNORECASE)
        left_lines = [self.strip_tags(p).strip() for p in parts]
        left_lines = [line for line in left_lines if line]
        # Typical: ['29.01.2026', '2 U 106/22', '§§ 823 ...', 'Zivilrecht', 'Urteil']
        file_number = left_lines[1] if len(left_lines) > 1 else ""
        case_type = left_lines[-1] if len(left_lines) > 2 else ""

        # Right td: PDF link, abstract, detail link
        right_td = tds[1]
        pdf_link = None
        title = ""
        detail_href = None

        for link in right_td.findall(".//a"):
            href = link.get("href", "")
            if "/sixcms/media.php/" in href and href.endswith(".pdf"):
                pdf_link = href
                link_text = link.text_content().strip()
                # Strip "(pdf, NNN KB)" suffix
                title = re.sub(r"\s*\(pdf,\s*[\d.,]+\s*[KMG]?B\)\s*$", "", link_text)
            elif "detail.php?gsid=" in href:
                detail_href = href

        if not file_number:
            return None

        meta: dict = {
            "court_name": court_cfg["court_name"],
            "file_number": file_number,
            "date": row.get("data-date", ""),
            "pdf_link": pdf_link,
            "detail_href": detail_href,
        }
        if case_type and case_type in ("Urteil", "Beschluss", "Sonstiges"):
            meta["type"] = case_type
        if title:
            meta["title"] = title
        return meta

    def _complete_case(self, meta: dict, court_cfg: dict) -> dict | None:
        """Download the PDF (and the Leitsatz) of a row and build the case."""
        case = {k: v for k, v in meta.items() if k not in ("pdf_link", "detail_href")}
        file_number = case["file_number"]

        # Fetch PDF content. source_url points to the PDF itself — that's
        # the canonical artifact content was extracted from.
        if meta["pdf_link"]:
            pdf_url = f"{court_cfg['base_url']}{meta['pdf_link']}"
            try:
                content = self._extract_text_from_pdf(pdf_url)
                if content and len(content) >= 10:
                    case["content"] = content
                    case["source_url"] = pdf_url
            except Exception as exc:
                logger.warning("Failed to extract PDF for %s: %s", file_number, exc)

        if "content" not in case:
            logger.debug("No content for %s, skipping", file_number)
            return None

        # Optionally fetch detail page for full abstract
        if meta["detail_href"]:
            try:
                abstract = self._fetch_abstract(
                    court_cfg["base_url"], meta["detail_href"]
                )
                if abstract:
                    case["abstract"] = abstract
            except Exception as exc:
                logger.debug("Failed to fetch detail for %s: %s", file_number, exc)

        return case

    def _parse_row(self, row, court_cfg: dict) -> dict | None:
        """Parse a single <tr class="search-result"> row into a case."""
        date = row.get("data-date", "")

        # Client-side date filtering
        if self.date_from and date < self.date_from:
            return None
        if self.date_to and date > self.date_to:
            return None

        meta = self._parse_row_meta(row, court_cfg)
        if meta is None:
            return None
        return self._complete_case(meta, court_cfg)

    def _fetch_abstract(self, base_url: str, detail_href: str) -> str | None:
        """Fetch detail page and extract Leitsatz."""
        url = f"{base_url}/entscheidungen/{detail_href}"
        tree = self._get_html_tree(url)

        for info_div in CSSSelector("div.project_info")(tree):
            left = info_div.find('.//div[@class="project_info_left"]')
            right = info_div.find('.//div[@class="project_info_right"]')
            if left is not None and right is not None:
                label = left.text_content().strip()
                if label == "Leitsatz":
                    return right.text_content().strip() or None
        return None

    def _iter_listing_pages(self, court_cfg: dict):
        """Yield ``(tree, rows)`` for each listing page of one court.

        Pages are requested with ``skip`` in steps of ``HB_PAGE_SIZE``
        until a page holds fewer rows. Request errors propagate.
        """
        skip = 0
        while True:
            tree = self._fetch_listing_page(
                court_cfg["base_url"], court_cfg["path"], skip
            )
            rows = CSSSelector("tr.search-result")(tree)
            yield tree, rows
            if len(rows) < HB_PAGE_SIZE:
                return
            skip += HB_PAGE_SIZE

    def _listing_dates(self, court_cfg: dict) -> list[str]:
        """Return the ``data-date`` of every listed decision of one court.

        Cached per instance, so counting several date ranges walks each
        portal's listing only once.
        """
        key = court_cfg["base_url"]
        if key not in self._listing_dates_cache:
            self.base_url = key
            self._listing_dates_cache[key] = [
                row.get("data-date", "")
                for _tree, rows in self._iter_listing_pages(court_cfg)
                for row in rows
            ]
        return self._listing_dates_cache[key]

    def count_cases(self, date_from: str | None, date_to: str | None) -> int:
        """Count listed decisions per ``data-date`` across the court portals.

        The portals have no date filter or per-range hit counter, so the
        listing pages (100 rows each, no PDF/detail fetches) are walked and
        each row's date compared with the range.
        """
        total = 0
        for court_cfg in self._get_courts():
            for date in self._listing_dates(court_cfg):
                if date_from and date < date_from:
                    continue
                if date_to and date > date_to:
                    continue
                total += 1
        return total

    def get_cases(self) -> list[dict]:
        """Scrape all configured courts and return cases."""
        cases: list[dict] = []
        courts = self._get_courts()

        for court_cfg in courts:
            self.base_url = court_cfg["base_url"]

            logger.info("Scraping %s ...", court_cfg["court_name"])

            try:
                for page_no, (tree, _rows) in enumerate(
                    self._iter_listing_pages(court_cfg)
                ):
                    page_cases = self._parse_listing_rows(tree, court_cfg)
                    if not page_cases and page_no > 0:
                        break
                    for case in page_cases:
                        cases.append(case)
                        if self.limit and len(cases) >= self.limit:
                            return cases
            except requests.RequestException as exc:
                logger.warning("Failed to fetch listing: %s", exc)

        return cases

    # ------------------------------------------------------------------
    # Targeted citation-based lookup (LookupMixin)
    # ------------------------------------------------------------------

    @staticmethod
    def _court_key(court_hint: str | None) -> str | None:
        """Map a court hint to a key of COURTS, or ``None``.

        Accepts the key (``ovg``), the OLDP slug (``ovghb``) and the court
        name used by this provider.
        """
        hint = (court_hint or "").strip().lower()
        if not hint:
            return None
        for key, cfg in COURTS.items():
            if hint in (key, HB_OLDP_SLUGS[key], cfg["court_name"].lower()):
                return key
        return None

    def _listing_rows(self, court_cfg: dict) -> list[dict]:
        """Metadata of every listed decision of one court (cached)."""
        key = court_cfg["base_url"]
        if key not in self._listing_rows_cache:
            self.base_url = key
            metas = []
            for _tree, rows in self._iter_listing_pages(court_cfg):
                for row in rows:
                    meta = self._parse_row_meta(row, court_cfg)
                    if meta and meta["pdf_link"]:
                        metas.append(meta)
            self._listing_rows_cache[key] = metas
        return self._listing_rows_cache[key]

    def lookup_search(
        self,
        file_number: str | None = None,
        ecli: str | None = None,
        court_hint: str | None = None,
        date: str | None = None,
        limit: int = 10,
    ) -> list[dict]:
        """Look up a Bremen decision by Aktenzeichen.

        The portals have no search, so the listing is walked (one or two
        requests per court) and matched locally. ``court_hint`` (``ovg``,
        the OLDP slug ``ovghb`` or the court name) limits it to one
        portal; without it all five are walked.
        """
        if not file_number:
            raise ValueError("Bremen lookup requires file_number (ecli not supported)")

        key = self._court_key(court_hint)
        courts = [COURTS[key]] if key else list(COURTS.values())

        candidates: list[dict] = []
        for court_cfg in courts:
            for meta in self._listing_rows(court_cfg):
                if not file_number_matches(file_number, meta["file_number"]):
                    continue
                doc_id = f"{court_cfg['base_url']}{meta['pdf_link']}"
                self._remember_lookup_entry(doc_id, meta)
                candidates.append(
                    {
                        "doc_id": doc_id,
                        "court_name": meta["court_name"],
                        "file_number": meta["file_number"],
                        "date": meta["date"],
                        "ecli": "",
                        "type": meta.get("type", ""),
                        "snippet": meta.get("title", "")[:200],
                    }
                )
        return candidates[:limit]

    def lookup_source_url(self, doc_id: str) -> str | None:
        return doc_id

    def lookup_fetch(self, doc_id: str) -> dict | None:
        """Fetch a decision by its PDF URL (the id of a search candidate).

        Uses the listing row kept by :meth:`lookup_search`; in a new
        process the court's listing is walked again to find the row.
        """
        court_cfg = next(
            (cfg for cfg in COURTS.values() if doc_id.startswith(cfg["base_url"])),
            None,
        )
        if court_cfg is None:
            raise ValueError(f"Not a Bremen document id: {doc_id!r}")
        meta = self._recall_lookup_entry(doc_id)
        if meta is None:
            pdf_link = doc_id[len(court_cfg["base_url"]) :]
            meta = next(
                (m for m in self._listing_rows(court_cfg) if m["pdf_link"] == pdf_link),
                None,
            )
            if meta is None:
                return None
        self.base_url = court_cfg["base_url"]
        return self._complete_case(meta, court_cfg)
