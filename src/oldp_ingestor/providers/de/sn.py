"""Provider for Sachsen ESAMOSplus (Scopeland/ASP.NET).

Fetches case law from justiz.sachsen.de/esamosplus/.
Covers OLG Dresden + 3 Landgerichte + 11 Amtsgerichte.

Uses Playwright for browser automation due to ASP.NET ViewState/PostBack
complexity. Content is PDF-only.
"""

import logging
import re
import time
from collections.abc import Iterator

import lxml.html

from oldp_ingestor.providers.base import CaseProvider
from oldp_ingestor.providers.lookup import (
    LookupCapability,
    LookupMixin,
    file_number_matches,
)
from oldp_ingestor.providers.playwright_client import PlaywrightBaseClient

logger = logging.getLogger(__name__)

SN_BASE_URL = "https://www.justiz.sachsen.de/esamosplus"
SEARCH_URL = f"{SN_BASE_URL}/pages/suchen.aspx"

# Court dropdown values (DV1_C39)
COURTS = {
    "Oberlandesgericht Dresden": "1012",
    "Amtsgericht Stollberg": "1015",
    "Amtsgericht Döbeln": "1017",
    "Amtsgericht Bautzen": "1018",
    "Amtsgericht Dresden": "1019",
    "Landgericht Dresden": "1020",
    "Amtsgericht Dippoldiswalde": "1021",
    "Amtsgericht Meißen": "1022",
    "Amtsgericht Pirna": "1023",
    "Amtsgericht Riesa": "1024",
    "Amtsgericht Leipzig": "1025",
    "Landgericht Leipzig": "1026",
    "Amtsgericht Eilenburg": "1027",
    "Amtsgericht Torgau": "1028",
    "Landgericht Zwickau": "1029",
}

# OLDP slug of each court in COURTS. "Amtsgericht Stollberg" has no OLDP court.
SN_OLDP_SLUGS = {
    "Oberlandesgericht Dresden": "olgdres",
    "Amtsgericht Döbeln": "ag-dobeln",
    "Amtsgericht Bautzen": "ag-bautzen",
    "Amtsgericht Dresden": "ag-dresden",
    "Landgericht Dresden": "lg-dresden",
    "Amtsgericht Dippoldiswalde": "ag-dippoldiswalde",
    "Amtsgericht Meißen": "ag-meien",
    "Amtsgericht Pirna": "ag-pirna",
    "Amtsgericht Riesa": "ag-riesa",
    "Amtsgericht Leipzig": "ag-leipzig",
    "Landgericht Leipzig": "lg-leipzig",
    "Amtsgericht Eilenburg": "ag-eilenburg",
    "Amtsgericht Torgau": "ag-torgau",
    "Landgericht Zwickau": "lg-zwickau",
}

# Reverse map: value -> court name
_COURT_BY_VALUE = {v: k for k, v in COURTS.items()}

# Lookup document id: "<court>::<file number>::<date>". A PDF only comes
# from clicking its row in a result list, so the id names the row.
_DOC_ID_SEP = "::"
# A file-number search matches by prefix ("1 T 4" lists "1 T 483/06"), so
# the exact row can sit on a later result page (about six rows each).
_LOOKUP_MAX_PAGES = 5

# A decision type as a single word: "Urteil", "Beschluss", "Endurteil",
# "Hinweisbeschluss", "Versäumnisurteil", ... ("Beschluß" before 2006).
_TYPE_WORD = (
    r"(?:[A-ZÄÖÜ][a-zäöüß]*(?:urteil|beschlu(?:ss|ß)|verfügung|gerichtsbescheid)"
    r"|Urteil|Beschlu(?:ss|ß)|Verfügung|Gerichtsbescheid)"
)
_DATE = r"\d{1,2}\.\s*(?:\d{1,2}\.|[A-Za-zä]+)\s*\d{4}"

# The heading is searched in the head of the document only, so that a
# "Beschluss:" inside the operative part of a judgment is not picked up.
_HEADING_SEARCH_CHARS = 3000


def _normalise_type(raw: str) -> str:
    return raw.capitalize().replace("luß", "luss")


def extract_case_type(text: str, file_number: str = "") -> str | None:
    """Find the decision type in the text of an ESAMOSplus PDF.

    The result table has no type column, so the type is read from the PDF:

    1. The citation line the court prints after the Leitsatz, e.g.
       ``OLG Dresden, 4. Zivilsenat, Urteil vom 9. Juni 2026, Az.: 4 U 1406/25``.
       It must name *file_number*, because a Leitsatz often cites other
       decisions in the same form.
    2. Otherwise the heading of the decision, a line of its own such as
       ``URTEIL``, ``BESCHLUSS`` or ``B E S C H L U S S``.

    Returns ``None`` when neither is found.
    """
    if file_number:
        az = r"\s*".join(re.escape(part) for part in file_number.split())
        citation = re.search(
            rf"\b(?P<type>{_TYPE_WORD})\s+vom\s+{_DATE}\s*,?\s*"
            rf"(?:-\s*|Az\.?\s*:?\s*){az}(?![\w/])",
            text,
        )
        if citation:
            return _normalise_type(citation.group("type"))

    for line in text[:_HEADING_SEARCH_CHARS].splitlines():
        line = line.strip()
        if re.fullmatch(r"(?:\S ){2,}\S", line):  # letter-spaced heading
            line = line.replace(" ", "")
        if re.fullmatch(_TYPE_WORD, line.capitalize()):
            return _normalise_type(line)

    return None


class SnCaseProvider(LookupMixin, PlaywrightBaseClient, CaseProvider):
    """Fetches case law from ESAMOSplus (Saxon ordinary courts).

    Uses Playwright to handle ASP.NET WebForms ViewState/PostBack.
    Content is PDF-only; text is extracted via pymupdf.

    Supports server-side date filtering via Playwright form interaction
    with the ESAMOSplus ASP.NET WebForms search page. Date fields
    ``#DV1_C34`` (from) and ``#DV1_C35`` (to) are filled with DD.MM.YYYY
    values before submitting the search. The server returns only matching
    results.

    Args:
        court: Filter to single court name (e.g. "Oberlandesgericht Dresden").
        date_from: Only include decisions on or after this date (YYYY-MM-DD).
            Filled into ``#DV1_C34`` (DD.MM.YYYY) for server-side filtering.
        date_to: Only include decisions on or before this date (YYYY-MM-DD).
            Filled into ``#DV1_C35`` (DD.MM.YYYY) for server-side filtering.
        limit: Maximum number of cases to return.
        request_delay: Delay in seconds between page loads.
    """

    # ESAMOSplus publishes with long delays (2026-11-21: newest decision in a
    # 90-day window was dated 2026-09-28; the 7-day window never found any).
    LOOKBACK_DAYS = 90

    # OLDP slugs of the courts in SN_OLDP_SLUGS (ESAMOSplus only covers the
    # ordinary courts). Explicit slugs, because ``state_ids: [15]`` would
    # also match the OVG and VerfGH (sn-ovg / sn-verfgh) and the Saxon
    # specialised courts.
    COVERAGE_COURT_FILTER = {"slugs": sorted(set(SN_OLDP_SLUGS.values()))}
    COVERAGE_NOTE = "search result rows, paged through (~6 per page)"

    LOOKUP_CAPABILITY = LookupCapability(
        keys=("file_number", "court"),
        court_filter={"slugs": sorted(set(SN_OLDP_SLUGS.values()))},
        cost="high",
    )

    SOURCE = {
        "name": "ESAMOSplus Sachsen",
        "homepage": "https://www.justiz.sachsen.de/esamosplus/",
    }

    def __init__(
        self,
        court: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int | None = None,
        request_delay: float = 0.5,
        proxy: str | None = None,
    ):
        super().__init__(request_delay=request_delay, proxy=proxy)
        self.court = court
        self.date_from = date_from
        self.date_to = date_to
        self.limit = limit

    @staticmethod
    def _iso_to_german(iso_date: str) -> str:
        """Convert YYYY-MM-DD to DD.MM.YYYY."""
        parts = iso_date.split("-")
        if len(parts) == 3:
            return f"{parts[2]}.{parts[1]}.{parts[0]}"
        return iso_date

    @staticmethod
    def _german_to_iso(german_date: str) -> str:
        """Convert DD.MM.YYYY to YYYY-MM-DD."""
        parts = german_date.strip().split(".")
        if len(parts) == 3:
            return f"{parts[2]}-{parts[1]}-{parts[0]}"
        return german_date

    def _extract_pdf_from_response(self, page) -> bytes | None:
        """Handle PDF download triggered by clicking a document button.

        The server responds with raw PDF bytes when a document button
        is clicked. We intercept the response.
        """
        # Not used in current approach — see get_cases for download handling
        return None

    def _parse_results_table(self, html: str, table_id: str) -> list[dict]:
        """Parse results table (DV16_Table or DV13_Table) into case metadata.

        Columns: 0=selector, 1=date (Col0), 2=file_number (Col1),
        3=court (Col2), 4=document (Col3).
        Data elements are either <span> (DV16) or <input type="submit"> (DV13).
        """
        tree = lxml.html.fromstring(html)
        rows = []

        # Find the table
        table = tree.xpath(f'//*[@id="{table_id}"]')
        if not table:
            logger.debug("Table %s not found in HTML", table_id)
            return rows

        for tr in table[0].xpath(".//tr"):
            cells = tr.xpath("td")
            if len(cells) < 5:
                continue

            # Extract date (Col0, cells[1])
            date_el = cells[1].xpath(
                ".//span[contains(@id,'_Col0_')] | "
                ".//input[@type='submit'][contains(@id,'_Col0_')]"
            )
            if not date_el:
                continue
            date_raw = (
                date_el[0].get("value", "") or date_el[0].text_content()
            ).strip()
            if not re.match(r"\d{2}\.\d{2}\.\d{4}", date_raw):
                continue

            date = self._german_to_iso(date_raw)

            # Extract file number (Col1, cells[2])
            az_el = cells[2].xpath(
                ".//span[contains(@id,'_Col1_')] | "
                ".//input[@type='submit'][contains(@id,'_Col1_')]"
            )
            file_number = ""
            abstract = None
            if az_el:
                file_number = (
                    az_el[0].get("value", "") or az_el[0].text_content()
                ).strip()
                title_attr = az_el[0].get("title", "")
                if title_attr:
                    # Strip "Leitsatz:" prefix if present
                    abstract = re.sub(r"^Leitsatz:\s*", "", title_attr.strip())

            # Extract court name (Col2, cells[3])
            court_el = cells[3].xpath(
                ".//span[contains(@id,'_Col2_')] | "
                ".//input[@type='submit'][contains(@id,'_Col2_')]"
            )
            court_name = ""
            if court_el:
                court_name = (
                    court_el[0].get("value", "") or court_el[0].text_content()
                ).strip()

            # Extract document button name (Col3, cells[4])
            doc_btn = cells[4].xpath(".//input[@type='submit'][contains(@id,'_Col3_')]")
            doc_btn_name = doc_btn[0].get("name", "") if doc_btn else ""

            if not file_number or not court_name:
                continue

            entry = {
                "file_number": file_number,
                "date": date,
                "court_name": court_name,
                "doc_btn_name": doc_btn_name,
            }
            if abstract:
                entry["abstract"] = abstract

            rows.append(entry)

        return rows

    @classmethod
    def coverage_court_filter_for(cls, court: str) -> dict | None:
        """``--court "Landgericht Dresden"`` (a key of COURTS) counts its slug."""
        slug = SN_OLDP_SLUGS.get(court)
        return {"slugs": [slug]} if slug else None

    def _iter_result_pages(
        self,
        page,
        date_from: str | None,
        date_to: str | None,
        file_number: str | None = None,
        all_courts: bool = False,
        court: str | None = None,
    ) -> Iterator[list[dict]]:
        """Submit the search on *page* and yield the parsed rows page by page.

        Applies the provider's ``court`` filter and the given date range
        (YYYY-MM-DD, either may be ``None``). The next result page is only
        requested once the consumer asks for it, so callers can click the
        document buttons of the current page in between.

        Args:
            page: Playwright page to drive.
            date_from: Range start (YYYY-MM-DD) or ``None``.
            date_to: Range end (YYYY-MM-DD) or ``None``.
            file_number: Filled into the Aktenzeichen field (``#DV1_C36``),
                which matches by prefix.
            court: Court name to select instead of the provider's ``court``.
            all_courts: Without a court, clear the free-text court
                field (``#DV1_C33``). The form prefills it with
                "Oberlandesgericht Dresden", which limits a search to that
                court (2026-12-21: an LG Leipzig file number is only found
                with the field cleared or the court selected).
        """
        logger.info("Loading ESAMOSplus search page...")
        page.goto(SEARCH_URL, timeout=60000)
        page.wait_for_selector("#DV1_C24", timeout=30000)

        # Set court filter if specified
        court_value = COURTS.get(court or self.court or "")
        if court_value:
            page.select_option("#DV1_C39", court_value)
            time.sleep(1)  # Wait for auto-postback
        elif all_courts:
            page.fill("#DV1_C33", "")

        if file_number:
            page.fill("#DV1_C36", file_number)

        # Set date range
        if date_from:
            page.fill("#DV1_C34", self._iso_to_german(date_from))
        if date_to:
            page.fill("#DV1_C35", self._iso_to_german(date_to))

        logger.info("Submitting search...")
        page.click("#DV1_C24")
        page.wait_for_load_state("networkidle", timeout=30000)

        # After search, results may appear in DV13_Table (search results)
        # or remain in DV16_Table (latest decisions). Check for DV13 first.
        if page.query_selector("#DV13_Table"):
            table_id = "DV13_Table"
        else:
            table_id = "DV16_Table"

        while True:
            if self.request_delay > 0:
                time.sleep(self.request_delay)

            entries = self._parse_results_table(page.content(), table_id)
            logger.info("Parsed %d entries from %s", len(entries), table_id)
            if not entries:
                return
            yield entries

            next_btn = page.query_selector(
                'input[type="submit"][value="Vorwärts"]:not([disabled])'
            )
            if not next_btn:
                return
            next_btn.click()
            page.wait_for_load_state("networkidle", timeout=30000)

    def count_cases(self, date_from: str | None, date_to: str | None) -> int:
        """Count the result rows of one search, paging with "Vorwärts".

        The result list has no hit counter, so every result page (about six
        rows each) is loaded; no PDFs are downloaded.

        Only rows dated inside the range count. When a search renders no
        result table, the page still shows its "latest decisions" table
        (``DV16_Table``); counting those rows would turn an empty range into
        a non-zero count.
        """
        self._ensure_browser()
        page = self._context.new_page()
        try:
            return sum(
                1
                for entries in self._iter_result_pages(page, date_from, date_to)
                for entry in entries
                if (not date_from or entry.get("date", "") >= date_from)
                and (not date_to or entry.get("date", "") <= date_to)
            )
        finally:
            page.close()
            self.close()

    def _download_into(self, page, doc_btn_name: str, entry: dict) -> None:
        """Click a row's document button and add the PDF text to *entry*.

        Sets ``content``, ``source_url`` and (if found) ``type``. *entry*
        is left without ``content`` when the PDF has no usable text. The
        server responds with Content-Disposition: attachment, so the page
        stays on the results table (no navigation).
        """
        import pymupdf

        with page.expect_download(timeout=30000) as download_info:
            page.click(f'input[name="{doc_btn_name}"]')

        download = download_info.value
        pdf_path = download.path()
        if not pdf_path:
            return
        doc = pymupdf.open(str(pdf_path))
        paragraphs = []
        for pg in doc:
            text = pg.get_text()
            if text.strip():
                paragraphs.append(text)
        doc.close()
        if not paragraphs:
            return
        content = "\n".join(f"<p>{t}</p>" for t in paragraphs)
        if len(content) < 10:
            return
        entry["content"] = content
        case_type = extract_case_type("\n".join(paragraphs), entry["file_number"])
        if case_type:
            entry["type"] = case_type
        # download.url is the PDF request URL
        entry["source_url"] = download.url or SEARCH_URL

    def get_cases(self) -> list[dict]:
        """Navigate ESAMOSplus, search, and extract cases."""
        cases: list[dict] = []
        self._ensure_browser()
        page = self._context.new_page()

        try:
            for entries in self._iter_result_pages(page, self.date_from, self.date_to):
                for entry in entries:
                    doc_btn_name = entry.pop("doc_btn_name", "")
                    if not doc_btn_name:
                        continue

                    try:
                        self._download_into(page, doc_btn_name, entry)
                    except Exception as exc:
                        logger.warning(
                            "Failed to download PDF for %s: %s",
                            entry["file_number"],
                            exc,
                        )
                        continue

                    if "content" not in entry:
                        continue

                    cases.append(entry)
                    if self.limit and len(cases) >= self.limit:
                        return cases

        except Exception as exc:
            self.record_source_error("ESAMOSplus scraping failed: %s", exc)
        finally:
            page.close()
            self.close()

        return cases

    # ------------------------------------------------------------------
    # Targeted citation-based lookup (LookupMixin)
    # ------------------------------------------------------------------

    @staticmethod
    def _court_name(court_hint: str | None) -> str | None:
        """Map a court hint (ESAMOSplus name or OLDP slug) to a key of COURTS."""
        hint = (court_hint or "").strip()
        if hint in COURTS:
            return hint
        for name, slug in SN_OLDP_SLUGS.items():
            if hint.lower() == slug:
                return name
        return None

    def _matching_rows(self, page, file_number: str, court: str | None):
        """Search by file number; yield the exact rows of the first pages.

        Rows are yielded while their result page is open, so the caller
        can click a row's document button.
        """
        pages = self._iter_result_pages(
            page, None, None, file_number=file_number, all_courts=True, court=court
        )
        for page_no, entries in enumerate(pages):
            for entry in entries:
                if file_number_matches(file_number, entry["file_number"]):
                    yield entry
            if page_no + 1 >= _LOOKUP_MAX_PAGES:
                return

    def lookup_search(
        self,
        file_number: str | None = None,
        ecli: str | None = None,
        court_hint: str | None = None,
        date: str | None = None,
        limit: int = 10,
    ) -> list[dict]:
        """Look up an ESAMOSplus decision by Aktenzeichen (one search).

        ``court_hint`` (an ESAMOSplus court name such as "Landgericht
        Leipzig", or the OLDP slug) limits the search to that court;
        without it all courts of the portal are searched.
        """
        if not file_number:
            raise ValueError("ESAMOSplus lookup requires file_number")

        self._ensure_browser()
        page = self._context.new_page()
        try:
            candidates = [
                {
                    "doc_id": _DOC_ID_SEP.join(
                        (entry["court_name"], entry["file_number"], entry["date"])
                    ),
                    "court_name": entry["court_name"],
                    "file_number": entry["file_number"],
                    "date": entry["date"],
                    "ecli": "",
                    "type": "",
                    "snippet": entry.get("abstract", "")[:200],
                }
                for entry in self._matching_rows(
                    page, file_number, self._court_name(court_hint)
                )
            ]
        finally:
            page.close()
        return candidates[:limit]

    def lookup_fetch(self, doc_id: str) -> dict | None:
        """Fetch a decision by the document id of a search candidate.

        Repeats the file-number search (the PDF only comes from clicking
        its result row), then downloads the PDF.
        """
        parts = doc_id.split(_DOC_ID_SEP)
        if len(parts) != 3:
            raise ValueError(f"Not an ESAMOSplus document id: {doc_id!r}")
        court_name, file_number, date = parts

        self._ensure_browser()
        page = self._context.new_page()
        try:
            for entry in self._matching_rows(
                page, file_number, self._court_name(court_name)
            ):
                if entry["court_name"] != court_name or entry["date"] != date:
                    continue
                doc_btn_name = entry.pop("doc_btn_name", "")
                if not doc_btn_name:
                    return None
                self._download_into(page, doc_btn_name, entry)
                return entry if "content" in entry else None
            return None
        finally:
            page.close()
