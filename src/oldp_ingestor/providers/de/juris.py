"""Providers for eJustiz Bürgerservice portals (Juris-based).

All German state legal portals running juris eJustiz share the same SPA
architecture. The base class handles search, pagination, and case detail
extraction. Subclasses only override BASE_URL.

Covered states: BB (Berlin-Brandenburg), HH (Hamburg), MV (Mecklenburg-
Vorpommern), RLP (Rhineland-Palatinate), SA (Saxony-Anhalt),
SH (Schleswig-Holstein), BW (Baden-Württemberg), SL (Saarland),
HE (Hessen), TH (Thüringen).

These sites are JavaScript SPAs that require Playwright for rendering.

Supports an optional ``cache_dir`` so that parsed case dicts are persisted
to disk.  On subsequent runs the cached file is read instead of
re-fetching via Playwright, allowing interrupted runs to resume.
"""

import json
import logging
import os
import re
from datetime import datetime

import lxml.html
from lxml.cssselect import CSSSelector

from oldp_ingestor.providers.base import CaseProvider
from oldp_ingestor.providers.lookup import (
    LookupCapability,
    LookupMixin,
    normalise_file_number,
)
from oldp_ingestor.providers.playwright_client import PlaywrightBaseClient

logger = logging.getLogger(__name__)


def _transient_playwright_errors() -> tuple[type[BaseException], ...]:
    """Return the tuple of exception classes treated as transient SPA failures.

    Imported lazily so the module still imports when ``playwright`` is not
    installed (e.g. coverage / lint-only environments). On failure we fall
    back to a permissive tuple of generic transient exceptions so the
    defensive ``try/except`` blocks still catch network-class problems.

    Same pattern as ``eu.py`` (PR #8) — transient infrastructure failures
    must NOT abort the whole ``cases <juris-X>`` command. The caller logs
    a WARNING with the exception class name and treats the run as
    end-of-run (returning whatever has been collected so far).
    """
    try:
        from playwright._impl._errors import Error as PWError
        from playwright._impl._errors import TimeoutError as PWTimeoutError

        return (PWTimeoutError, PWError, ConnectionError, TimeoutError, OSError)
    except ImportError:  # pragma: no cover
        return (ConnectionError, TimeoutError, OSError)


# Page predicate for SPA pagination: true once the result list shows a
# document link that was not on the previous page (``arg``: its IDs).
_NEW_LISTING_JS = r"""prev => [...document.querySelectorAll('a[href*="/document/"]')]
    .map(a => (a.getAttribute('href').match(/\/document\/([A-Z0-9]+)\//) || [])[1])
    .some(id => id && !prev.includes(id))"""


# Info table selectors
_INFO_LABELS = {
    "Gericht": "court_name",
    "Entscheidungsdatum": "date",
    "Aktenzeichen": "file_number",
    "Dokumenttyp": "type",
    "ECLI": "ecli",
}


class JurisCaseProvider(LookupMixin, PlaywrightBaseClient, CaseProvider):
    """Base provider for eJustiz Bürgerservice portals.

    All German state legal portals running juris eJustiz share the
    same SPA architecture. Subclasses only override BASE_URL and
    potentially CSS selectors.

    Supports server-side date filtering via Playwright extended search
    form. When date_from/date_to are set, Playwright clicks "Erweiterte
    Suche" to reveal date fields, fills ``#DatumInputFrom`` /
    ``#DatumInputTo`` (DD.MM.YYYY format), and submits the search. The
    portal returns only matching results. All 10 state subclasses
    inherit this behavior.

    Args:
        court: Optional court filter.
        date_from: Optional start date (YYYY-MM-DD). Triggers Playwright-based
            extended search; filled into ``#DatumInputFrom`` (DD.MM.YYYY) for
            server-side filtering.
        date_to: Optional end date (YYYY-MM-DD). Triggers Playwright-based
            extended search; filled into ``#DatumInputTo`` (DD.MM.YYYY) for
            server-side filtering.
        limit: Maximum number of cases to return.
        request_delay: Delay in seconds between page loads.
    """

    BASE_URL: str = ""
    SEARCH_PATH: str = "/search"
    COVERAGE_NOTE = (
        "juris hit counter for the decision category (#searchhits); "
        "may include decisions without an OLDP court"
    )
    # OLDP state IDs the portal indexes. Subclasses override. Used to
    # resolve provider→courts coverage against the OLDP courts API at
    # ``lookup providers`` time. Berlin-Brandenburg portal covers two
    # states (Berlin + Brandenburg) — modelled as a list for uniformity.
    LOOKUP_STATE_IDS: tuple[int, ...] = ()
    # The SPA needs time to render — wait for the result list or document content.
    #
    # Selector list includes both legacy class names (single-hyphen: kept for
    # safety / older bundles) and the modern BEM-style class names actually
    # emitted by the current juris bundle (V08_30_00, identical for all 10
    # states): ``.result-list__entry``, ``.result-list-item``.
    # ``.docLayoutText`` / ``.jportal-content`` are the detail-page anchors.
    # ``.no-results-body`` is legacy; empty searches are detected via
    # :attr:`NO_HITS_SELECTOR`. Extending here keeps the base class working
    # for every state subclass — backwards compatible by construction.
    WAIT_SELECTOR: str = (
        ".result-list-entry, .result-list__entry, .result-list-item, "
        ".result-list__title, .no-results-body, "
        ".docLayoutText, .jportal-content"
    )
    # Rendered instead of a result list when the search matched nothing
    # (bundle V08_37: ``<span id="searchhits">Ihre Suche ergab keine
    # Treffer.</span>``; ``#searchhits`` does not exist before a search).
    # Without it an empty date window waited out SPA_TIMEOUT on every
    # attempt and was reported as a source error: prod 2026-10..11, the
    # juris-hh/mv/rlp/sa/sl/th "timeouts" were all weeks without new hits.
    NO_HITS_SELECTOR: str = "#searchhits:has-text('keine Treffer')"
    # Sidebar category holding court decisions (``#categories_select_<id>``).
    # The date search spans every category (laws, gazettes, ...): on
    # juris-mv only 13 of 209 hits dated 2026-10 were decisions, and each
    # other hit cost a document page load before being discarded. Hessen
    # names the category "LaReDa".
    DECISION_CATEGORY: str = "Rechtsprechung"
    # The portals publish decisions weeks to months after the decision
    # date, so a 7-day ``--date-from`` window misses most of them. Counts
    # on 2026-11-29 by decision month (all 10 portals): Jul 475, Aug 419,
    # Sep 367, Oct 281, Nov 1-15 64. Prod had ingested 250 juris cases in
    # total since 2026-05.
    LOOKBACK_DAYS = 90
    # Each listed decision costs a Playwright page load, and a 90-day window
    # lists 150-400 decisions per portal, nearly all of them already in OLDP
    # after the first run. With --state-dir, decisions whose document URL
    # OLDP already has (delivered_juris-<x>.json) are skipped before loading.
    TRACK_DELIVERED = True
    # Timeout for SPA rendering (ms). 15s was too tight: prod 2026-05-28..06-04
    # saw juris-he/mv/rlp/sa/th repeatedly time out on the post-submit
    # ``wait_for_selector`` while the portal API was still returning the
    # first results page. 30s matches the upstream search-API p95 we
    # observed and clears the timeouts in dev without making the happy
    # path slower (selector resolves the moment results render).
    SPA_TIMEOUT: int = 30000
    # Attempts for loading + submitting the extended search before giving up.
    # Prod sees occasional transient failures (``Page.goto`` timeout, date
    # fields not rendered); a fresh page after a short pause usually clears
    # it. (Most "timeouts" before 2026-11 were empty weeks, see
    # NO_HITS_SELECTOR.)
    SEARCH_ATTEMPTS: int = 3
    # Seconds to wait between search attempts (multiplied by attempt number).
    SEARCH_RETRY_DELAY: float = 30.0

    def __init__(
        self,
        court: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        limit: int | None = None,
        request_delay: float = 0.5,
        proxy: str | None = None,
        cache_dir: str | None = None,
    ):
        super().__init__(request_delay=request_delay, proxy=proxy)
        self.court = court
        self.date_from = date_from
        self.date_to = date_to
        self.limit = limit
        self.cache_dir = cache_dir
        if cache_dir:
            os.makedirs(cache_dir, exist_ok=True)

    # Whether the initial search with date filters has been submitted
    _search_submitted: bool = False

    def __init_subclass__(cls, **kwargs):
        """Auto-build :data:`LOOKUP_CAPABILITY` from each subclass's
        ``LOOKUP_STATE_IDS`` so per-state subclasses don't have to repeat
        the declaration. Subclasses that don't set ``LOOKUP_STATE_IDS``
        inherit an empty capability and won't appear in ``lookup
        providers`` court coverage."""
        super().__init_subclass__(**kwargs)
        cls.LOOKUP_CAPABILITY = LookupCapability(
            keys=("file_number",),
            court_filter=(
                {"state_ids": list(cls.LOOKUP_STATE_IDS)}
                if cls.LOOKUP_STATE_IDS
                else {}
            ),
            cost="high",
        )

    def _search_url(self, page: int = 1) -> str:
        """Build search URL for a given page.

        For page 1, if date filters are set, we use Playwright form interaction
        (see _submit_search_with_dates). Otherwise use the old Jetspeed URL.
        For page > 1, always use the pagination URL.
        """
        if page == 1 and not self._search_submitted:
            return (
                f"{self.BASE_URL}/js_peid/Suchportlet1/media-type/html"
                f"?formhaschangedvalue=yes&eventSubmit_doSearch=suchen"
                f"&action=portlets.jw.MainAction&deletemask=no&wt_form=1"
                f"&form=bsstdFastSearch&desc=all&query=*&standardsuche=suchen"
            )
        elif page == 1:
            # Already submitted via form — return None to signal skip
            return ""
        else:
            pos = 1 + (page - 2) * 25
            return (
                f"{self.BASE_URL}/js_peid/Suchportlet1/media-type/html"
                f"?formhaschangedvalue=yes&eventSubmit_doSearch=suchen"
                f"&action=portlets.jw.MainAction&deletemask=no&wt_form=1"
                f"&form=bsstdFastSearch&desc=all&query=*"
                f"&currentNavigationPosition={pos}&numberofresults=15000"
                f"&sortmethod=standard&standardsuche=suchen"
            )

    @staticmethod
    def _iso_to_german_date(iso_date: str) -> str:
        """Convert YYYY-MM-DD to DD.MM.YYYY."""
        parts = iso_date.split("-")
        if len(parts) == 3:
            return f"{parts[2]}.{parts[1]}.{parts[0]}"
        return iso_date

    def _submit_search_with_dates(self):
        """Submit extended search form and paginate within the SPA.

        Opens the search page, fills DatumInputFrom/DatumInputTo, submits,
        and yields ``(ids, page_dates)`` tuples for each results page by
        clicking the SPA's "next" button.  Staying within the same page
        preserves the date filter context (URL-based pagination loses it).

        Transient Playwright failures (TimeoutError, Error subclasses,
        OS-level network drops) are caught and logged as WARNING; the
        generator returns gracefully instead of propagating. This mirrors
        the PR #8 pattern in ``eu.py`` for the SPARQL endpoint — a single
        flaky SPA load must not abort the whole ``cases juris-X`` run.
        Regression: prod 2026-05-18 05:30:34 UTC, ``juris-hh``, the
        post-submit ``wait_for_selector`` timed out after 30s and the
        bare ``playwright._impl._errors.TimeoutError`` killed the
        command. Now we yield whatever pages we collected and let the
        caller continue (cron picks up the rest next run).
        """
        import time

        self._ensure_browser()

        search_url = f"{self.BASE_URL}{self.SEARCH_PATH}"
        logger.info(
            "Submitting extended search with dates: %s to %s",
            self.date_from,
            self.date_to,
        )

        if self.request_delay > 0:
            time.sleep(self.request_delay)

        transient_errors = _transient_playwright_errors()

        page = None
        try:
            try:
                page = self._open_search_page(search_url)
            except transient_errors as exc:
                # Transient SPA / network failure before we got any
                # results, on every attempt. Don't crash the run (cron
                # retries), but count it as a source error so the run
                # is reported as ``partial`` rather than a clean ``ok``
                # with zero cases.
                self.record_source_error(
                    "Juris extended search failed for %s before any "
                    "results were rendered (%d attempts): %s: %s — "
                    "treating as end-of-run, yielding 0 pages",
                    search_url,
                    self.SEARCH_ATTEMPTS,
                    type(exc).__name__,
                    exc,
                )
                return

            self._search_submitted = True

            # Yield page 1
            total_hits = self._hit_count(page)
            html = page.content()
            ids = list(set(re.findall(r"/document/([A-Z0-9]+)/", html)))
            collected = set(ids)
            page_dates = self._extract_dates_from_listing(html)
            yield ids, page_dates

            # Paginate by clicking "next" within the SPA
            page_num = 1
            while ids:
                next_btns = page.locator('a[aria-label="Next"], [class*=next]')
                if next_btns.count() == 0:
                    break

                if self.request_delay > 0:
                    time.sleep(self.request_delay)

                try:
                    next_btns.first.click()
                    page.wait_for_load_state("networkidle", timeout=30000)
                    # The SPA swaps the list in place; reading it before the
                    # next page rendered found no IDs and silently ended the
                    # run (juris-bb, 2026-11-29: 75 of 165 decisions).
                    page.wait_for_function(
                        _NEW_LISTING_JS, arg=ids, timeout=self.SPA_TIMEOUT
                    )
                except transient_errors as exc:
                    # Pagination step failed mid-run. Keep what we already
                    # yielded and stop cleanly.
                    logger.warning(
                        "Juris pagination failed for %s on page %d: "
                        "%s: %s — treating as end-of-run, returning "
                        "%d page(s) collected so far",
                        search_url,
                        page_num + 1,
                        type(exc).__name__,
                        exc,
                        page_num,
                    )
                    return

                page_num += 1
                html = page.content()
                ids = list(set(re.findall(r"/document/([A-Z0-9]+)/", html)))
                collected.update(ids)
                page_dates = self._extract_dates_from_listing(html)
                yield ids, page_dates

            if total_hits is not None and len(collected) < total_hits:
                logger.warning(
                    "Juris listing for %s ended after %d of %d hits (%d pages)",
                    search_url,
                    len(collected),
                    total_hits,
                    page_num,
                )
        finally:
            if page is not None:
                page.close()

    def _open_search_page(self, search_url: str):
        """Open a fresh page and submit the extended (date) search.

        Retries transient Playwright failures up to :attr:`SEARCH_ATTEMPTS`
        times on a new page each, pausing ``SEARCH_RETRY_DELAY * attempt``
        seconds in between. Returns the page with the results (or the
        no-hits marker) rendered; the caller closes it.

        Raises:
            The last transient Playwright error once all attempts failed.
        """
        import time

        transient_errors = _transient_playwright_errors()
        for attempt in range(1, self.SEARCH_ATTEMPTS + 1):
            page = self._context.new_page()
            try:
                self._open_search_results(page, search_url)
                return page
            except transient_errors as exc:
                page.close()
                if attempt >= self.SEARCH_ATTEMPTS:
                    raise
                delay = self.SEARCH_RETRY_DELAY * attempt
                logger.warning(
                    "Juris extended search attempt %d/%d failed for "
                    "%s: %s: %s — retrying in %.0fs",
                    attempt,
                    self.SEARCH_ATTEMPTS,
                    search_url,
                    type(exc).__name__,
                    exc,
                    delay,
                )
                time.sleep(delay)

    def count_cases(self, date_from: str | None, date_to: str | None) -> int:
        """Read the portal's hit counter for the decision category.

        Submits the same extended date search as :meth:`iter_cases`
        (restricted to :attr:`DECISION_CATEGORY`) and returns the number
        in ``#searchhits`` ("165 Treffer") without paging through results.
        Transient failures are retried like the listing search and then
        propagate. Like the listing, it waits ``request_delay`` before the
        search, so consecutive buckets do not hit the portal back to back.

        The portal search has no court filter, so there is no per-court
        count (:meth:`coverage_court_filter_for` stays ``None``).

        Raises:
            RuntimeError: The results rendered but the hit counter could not
                be read (portal layout changed).
        """
        import time

        saved = (self.date_from, self.date_to)
        self.date_from, self.date_to = date_from, date_to
        self._ensure_browser()
        if self.request_delay > 0:
            time.sleep(self.request_delay)
        search_url = f"{self.BASE_URL}{self.SEARCH_PATH}"
        try:
            page = self._open_search_page(search_url)
        finally:
            self.date_from, self.date_to = saved
        try:
            if self._has_no_hits(page):
                return 0
            hits = self._hit_count(page)
            if hits is None:
                raise RuntimeError(f"No hit counter (#searchhits) on {search_url}")
            return hits
        finally:
            page.close()

    @staticmethod
    def _hit_count(page) -> int | None:
        """Total hits the portal reports (``#searchhits``: "165 Treffer")."""
        hits = page.locator("#searchhits")
        if hits.count() == 0:
            return None
        match = re.match(r"\s*([\d.]+)\s+Treffer", hits.inner_text())
        return int(match.group(1).replace(".", "")) if match else None

    def _open_search_results(self, page, search_url: str) -> None:
        """Load the search page, fill the date range and submit it.

        Returns once the results list (or the no-results marker) rendered.
        Raises Playwright errors on timeouts; the caller retries.
        """
        page.goto(search_url, timeout=30000)
        page.wait_for_load_state("networkidle", timeout=30000)

        # Click "Erweiterte Suche" to reveal date fields
        ext_search = page.locator("span.extended-search__label")
        ext_search.wait_for(timeout=30000)
        ext_search.click()
        page.wait_for_selector(
            "#DatumInputFrom, .extended-search-datefield__input",
            timeout=30000,
        )

        # Fill date fields
        if self.date_from:
            page.locator("#DatumInputFrom").fill(
                self._iso_to_german_date(self.date_from)
            )
        if self.date_to:
            page.locator("#DatumInputTo").fill(self._iso_to_german_date(self.date_to))

        # Submit the search
        submit_btn = page.locator(
            'button[type="submit"], input[type="submit"], '
            'button:has-text("Suchen"), .search-form__button'
        ).first
        submit_btn.click()
        results_selector = f"{self.WAIT_SELECTOR}, {self.NO_HITS_SELECTOR}"
        page.wait_for_selector(results_selector, timeout=self.SPA_TIMEOUT)
        if self._has_no_hits(page):
            logger.info("Juris search on %s matched no documents", search_url)
            return
        self._select_decision_category(page, results_selector)

    def _has_no_hits(self, page) -> bool:
        return page.locator(self.NO_HITS_SELECTOR).count() > 0

    def _select_decision_category(self, page, results_selector: str) -> None:
        """Restrict the rendered result list to court decisions.

        Clicking the sidebar category re-runs the search with
        ``filters: {CATEGORY: ["Rechtsprechung"]}`` and keeps the date
        filter; SPA pagination stays within it. If the portal has no such
        category, all hits stay listed (non-decisions are dropped later
        because they have no court).
        """
        category_id = f"categories_select_{self.DECISION_CATEGORY}"
        link = page.locator(f"#{category_id}")
        if link.count() == 0:
            logger.warning(
                "Juris category %r not found on %s — listing all categories",
                self.DECISION_CATEGORY,
                self.BASE_URL,
            )
            return
        with page.expect_response(
            lambda r: "/recherche3/search" in r.url, timeout=self.SPA_TIMEOUT
        ):
            link.click()
        page.locator(f"#{category_id}.bscategories__link--selected").wait_for(
            timeout=self.SPA_TIMEOUT
        )
        page.wait_for_load_state("networkidle", timeout=self.SPA_TIMEOUT)
        page.wait_for_selector(results_selector, timeout=self.SPA_TIMEOUT)

    @staticmethod
    def _extract_dates_from_listing(html: str) -> list[str]:
        """Extract dates from search result listing.

        Dates appear in ``div.result-list__title-entry--leading`` elements
        as DD.MM.YYYY, sorted newest-first.  Returns ISO dates (YYYY-MM-DD).
        """
        raw = re.findall(
            r"result-list__title-entry--leading[^>]*>\s*(\d{2}\.\d{2}\.\d{4})", html
        )
        iso: list[str] = []
        for d in raw:
            parts = d.split(".")
            if len(parts) == 3:
                iso.append(f"{parts[2]}-{parts[1]}-{parts[0]}")
        return iso

    def _get_case_ids_from_page(self, url: str) -> list[str]:
        """Render search page and extract doc IDs."""
        html = self._get_page_html(
            url, wait_selector=self.WAIT_SELECTOR, timeout=self.SPA_TIMEOUT
        )
        ids = list(set(re.findall(r"/document/([A-Z0-9]+)/", html)))
        return ids

    def _get_ids_and_dates_from_page(self, url: str) -> tuple[list[str], list[str]]:
        """Render search page and extract doc IDs and dates."""
        html = self._get_page_html(
            url, wait_selector=self.WAIT_SELECTOR, timeout=self.SPA_TIMEOUT
        )
        ids = list(set(re.findall(r"/document/([A-Z0-9]+)/", html)))
        dates = self._extract_dates_from_listing(html)
        return ids, dates

    def _case_detail_url(self, doc_id: str) -> str:
        """Build URL for a specific case document."""
        return f"{self.BASE_URL}/document/{doc_id}"

    @staticmethod
    def _parse_german_date(date_str: str) -> str:
        """Parse DD.MM.YYYY -> YYYY-MM-DD."""
        try:
            dt = datetime.strptime(date_str.strip(), "%d.%m.%Y")
            return dt.strftime("%Y-%m-%d")
        except ValueError:
            return date_str

    def _parse_info_table(self, tree) -> dict:
        """Extract metadata from info table.

        Handles both old (<td class="TD30">) and new (<th class="TD30">)
        markup patterns used by eJustiz portals.
        """
        info: dict = {}

        # Try TD30/TD70 pattern (matches both <td> and <th>)
        for label, field in _INFO_LABELS.items():
            for elem in tree.xpath(
                f'//*[contains(@class, "TD30")]/strong[text()="{label}:"]'
            ):
                td_parent = elem.getparent()
                if td_parent is not None:
                    tr = td_parent.getparent()
                    if tr is not None:
                        for text in tr.xpath('.//*[contains(@class, "TD70")]//text()'):
                            text = text.strip()
                            if text:
                                info[field] = text
                                break

        # Fallback: try div-based layout
        if "court_name" not in info:
            for label, field in _INFO_LABELS.items():
                for elem in tree.xpath(
                    f'//div[contains(@class, "fieldLabel") and '
                    f'contains(text(), "{label}")]'
                ):
                    sibling = elem.getnext()
                    if sibling is not None:
                        text = sibling.text_content().strip()
                        if text:
                            info[field] = text

        # Convert date
        if "date" in info:
            info["date"] = self._parse_german_date(info["date"])

        return info

    @staticmethod
    def _sanitize_content(root) -> None:
        """Remove Juris-specific UI artifacts from *root* element in-place."""
        # 1. Remove permalink section: <h3 class="unsichtbar">Permalink</h3>
        #    and <div id="permalink" ...> (entire elements)
        for el in root.xpath('//h3[contains(@class, "unsichtbar")]'):
            if "Permalink" in (el.text_content() or ""):
                el.getparent().remove(el)
        for el in root.xpath('//*[@id="permalink"]'):
            el.getparent().remove(el)

        # 2. Remove <img> tags with /jportal/ src (broken portal icons)
        for img in root.xpath('//img[contains(@src, "/jportal/")]'):
            parent = img.getparent()
            if parent is not None:
                # Preserve tail text
                if img.tail:
                    prev = img.getprevious()
                    if prev is not None:
                        prev.tail = (prev.tail or "") + img.tail
                    else:
                        parent.text = (parent.text or "") + img.tail
                parent.remove(img)

        # 3. Remove all data-juris-* attributes
        for el in root.iter():
            to_remove = [a for a in el.attrib if a.startswith("data-juris-")]
            for a in to_remove:
                del el.attrib[a]

        # 4. Remove HTML comments (hlIgnoreOn/Off, emptyTag, etc.)
        for comment in root.xpath("//comment()"):
            parent = comment.getparent()
            if parent is not None:
                if comment.tail:
                    prev = comment.getprevious()
                    if prev is not None:
                        prev.tail = (prev.tail or "") + comment.tail
                    else:
                        parent.text = (parent.text or "") + comment.tail
                parent.remove(comment)

        # 5. Remove <span class="unsichtbar"> elements (hidden labels like "Randnummer")
        for span in root.xpath('//span[contains(@class, "unsichtbar")]'):
            parent = span.getparent()
            if parent is not None:
                if span.tail:
                    prev = span.getprevious()
                    if prev is not None:
                        prev.tail = (prev.tail or "") + span.tail
                    else:
                        parent.text = (parent.text or "") + span.tail
                parent.remove(span)

        # 6. Convert <a class="doclink"> to <span> (dead links without JS)
        for link in root.xpath('//a[contains(@class, "doclink")]'):
            span = lxml.html.HtmlElement()
            span.tag = "span"
            span.text = link.text
            span.tail = link.tail
            for child in link:
                span.append(child)
            parent = link.getparent()
            if parent is not None:
                parent.replace(link, span)

        # 7. Remove href from remaining <a> tags
        for link in CSSSelector("a")(root):
            if "href" in link.attrib:
                del link.attrib["href"]

    def _extract_content(self, tree) -> str:
        """Extract decision text HTML from case page."""
        for selector in [".docLayoutText", ".documentText", ".content"]:
            matches = CSSSelector(selector)(tree)
            if matches:
                content_tree = matches[0]
                self._sanitize_content(content_tree)
                return lxml.html.tostring(content_tree, pretty_print=True).decode(
                    "utf-8"
                )

        # Fallback: return body
        body = tree.xpath("//body")
        if body:
            self._sanitize_content(body[0])
            return lxml.html.tostring(body[0]).decode("utf-8")

        return ""

    def _parse_case_detail(self, url: str) -> dict | None:
        """Fetch and parse a single case detail page."""
        tree = self._get_page_tree(
            url, wait_selector=self.WAIT_SELECTOR, timeout=self.SPA_TIMEOUT
        )

        info = self._parse_info_table(tree)
        content = self._extract_content(tree)

        if not info.get("court_name") or not content or len(content) < 10:
            return None

        case: dict = {
            "court_name": info.get("court_name", ""),
            "file_number": info.get("file_number", ""),
            "date": info.get("date", ""),
            "content": content,
            "source_url": url,
        }

        if info.get("type"):
            case["type"] = info["type"]
        if info.get("ecli"):
            case["ecli"] = info["ecli"]

        return case

    def _get_case(self, doc_id: str) -> dict | None:
        """Get a parsed case dict, using cache if available."""
        if self.cache_dir:
            cache_path = os.path.join(self.cache_dir, f"{doc_id}.json")
            if os.path.exists(cache_path):
                with open(cache_path, encoding="utf-8") as f:
                    return json.load(f)

        detail_url = self._case_detail_url(doc_id)
        case = self._parse_case_detail(detail_url)

        if case is not None and self.cache_dir:
            cache_path = os.path.join(self.cache_dir, f"{doc_id}.json")
            with open(cache_path, "w", encoding="utf-8") as f:
                json.dump(case, f, ensure_ascii=False)

        return case

    def iter_cases(self):
        """Yield parsed cases one at a time (streaming).

        When ``date_from`` or ``date_to`` are set the extended search form
        is submitted via Playwright on page 1.  If the form submission
        fails, a ``RuntimeError`` is raised instead of silently falling
        back to an unfiltered search.

        Subsequent pages use direct URL pagination.  Because pagination
        loses the server-side date filter, dates are extracted from the
        listing and used for **early-stop**: once all dates on a page are
        before ``date_from``, pagination stops.  Individual cases are also
        filtered client-side before fetching details.

        When ``cache_dir`` is set, parsed case dicts are persisted to disk
        so interrupted runs can resume.
        """
        self._search_submitted = False
        yielded = 0
        known = 0

        try:
            if self.date_from or self.date_to:
                # SPA-internal pagination with date filter
                pages = self._submit_search_with_dates()
            else:
                # URL-based per-page pagination (no date filter)
                pages = self._paginate_url_based()

            for page_num, (ids, page_dates) in enumerate(pages, 1):
                if not ids:
                    continue

                logger.info("Page %d: found %d doc IDs", page_num, len(ids))

                # Early-stop: all dates on page before date_from
                if self.date_from and page_dates:
                    newest_on_page = max(page_dates)
                    if newest_on_page < self.date_from:
                        logger.info(
                            "Early stop at page %d (newest %s < date_from %s)",
                            page_num,
                            newest_on_page,
                            self.date_from,
                        )
                        break

                for doc_id in ids:
                    if self.delivered.is_known(self._case_detail_url(doc_id)):
                        known += 1
                        continue
                    try:
                        case = self._get_case(doc_id)
                    except Exception as exc:
                        logger.warning("Failed to parse case %s: %s", doc_id, exc)
                        continue

                    if case is None:
                        continue
                    if not self._is_within_date_range(case.get("date", "")):
                        continue

                    yield case
                    yielded += 1

                    if self.limit and yielded >= self.limit:
                        return
        finally:
            if known:
                logger.info("Skipped %d document(s) already in OLDP", known)
            self.close()

    def get_cases(self) -> list[dict]:
        """Materialise :meth:`iter_cases` as a list. Prefer streaming."""
        return list(self.iter_cases())

    def _paginate_url_based(self):
        """Yield ``(ids, page_dates)`` via URL-based pagination (no date filter)."""
        page = 1
        empty_pages = 0
        while True:
            url = self._search_url(page)
            try:
                ids, page_dates = self._get_ids_and_dates_from_page(url)
            except Exception as exc:
                logger.warning("Failed to search page %d: %s", page, exc)
                break
            if not ids:
                empty_pages += 1
                if empty_pages >= 2:
                    break
                page += 1
                continue
            empty_pages = 0
            yield ids, page_dates
            page += 1

    # ------------------------------------------------------------------
    # Targeted citation-based lookup (LookupMixin)
    # ------------------------------------------------------------------

    @staticmethod
    def _normalise_az(az: str) -> str:
        return normalise_file_number(az)

    def _parse_listing_entries(self, html: str) -> list[dict]:
        """Extract ``{doc_id, date, court, file_number, type}`` per result.

        The juris SPA renders each hit as::

            <li class="result-list__entry"...>
              <a class="entry-link" href=".../document/<ID>/...">
                ...
                <div class="result-list__title">
                  <div class="...title-entry--leading">DD.MM.YYYY</div>
                  <div class="result-list__title-entry">Court</div>
                  <div class="result-list__title-entry">AZ</div>
                </div>
                <div class="result-list__sub-title">
                  <div class="...sub-title-entry--leading">Type</div>

        Bundle version ``V08_30_00`` (verified prod 2026-06-06, all 10
        state portals share the markup). We parse via lxml so it's
        resilient to whitespace, attribute order, and stray children.
        """
        try:
            tree = lxml.html.fromstring(html)
        except Exception:
            return []

        entries: list[dict] = []
        for li in tree.xpath('//li[contains(@class, "result-list__entry")]'):
            href_links = li.xpath('.//a[contains(@class, "entry-link")]/@href')
            if not href_links:
                continue
            m = re.search(r"/document/([A-Z0-9]+)", href_links[0])
            if not m:
                continue
            doc_id = m.group(1)

            def _text(xpath_query: str, root=li) -> str:
                hits = root.xpath(xpath_query)
                return hits[0].strip() if hits else ""

            german_date = _text(
                './/div[contains(@class, "title-entry--leading")]/text()'
            )
            iso_date = self._parse_german_date(german_date) if german_date else ""
            title_entries = li.xpath(
                './/div[contains(@class, "result-list__title-entry") '
                'and not(contains(@class, "leading"))]/text()'
            )
            court = title_entries[0].strip() if title_entries else ""
            az = title_entries[1].strip() if len(title_entries) > 1 else ""
            decision_type = _text(
                './/div[contains(@class, "sub-title-entry--leading")]/text()'
            )

            entries.append(
                {
                    "doc_id": doc_id,
                    "date": iso_date,
                    "court_name": court,
                    "file_number": az,
                    "type": decision_type,
                }
            )
        return entries

    def lookup_search(
        self,
        file_number: str | None = None,
        ecli: str | None = None,
        court_hint: str | None = None,
        date: str | None = None,
        limit: int = 10,
    ) -> list[dict]:
        """Look up a juris-portal decision by Aktenzeichen.

        The portal's basic search box accepts a free-text ``query``
        parameter that matches against the AZ. We render one page and
        filter candidates client-side to exact AZ matches so the agent
        gets a precise (typically one-hit) result list.

        ``ecli`` is not exposed by the SPA's basic search and silently
        ignored; calls without ``file_number`` raise ``ValueError`` so
        the agent doesn't misread an empty result.
        """
        if not file_number:
            raise ValueError("juris lookup requires file_number (ecli not supported)")

        from urllib.parse import quote_plus

        query = quote_plus(file_number)
        url = (
            f"{self.BASE_URL}/js_peid/Suchportlet1/media-type/html"
            f"?formhaschangedvalue=yes&eventSubmit_doSearch=suchen"
            f"&action=portlets.jw.MainAction&deletemask=no&wt_form=1"
            f"&form=bsstdFastSearch&desc=all&query={query}&standardsuche=suchen"
        )

        html = self._get_page_html(
            url, wait_selector=self.WAIT_SELECTOR, timeout=self.SPA_TIMEOUT
        )

        # The juris SPA auto-navigates straight to the document when the
        # search resolves to a unique hit instead of rendering a results
        # list (verified live 2026-06-06: ``query=5 T 16/26`` lands on
        # the canonical document page directly). Detect this via the
        # ``<link rel="canonical" href=".../document/<ID>">`` header and
        # synthesise a single candidate so the agent can proceed to
        # fetch without an extra round-trip.
        canonical = re.search(
            r'<link[^>]+rel="canonical"[^>]+href="[^"]*?/document/([A-Z0-9]+)"',
            html,
        )
        if canonical:
            doc_id = canonical.group(1)
            return [
                {
                    "doc_id": doc_id,
                    # The detail page carries court/date in its info
                    # table; populate via the existing parser to keep
                    # the candidate shape consistent across providers.
                    **self._summary_from_detail_html(html, doc_id, file_number),
                }
            ]

        norm_target = self._normalise_az(file_number)
        candidates: list[dict] = []
        for entry in self._parse_listing_entries(html):
            if self._normalise_az(entry["file_number"]) != norm_target:
                continue
            candidates.append(
                {
                    "doc_id": entry["doc_id"],
                    "court_name": entry["court_name"],
                    "file_number": entry["file_number"],
                    "date": entry["date"],
                    "ecli": "",
                    "type": entry["type"],
                    "snippet": (
                        f"{entry['court_name']}, {entry['date']} — "
                        f"{entry['file_number']} ({entry['type']})"
                    )[:200],
                }
            )
            if len(candidates) >= limit:
                break
        return candidates

    def _summary_from_detail_html(
        self, html: str, doc_id: str, fallback_file_number: str
    ) -> dict:
        """Extract candidate-shaped summary fields from a juris detail page.

        Used when :meth:`lookup_search` lands directly on a document
        page (single-hit navigation). Reuses :meth:`_parse_info_table`
        and falls back to the user-supplied ``file_number`` when the
        info table is missing the AZ field.
        """
        try:
            tree = lxml.html.fromstring(html)
        except Exception:
            return {
                "court_name": "",
                "file_number": fallback_file_number,
                "date": "",
                "ecli": "",
                "type": "",
                "snippet": "",
            }
        info = self._parse_info_table(tree)
        return {
            "court_name": info.get("court_name", ""),
            "file_number": info.get("file_number", "") or fallback_file_number,
            "date": info.get("date", ""),
            "ecli": info.get("ecli", ""),
            "type": info.get("type", ""),
            "snippet": (
                f"{info.get('court_name', '')}, "
                f"{info.get('date', '')} — "
                f"{info.get('file_number', '')}"
            )[:200],
        }

    def lookup_source_url(self, doc_id: str) -> str | None:
        return self._case_detail_url(doc_id)

    def lookup_fetch(self, doc_id: str) -> dict | None:
        """Fetch a full juris decision by SPA document id.

        Reuses :meth:`_parse_case_detail` (the same path the streaming
        flow uses) so the case dict shape is identical to ``iter_cases``
        output.
        """
        try:
            return self._parse_case_detail(self._case_detail_url(doc_id))
        finally:
            # Same cleanup contract as lookup_search — let the CLI close
            # the provider explicitly via ``with`` / ``close()``.
            pass


# --- Per-state subclasses (thin — just BASE_URL override) ---


class BbBeCaseProvider(JurisCaseProvider):
    """Berlin-Brandenburg (gesetze.berlin.de)."""

    BASE_URL = "https://gesetze.berlin.de/bsbe"
    SOURCE = {
        "name": "Landesrecht Berlin-Brandenburg",
        "homepage": "https://gesetze.berlin.de",
    }
    LOOKUP_STATE_IDS = (5, 6)  # Berlin + Brandenburg


class HhCaseProvider(JurisCaseProvider):
    """Hamburg (landesrecht-hamburg.de).

    The Hamburg portal renders the post-submit result list noticeably
    slower than the other 9 juris-* states (observed in prod
    2026-05-18 05:30:34 UTC: a 30s ``wait_for_selector`` timed out
    while ``juris-bb`` had completed the same step 30 minutes earlier
    without issue). Same JS bundle version (``V08_30_00``) as the other
    states — investigation showed the bundle and selectors are
    identical, so the difference is portal-side render latency, not a
    DOM diff. Bump ``SPA_TIMEOUT`` to 60s here only, matching the
    "SH/BW are slow" pattern noted in CLAUDE.md. The defensive
    ``try/except`` in :meth:`_submit_search_with_dates` catches the
    residual case where 60s is still not enough.
    """

    BASE_URL = "https://www.landesrecht-hamburg.de/bsha"
    SOURCE = {
        "name": "Landesrecht Hamburg",
        "homepage": "https://www.landesrecht-hamburg.de",
    }
    LOOKUP_STATE_IDS = (8,)
    # 4x the base timeout — Hamburg portal renders slowly under load.
    SPA_TIMEOUT = 60000


class MvCaseProvider(JurisCaseProvider):
    """Mecklenburg-Vorpommern (landesrecht-mv.de)."""

    BASE_URL = "https://www.landesrecht-mv.de/bsmv"
    SOURCE = {
        "name": "Landesrecht Mecklenburg-Vorpommern",
        "homepage": "https://www.landesrecht-mv.de",
    }
    LOOKUP_STATE_IDS = (10,)


class RlpCaseProvider(JurisCaseProvider):
    """Rhineland-Palatinate (landesrecht.rlp.de)."""

    BASE_URL = "https://www.landesrecht.rlp.de/bsrp"
    SOURCE = {
        "name": "Landesrecht Rheinland-Pfalz",
        "homepage": "https://www.landesrecht.rlp.de",
    }
    LOOKUP_STATE_IDS = (13,)


class SaCaseProvider(JurisCaseProvider):
    """Saxony-Anhalt (landesrecht.sachsen-anhalt.de)."""

    BASE_URL = "https://www.landesrecht.sachsen-anhalt.de/bsst"
    SOURCE = {
        "name": "Landesrecht Sachsen-Anhalt",
        "homepage": "https://www.landesrecht.sachsen-anhalt.de",
    }
    LOOKUP_STATE_IDS = (16,)


class ShCaseProvider(JurisCaseProvider):
    """Schleswig-Holstein (gesetze-rechtsprechung.sh.juris.de)."""

    BASE_URL = "https://www.gesetze-rechtsprechung.sh.juris.de/bssh"
    SOURCE = {
        "name": "Landesrecht Schleswig-Holstein",
        "homepage": "https://www.gesetze-rechtsprechung.sh.juris.de",
    }
    LOOKUP_STATE_IDS = (17,)


class BwCaseProvider(JurisCaseProvider):
    """Baden-Württemberg (landesrecht-bw.de)."""

    BASE_URL = "https://www.landesrecht-bw.de/bsbw"
    SOURCE = {
        "name": "Landesrecht Baden-Württemberg",
        "homepage": "https://www.landesrecht-bw.de",
    }
    LOOKUP_STATE_IDS = (3,)


class SlCaseProvider(JurisCaseProvider):
    """Saarland (recht.saarland.de)."""

    BASE_URL = "https://recht.saarland.de/bssl"
    SOURCE = {"name": "Landesrecht Saarland", "homepage": "https://recht.saarland.de"}
    LOOKUP_STATE_IDS = (14,)


class HeCaseProvider(JurisCaseProvider):
    """Hessen (lareda.hessenrecht.hessen.de)."""

    BASE_URL = "https://www.lareda.hessenrecht.hessen.de/bshe"
    SOURCE = {
        "name": "Landesrecht Hessen",
        "homepage": "https://www.lareda.hessenrecht.hessen.de",
    }
    LOOKUP_STATE_IDS = (9,)
    # Hessen's decision category is "LaReDa" (Landesrechtsprechungsdatenbank).
    DECISION_CATEGORY = "LaReDa"


class ThCaseProvider(JurisCaseProvider):
    """Thüringen (landesrecht.thueringen.de)."""

    BASE_URL = "https://landesrecht.thueringen.de/bsth"
    SOURCE = {
        "name": "Landesrecht Thüringen",
        "homepage": "https://landesrecht.thueringen.de",
    }
    LOOKUP_STATE_IDS = (18,)
