"""Coverage counts (``count_cases``) for the Bremen and Sachsen providers."""

import pytest
import requests

from oldp_ingestor.providers.de.hb import HB_PAGE_SIZE, BremenCaseProvider
from oldp_ingestor.providers.de.sn import SnCaseProvider
from oldp_ingestor.providers.de.sn_ovg import SnOvgCaseProvider
from oldp_ingestor.providers.de.sn_verfgh import SnVerfghCaseProvider


class FakeResp:
    status_code = 200

    def __init__(self, text):
        self.text = text

    def raise_for_status(self):
        pass


# ===================================================================
# --- hb (Bremen) ---
# ===================================================================


def _hb_listing(dates):
    rows = "".join(
        f'<tr class="search-result" data-date="{d}"><td>x</td><td>y</td></tr>'
        for d in dates
    )
    return f"<html><body><table>{rows}</table></body></html>"


def test_hb_count_cases_filters_listing_dates(monkeypatch):
    # Page 1 full (100 rows), page 2 short -> pagination stops.
    page1 = ["2024-06-01"] * 60 + ["2023-12-31"] * 40
    page2 = ["2024-01-01", "2024-12-31", "2025-01-01"]
    urls = []

    def mock_request(self, method, url, **kwargs):
        urls.append(url)
        skip = int(url.rsplit("skip=", 1)[1])
        return FakeResp(_hb_listing(page1 if skip == 0 else page2))

    monkeypatch.setattr(BremenCaseProvider, "_request_with_retry", mock_request)
    monkeypatch.setattr(
        BremenCaseProvider,
        "_extract_text_from_pdf",
        lambda self, url: pytest.fail("count_cases must not fetch PDFs"),
    )

    provider = BremenCaseProvider(court="olg", request_delay=0)
    assert provider.count_cases("2024-01-01", "2024-12-31") == 62
    assert len(urls) == 2
    assert urls[1].endswith(f"skip={HB_PAGE_SIZE}")

    # Open-ended ranges reuse the cached listing (no further requests).
    assert provider.count_cases(None, None) == 103
    assert provider.count_cases("2025-01-01", None) == 1
    assert provider.count_cases(None, "2023-12-31") == 40
    assert len(urls) == 2


def test_hb_count_cases_all_courts(monkeypatch):
    hosts = []

    def mock_request(self, method, url, **kwargs):
        hosts.append(url.split("/")[2])
        return FakeResp(_hb_listing(["2024-03-01", "2024-04-01"]))

    monkeypatch.setattr(BremenCaseProvider, "_request_with_retry", mock_request)
    provider = BremenCaseProvider(request_delay=0)
    assert provider.count_cases("2024-01-01", "2024-12-31") == 10
    assert len(set(hosts)) == 5


def test_hb_count_cases_propagates_errors(monkeypatch):
    def mock_request(self, method, url, **kwargs):
        raise requests.RequestException("403")

    monkeypatch.setattr(BremenCaseProvider, "_request_with_retry", mock_request)
    with pytest.raises(requests.RequestException):
        BremenCaseProvider(court="olg", request_delay=0).count_cases(None, None)


def test_hb_coverage_metadata():
    assert BremenCaseProvider.supports_count()
    assert BremenCaseProvider.coverage_court_filter() == {
        "slugs": ["olghb", "ovghb", "vg-bremen", "laghb", "stghhb"]
    }
    assert BremenCaseProvider.COVERAGE_NOTE


# ===================================================================
# --- sn-ovg / sn-verfgh (answers.php) ---
# ===================================================================

_OVG_RESULTS = """\
<p>Es wurden 3 Eintr&auml;ge gefunden!</p>
<table id="tEntschList">
<tr><td><b>1.</b></td><td><h4>3 B 36/26, Beschluss vom 01.10.2026 (Waffenrecht)</h4>
<p><a href="./documents/26B36.B01.pdf">Text</a></p></td></tr>
<tr><td><b>2.</b></td><td><h4>4 B 203/26, Beschluss vom 22.09.2026 (Gewerberecht)</h4>
<p><a href="./documents/26B203.B01.pdf">Text</a></p></td></tr>
<tr><td><b>3.</b></td><td><h4>4 A 1/25, Urteil vom 5.8.2026</h4><p>kein Text</p></td></tr>
</table>"""

_VERFGH_RESULTS = """\
<p>Es wurden 2 Eintr&auml;ge gefunden!</p>
<table id="tEntschList">
<tr><td><h4>SächsVerfGH, Beschluss vom 15. Januar 2024 - Vf. 18-IV-23</h4>
<p><a href="./documents/1.pdf">Text</a></p></td></tr>
<tr><td><h4>SächsVerfGH, Urteil vom 3. März 2024 - Vf. 2-II-23</h4></td></tr>
</table>"""

_NO_RESULTS = "<h2>Ergebnisse</h2><p>Es wurden keine Eintr&auml;ge gefunden!</p>"


def _mock_answers(monkeypatch, cls, text, posts):
    def mock_request(self, method, url, **kwargs):
        posts.append(kwargs.get("data"))
        return FakeResp(text)

    monkeypatch.setattr(cls, "_request_with_retry", mock_request)


def test_sn_ovg_count_cases(monkeypatch):
    posts = []
    _mock_answers(monkeypatch, SnOvgCaseProvider, _OVG_RESULTS, posts)
    provider = SnOvgCaseProvider(date_from="2000-01-01", request_delay=0)

    # Rows without a PDF count too.
    assert provider.count_cases("2026-01-01", "2026-12-31") == 3
    assert posts[-1]["datumvon"] == "2026-01-01"
    assert posts[-1]["datumbis"] == "2026-12-31"

    assert provider.count_cases(None, None) == 3
    assert posts[-1]["datumvon"] == ""
    assert posts[-1]["datumbis"] == ""


def test_sn_ovg_count_cases_empty_and_unexpected(monkeypatch):
    posts = []
    _mock_answers(monkeypatch, SnOvgCaseProvider, _NO_RESULTS, posts)
    assert SnOvgCaseProvider(request_delay=0).count_cases(None, None) == 0

    _mock_answers(monkeypatch, SnOvgCaseProvider, "<html>Wartung</html>", posts)
    with pytest.raises(ValueError):
        SnOvgCaseProvider(request_delay=0).count_cases(None, None)


def test_sn_verfgh_count_cases(monkeypatch):
    posts = []
    _mock_answers(monkeypatch, SnVerfghCaseProvider, _VERFGH_RESULTS, posts)
    provider = SnVerfghCaseProvider(request_delay=0)

    assert provider.count_cases("2024-01-01", "2024-12-31") == 2
    assert posts[-1]["datumvon"] == "2024-01-01"
    assert posts[-1]["datumbis"] == "2024-12-31"

    provider.count_cases(None, "2024-12-31")
    assert posts[-1]["datumvon"] == "1990-01-01"
    assert posts[-1]["datumbis"] == "2024-12-31"


def test_sn_verfgh_count_cases_empty_and_unexpected(monkeypatch):
    posts = []
    _mock_answers(monkeypatch, SnVerfghCaseProvider, _NO_RESULTS, posts)
    assert SnVerfghCaseProvider(request_delay=0).count_cases(None, None) == 0

    _mock_answers(monkeypatch, SnVerfghCaseProvider, "<html>Wartung</html>", posts)
    with pytest.raises(ValueError):
        SnVerfghCaseProvider(request_delay=0).count_cases(None, None)


def test_sn_answers_coverage_metadata():
    assert SnOvgCaseProvider.supports_count()
    assert SnVerfghCaseProvider.supports_count()
    assert SnOvgCaseProvider.coverage_court_filter() == {"slugs": ["ovgsn"]}
    assert SnVerfghCaseProvider.coverage_court_filter() == {"slugs": ["verfgsn"]}


# ===================================================================
# --- sn (ESAMOSplus, Playwright) ---
# ===================================================================


def _sn_table(rows):
    trs = "".join(
        f"""<tr>
        <td><input type="submit" id="DV13_Table_ctl0{i}_RowHeader0_C1" value=" "/></td>
        <td><input type="submit" id="DV13_Table_ctl0{i}_DV13_Table_Col0_C1"
            value="{date}"/></td>
        <td><input type="submit" id="DV13_Table_ctl0{i}_DV13_Table_Col1_C1"
            value="{i} U {i}/24"/></td>
        <td><input type="submit" id="DV13_Table_ctl0{i}_DV13_Table_Col2_C1"
            value="Oberlandesgericht Dresden"/></td>
        <td><input type="submit" id="DV13_Table_ctl0{i}_DV13_Table_Col3_C1"
            name="DV13_Table$ctl0{i}$Col3" value="doc"/></td>
        </tr>"""
        for i, date in enumerate(rows)
    )
    return f'<html><body><table id="DV13_Table">{trs}</table></body></html>'


class FakeSnPage:
    """Result pages served one after another; "Vorwärts" until the last."""

    def __init__(self, pages):
        self.pages = pages
        self.index = 0
        self.filled = {}
        self.selected = {}
        self.closed = False

    def goto(self, url, timeout=30000):
        pass

    def wait_for_selector(self, sel, timeout=30000):
        pass

    def wait_for_load_state(self, state, timeout=30000):
        pass

    def fill(self, sel, val):
        self.filled[sel] = val

    def select_option(self, sel, val):
        self.selected[sel] = val

    def click(self, sel):
        pass

    def query_selector(self, sel):
        if "DV13_Table" in sel:
            return True
        if "Vorwärts" in sel and self.index < len(self.pages) - 1:
            page = self

            class NextButton:
                def click(self):
                    page.index += 1

            return NextButton()
        return None

    def content(self):
        return self.pages[self.index]

    def expect_download(self, timeout=30000):
        pytest.fail("count_cases must not download PDFs")

    def close(self):
        self.closed = True


def _sn_provider(monkeypatch, fake_page, **kwargs):
    class FakeContext:
        def new_page(self):
            return fake_page

    provider = SnCaseProvider(request_delay=0, **kwargs)
    provider._context = FakeContext()
    monkeypatch.setattr(SnCaseProvider, "_ensure_browser", lambda self: None)
    closed = []
    monkeypatch.setattr(SnCaseProvider, "close", lambda self: closed.append(True))
    return provider, closed


def test_sn_count_cases_pages_through_results(monkeypatch):
    fake_page = FakeSnPage(
        [
            _sn_table(["02.01.2024"] * 6),
            _sn_table(["03.03.2024"] * 6),
            _sn_table(["30.12.2024"] * 2),
        ]
    )
    provider, closed = _sn_provider(
        monkeypatch, fake_page, court="Oberlandesgericht Dresden"
    )

    assert provider.count_cases("2024-01-01", "2024-12-31") == 14
    assert fake_page.filled == {"#DV1_C34": "01.01.2024", "#DV1_C35": "31.12.2024"}
    assert fake_page.selected == {"#DV1_C39": "1012"}
    assert fake_page.closed and closed


def test_sn_count_cases_open_range_and_empty(monkeypatch):
    fake_page = FakeSnPage(["<html><body><table id='DV13_Table'></table></body>"])
    provider, _closed = _sn_provider(monkeypatch, fake_page)

    assert provider.count_cases(None, None) == 0
    assert fake_page.filled == {}


def test_sn_count_cases_ignores_rows_outside_range(monkeypatch):
    """An empty search leaves the "latest decisions" table on the page."""
    fake_page = FakeSnPage([_sn_table(["02.12.2026", "01.12.2026"])])
    provider, _closed = _sn_provider(monkeypatch, fake_page)

    assert provider.count_cases("1995-01-01", "1995-01-31") == 0
    assert provider.count_cases("2026-12-02", None) == 1


def test_sn_count_cases_propagates_errors(monkeypatch):
    class BrokenPage(FakeSnPage):
        def goto(self, url, timeout=30000):
            raise TimeoutError("portal down")

    fake_page = BrokenPage([])
    provider, closed = _sn_provider(monkeypatch, fake_page)
    with pytest.raises(TimeoutError):
        provider.count_cases(None, None)
    assert fake_page.closed and closed


def test_sn_coverage_metadata():
    assert SnCaseProvider.supports_count()
    slugs = SnCaseProvider.coverage_court_filter()["slugs"]
    assert "olgdres" in slugs
    assert "ovgsn" not in slugs and "verfgsn" not in slugs
