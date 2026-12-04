"""Tests for ``count_cases`` of the RII (federal) and BY (Bayern) providers."""

from urllib.parse import parse_qs, urlparse

import pytest

from oldp_ingestor.providers.de import rii
from oldp_ingestor.providers.de.by import ByCaseProvider
from oldp_ingestor.providers.de.rii import RiiCaseProvider


class FakeResponse:
    def __init__(self, text: str, url: str = ""):
        self.text = text
        self.url = url


def _rii_page(total: str) -> str:
    return (
        "<strong>Treffer </strong>0\n<strong>bis</strong> 24\n"
        f"<strong>von</strong> {total}\n<input type='image' />"
    )


RII_ZERO_PAGE = (
    "<div>&nbsp; 0 Treffer </div><p>Es wurden keine mit Ihrer Suchanfrage "
    "&uuml;bereinstimmenden Dokumente gefunden.</p>"
)


def _query(url: str) -> dict:
    return {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}


# --- RII ---


@pytest.mark.parametrize(
    "html, expected",
    [
        (_rii_page("5.742"), 5742),
        (_rii_page("490"), 490),
        (_rii_page("15.000"), 15000),
        (RII_ZERO_PAGE, 0),
    ],
)
def test_rii_parse_hit_count(html, expected):
    assert RiiCaseProvider._parse_hit_count(html) == expected


def test_rii_parse_hit_count_unknown_page_raises():
    with pytest.raises(ValueError):
        RiiCaseProvider._parse_hit_count("<html>Wartungsarbeiten</html>")


def test_rii_count_cases_passes_dates(monkeypatch):
    provider = RiiCaseProvider(request_delay=0)
    urls = []

    def fake_get(url, **kwargs):
        urls.append(url)
        return FakeResponse(_rii_page("1.234"))

    monkeypatch.setattr(provider, "_get", fake_get)
    assert provider.count_cases("2024-01-01", "2024-12-31") == 1234
    assert len(urls) == 1
    q = _query(urls[0])
    assert q["dateFrom"] == "01.01.2024"
    assert q["dateTo"] == "31.12.2024"
    assert q["currentNavigationPosition"] == "0"


def test_rii_count_cases_open_ended(monkeypatch):
    provider = RiiCaseProvider(request_delay=0)
    urls = []

    def fake_get(url, **kwargs):
        urls.append(url)
        return FakeResponse(RII_ZERO_PAGE)

    monkeypatch.setattr(provider, "_get", fake_get)
    assert provider.count_cases(None, "2000-12-31") == 0
    q = _query(urls[0])
    assert "dateFrom" not in q
    assert q["dateTo"] == "31.12.2000"


def test_rii_count_cases_does_not_touch_provider_dates(monkeypatch):
    provider = RiiCaseProvider(
        date_from="2020-01-01", date_to="2020-01-31", request_delay=0
    )
    monkeypatch.setattr(
        provider, "_get", lambda url, **kw: FakeResponse(_rii_page("7"))
    )
    provider.count_cases("2024-01-01", None)
    assert (provider.date_from, provider.date_to) == ("2020-01-01", "2020-01-31")
    assert "dateFrom=01.01.2020" in provider._build_search_url()


def test_rii_count_cases_bisects_capped_ranges(monkeypatch):
    """Ranges at the 15,000-hit display cap are split by date and summed."""
    provider = RiiCaseProvider(request_delay=0)
    calls = []

    def fake_get(url, **kwargs):
        q = _query(url)
        rng = (q.get("dateFrom"), q.get("dateTo"))
        calls.append(rng)
        totals = {
            ("01.01.2010", "31.12.2011"): "15.000",
            ("01.01.2010", "31.12.2010"): "9.000",
            ("01.01.2011", "31.12.2011"): "8.500",
        }
        return FakeResponse(_rii_page(totals[rng]))

    monkeypatch.setattr(provider, "_get", fake_get)
    assert provider.count_cases("2010-01-01", "2011-12-31") == 17500
    assert len(calls) == 3


def test_rii_count_cases_bisects_open_ended_range(monkeypatch):
    provider = RiiCaseProvider(request_delay=0)
    monkeypatch.setattr(rii, "RII_MIN_DATE", "2024-01-01")
    calls = []

    def fake_get(url, **kwargs):
        q = _query(url)
        calls.append(q)
        if "dateFrom" not in q:
            return FakeResponse(_rii_page("15.000"))
        return FakeResponse(_rii_page("100"))

    monkeypatch.setattr(provider, "_get", fake_get)
    assert provider.count_cases(None, "2024-01-10") == 200
    assert calls[1]["dateFrom"] == "01.01.2024"
    assert calls[1]["dateTo"] == "05.01.2024"
    assert calls[2]["dateFrom"] == "06.01.2024"
    assert calls[2]["dateTo"] == "10.01.2024"


def test_rii_count_cases_single_day_cap_returns_cap(monkeypatch):
    provider = RiiCaseProvider(request_delay=0)
    monkeypatch.setattr(
        provider, "_get", lambda url, **kw: FakeResponse(_rii_page("15.000"))
    )
    assert provider.count_cases("2024-05-05", "2024-05-05") == 15000


def test_rii_coverage_metadata():
    assert RiiCaseProvider.supports_count()
    assert RiiCaseProvider.coverage_court_filter() == {
        "court_types": ["BGH", "BFH", "BVerwG", "BAG", "BSG", "BPatG", "BVerfG"]
    }
    assert RiiCaseProvider.COVERAGE_NOTE


# --- BY ---


def _by_page(n: str) -> str:
    return (
        '<div id="hitlistHeader"><hr />'
        f'<p id="readable">{n} Treffer in {n} Gerichtsentscheidungen</p></div>'
        '<input name="__RequestVerificationToken" value="tok123" />'
    )


BY_ZERO_PAGE = "<p>Für diese Suche wurden leider keine Übereinstimmungen gefunden.</p>"


@pytest.mark.parametrize(
    "html, expected",
    [
        (_by_page("4146"), 4146),
        (_by_page("27.424"), 27424),
        (BY_ZERO_PAGE, 0),
    ],
)
def test_by_parse_hit_count(html, expected):
    assert ByCaseProvider._parse_hit_count(html) == expected


def test_by_parse_hit_count_unknown_page_raises():
    with pytest.raises(ValueError):
        ByCaseProvider._parse_hit_count("<html>Fehler</html>")


def _by_fake(provider, monkeypatch, result_page):
    calls = []

    def fake_get(url, **kwargs):
        calls.append(("GET", url, None))
        return FakeResponse(_by_page("27424"))

    def fake_post(url, **kwargs):
        calls.append(("POST", url, kwargs.get("data")))
        return FakeResponse(result_page)

    monkeypatch.setattr(provider, "_get", fake_get)
    monkeypatch.setattr(provider, "_post", fake_post)
    return calls


def test_by_count_cases_posts_dates(monkeypatch):
    provider = ByCaseProvider(request_delay=0)
    calls = _by_fake(provider, monkeypatch, _by_page("4146"))
    provider.session.cookies.set("ASP.NET_SessionId", "old")

    assert provider.count_cases("2024-01-01", "2024-12-31") == 4146
    assert not provider.session.cookies  # fresh search session
    assert calls[0][:2] == ("GET", "/Search/Filter/DOKTYP/rspr")
    method, url, data = calls[-1]
    assert (method, url) == ("POST", "/Search")
    assert data["SearchFields.DatumVon"] == "01.01.2024"
    assert data["SearchFields.DatumBis"] == "31.12.2024"
    assert data["__RequestVerificationToken"] == "tok123"


def test_by_count_cases_open_ended_from(monkeypatch):
    provider = ByCaseProvider(request_delay=0)
    calls = _by_fake(provider, monkeypatch, BY_ZERO_PAGE)
    assert provider.count_cases("2030-01-01", None) == 0
    data = calls[-1][2]
    assert data["SearchFields.DatumVon"] == "01.01.2030"
    assert data["SearchFields.DatumBis"] == ""


def test_by_count_cases_no_dates_uses_filter_page(monkeypatch):
    provider = ByCaseProvider(request_delay=0)
    calls = _by_fake(provider, monkeypatch, BY_ZERO_PAGE)
    assert provider.count_cases(None, None) == 27424
    assert [c[0] for c in calls] == ["GET"]


def test_by_count_cases_restores_provider_dates(monkeypatch):
    provider = ByCaseProvider(
        date_from="2020-01-01", date_to="2020-01-31", request_delay=0
    )
    _by_fake(provider, monkeypatch, _by_page("5"))
    assert provider.count_cases("2024-01-01", "2024-01-31") == 5
    assert (provider.date_from, provider.date_to) == ("2020-01-01", "2020-01-31")


def test_by_coverage_metadata():
    assert ByCaseProvider.supports_count()
    assert ByCaseProvider.coverage_court_filter() == {"state_ids": [4]}


def test_rii_count_refuses_court_filter():
    import pytest

    from oldp_ingestor.providers.de.rii import RiiCaseProvider

    with pytest.raises(ValueError, match="per court"):
        RiiCaseProvider(court="BGH").count_cases("2024-01-01", "2024-12-31")
