"""Tests for ``count_cases`` of the NRW, Niedersachsen and EU providers.

All HTTP is mocked via ``_request_with_retry``; no network access.
"""

import json

import pytest
import requests

from oldp_ingestor.providers.de.eu import EuCaseProvider
from oldp_ingestor.providers.de.nrw import NrwCaseProvider
from oldp_ingestor.providers.de.ns import NsCaseProvider


class FakeResp:
    def __init__(self, text: str = "", status_code: int = 200):
        self.text = text
        self.status_code = status_code

    def json(self):
        return json.loads(self.text)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}", response=self)


def _install(monkeypatch, cls, responder):
    """Patch *cls* HTTP with *responder(method, url, kwargs)*; return call log."""
    calls: list[dict] = []

    def fake_request(self, method, url, **kwargs):
        calls.append({"method": method, "url": url, **kwargs})
        resp = responder(method, url, kwargs)
        resp.raise_for_status()
        return resp

    monkeypatch.setattr(cls, "_request_with_retry", fake_request)
    return calls


# ---------------------------------------------------------------------------
# NRW (NRWE)
# ---------------------------------------------------------------------------

_NRW_PAGE = """<html><body><div id="solrNrwe"><form>
<div id="anzahlGefunden">Es wurden <strong>{n}</strong> Dokumente zu Ihrer
Suche gefunden.</div>
<div class="einErgebnis"><a href="https://nrwe.justiz.nrw.de/x.html">1 K 1/24</a></div>
</form></div></body></html>"""


def _nrw(monkeypatch, n="6195", **kwargs):
    calls = _install(
        monkeypatch, NrwCaseProvider, lambda m, u, k: FakeResp(_NRW_PAGE.format(n=n))
    )
    return NrwCaseProvider(request_delay=0, **kwargs), calls


def test_nrw_supports_count_and_filter():
    assert NrwCaseProvider.supports_count()
    assert NrwCaseProvider.coverage_court_filter() == {"state_ids": [12]}


def test_nrw_count_range_posts_advanced_search(monkeypatch):
    provider, calls = _nrw(monkeypatch)
    assert provider.count_cases("2024-01-01", "2024-12-31") == 6195
    assert len(calls) == 1
    data = calls[0]["data"]
    assert calls[0]["method"] == "POST"
    assert data["von"] == "01.01.2024"
    assert data["bis"] == "31.12.2024"
    assert data["advanced_search"] == "true"
    assert data["q"] == "*"
    assert data["qSize"] == 1
    assert data["page1"] == "1"


def test_nrw_count_no_dates_is_plain_search(monkeypatch):
    provider, calls = _nrw(monkeypatch, n="214406")
    assert provider.count_cases(None, None) == 214406
    data = calls[0]["data"]
    assert data["von"] == "" and data["bis"] == ""
    assert data["advanced_search"] == "false"


def test_nrw_count_open_ends_are_filled(monkeypatch):
    """NRWE ignores von/bis unless both are set."""
    provider, calls = _nrw(monkeypatch)
    provider.count_cases("2025-01-01", None)
    provider.count_cases(None, "2024-12-31")
    assert (calls[0]["data"]["von"], calls[0]["data"]["bis"]) == (
        "01.01.2025",
        "31.12.2099",
    )
    assert (calls[1]["data"]["von"], calls[1]["data"]["bis"]) == (
        "01.01.1900",
        "31.12.2024",
    )


def test_nrw_count_ignores_instance_dates_but_keeps_court_type(monkeypatch):
    provider, calls = _nrw(
        monkeypatch, court_type="OVG", date_from="2020-01-01", date_to="2020-12-31"
    )
    provider.count_cases("2024-01-01", "2024-01-31")
    data = calls[0]["data"]
    assert data["gerichtstyp"] == "OVG"
    assert data["von"] == "01.01.2024"


@pytest.mark.parametrize("raw,expected", [("0", 0), ("214.406", 214406)])
def test_nrw_count_parses_zero_and_separators(monkeypatch, raw, expected):
    provider, _ = _nrw(monkeypatch, n=raw)
    assert provider.count_cases("1800-01-01", "1800-01-02") == expected


def test_nrw_count_missing_counter_raises(monkeypatch):
    _install(monkeypatch, NrwCaseProvider, lambda m, u, k: FakeResp("<html></html>"))
    with pytest.raises(ValueError):
        NrwCaseProvider(request_delay=0).count_cases("2024-01-01", "2024-12-31")


def test_nrw_search_page_still_uses_instance_filters(monkeypatch):
    provider, calls = _nrw(
        monkeypatch, court_type="LG", date_from="2025-01-01", date_to="2025-01-31"
    )
    assert provider._search_page(3) == ["https://nrwe.justiz.nrw.de/x.html"]
    data = calls[0]["data"]
    assert data["page3"] == "3" and "page1" not in data
    assert data["qSize"] == 100
    assert data["gerichtstyp"] == "LG"
    assert data["advanced_search"] == "true"


# ---------------------------------------------------------------------------
# Niedersachsen (voris)
# ---------------------------------------------------------------------------

_NS_PAGE = """<html><body><ul>
<li><a href="/search?query=%2A" aria-label="Rechtsvorschriften Filter 32127
Ergebnisse bei diesem Filter">Rechtsvorschriften</a></li>
<li><a href="/search?query=%2A" aria-label="Rechtsprechung Filter {n} Ergebnisse bei
diesem Filter" class="wk-tree-node-label">Rechtsprechung</a></li>
</ul></body></html>"""
_NS_EMPTY = (
    "<html><body><p>Es wurden keine passenden Dokumente gefunden.</p></body></html>"
)


def _ns(monkeypatch, responder):
    calls = _install(monkeypatch, NsCaseProvider, responder)
    return NsCaseProvider(request_delay=0), calls


def test_ns_supports_count_and_filter():
    assert NsCaseProvider.supports_count()
    assert NsCaseProvider.coverage_court_filter() == {"state_ids": [11]}
    assert NsCaseProvider.COVERAGE_NOTE


def test_ns_count_range_shifts_end_by_one_day(monkeypatch):
    provider, calls = _ns(
        monkeypatch, lambda m, u, k: FakeResp(_NS_PAGE.format(n=1091))
    )
    assert provider.count_cases("2024-01-01", "2024-12-31") == 1091
    assert len(calls) == 1
    params = calls[0]["params"]
    assert params["date"] == "2024-01-01"
    assert params["end_date_range"] == "2024-12-30"
    assert params["publicationtype"].endswith("ATS_Rechtsprechung")
    assert params["query"] == "*"


def test_ns_count_no_dates_sends_no_date_params(monkeypatch):
    provider, calls = _ns(
        monkeypatch, lambda m, u, k: FakeResp(_NS_PAGE.format(n=46875))
    )
    assert provider.count_cases(None, None) == 46875
    assert "date" not in calls[0]["params"]
    assert "end_date_range" not in calls[0]["params"]


def test_ns_count_open_ends(monkeypatch):
    provider, calls = _ns(monkeypatch, lambda m, u, k: FakeResp(_NS_PAGE.format(n=5)))
    provider.count_cases("2025-01-01", None)
    provider.count_cases(None, "2024-12-31")
    assert calls[0]["params"]["date"] == "2025-01-01"
    assert calls[0]["params"]["end_date_range"] == "2099-12-30"
    assert calls[1]["params"]["date"] == "1900-01-01"
    assert calls[1]["params"]["end_date_range"] == "2024-12-30"


def test_ns_count_short_range_uses_cumulative_difference(monkeypatch):
    """A 1-2 day range can't be queried directly (voris 404s end <= start)."""
    cumulative = {"2024-12-18": 45036, "2024-12-17": 45035, "2024-12-16": 45029}

    def responder(method, url, kwargs):
        n = cumulative[kwargs["params"]["end_date_range"]]
        return FakeResp(_NS_PAGE.format(n=n))

    provider, calls = _ns(monkeypatch, responder)
    # decisions dated <= 2024-12-19 minus those dated <= 2024-12-18
    assert provider.count_cases("2024-12-19", "2024-12-19") == 1
    assert [c["params"]["end_date_range"] for c in calls] == [
        "2024-12-18",
        "2024-12-17",
    ]
    assert all(c["params"]["date"] == "1900-01-01" for c in calls)
    # two-day range: <= 12-19 minus <= 12-17
    assert provider.count_cases("2024-12-18", "2024-12-19") == 7


def test_ns_count_404_means_zero(monkeypatch):
    provider, _ = _ns(monkeypatch, lambda m, u, k: FakeResp(_NS_EMPTY, 404))
    assert provider.count_cases("1800-01-01", "1800-01-31") == 0


def test_ns_count_other_404_raises(monkeypatch):
    """A 404 without the no-results text is an outage, not an empty range."""
    provider, _ = _ns(monkeypatch, lambda m, u, k: FakeResp("Not Found", 404))
    with pytest.raises(requests.HTTPError):
        provider.count_cases("1800-01-01", "1800-01-31")


def test_ns_count_empty_page_means_zero(monkeypatch):
    provider, _ = _ns(monkeypatch, lambda m, u, k: FakeResp(_NS_EMPTY))
    assert provider.count_cases("1800-01-01", "1800-01-31") == 0


def test_ns_count_reversed_range_is_zero_without_request(monkeypatch):
    provider, calls = _ns(monkeypatch, lambda m, u, k: FakeResp(_NS_EMPTY))
    assert provider.count_cases("2024-12-31", "2024-01-01") == 0
    assert calls == []


def test_ns_count_thousands_separator(monkeypatch):
    provider, _ = _ns(
        monkeypatch, lambda m, u, k: FakeResp(_NS_PAGE.format(n="46.875"))
    )
    assert provider.count_cases(None, None) == 46875


def test_ns_count_server_error_propagates(monkeypatch):
    provider, _ = _ns(monkeypatch, lambda m, u, k: FakeResp("oops", 500))
    with pytest.raises(requests.HTTPError):
        provider.count_cases("2024-01-01", "2024-12-31")


def test_ns_count_unrecognised_page_raises(monkeypatch):
    provider, _ = _ns(monkeypatch, lambda m, u, k: FakeResp("<html>captcha</html>"))
    with pytest.raises(ValueError):
        provider.count_cases("2024-01-01", "2024-12-31")


# ---------------------------------------------------------------------------
# EU (CELLAR SPARQL)
# ---------------------------------------------------------------------------


def _sparql_count(n: str) -> str:
    return json.dumps(
        {
            "head": {"vars": ["n"]},
            "results": {
                "bindings": [
                    {
                        "n": {
                            "type": "literal",
                            "datatype": "http://www.w3.org/2001/XMLSchema#integer",
                            "value": n,
                        }
                    }
                ]
            },
        }
    )


def _eu(monkeypatch, body):
    calls = _install(monkeypatch, EuCaseProvider, lambda m, u, k: FakeResp(body))
    return EuCaseProvider(request_delay=0), calls


def test_eu_supports_count_and_filter():
    assert EuCaseProvider.supports_count()
    assert EuCaseProvider.coverage_court_filter() == {"state_ids": [19]}


def test_eu_count_query_has_count_and_date_filters(monkeypatch):
    provider, calls = _eu(monkeypatch, _sparql_count("1687"))
    assert provider.count_cases("2024-01-01", "2024-12-31") == 1687
    assert len(calls) == 1
    query = calls[0]["params"]["query"]
    assert "COUNT(DISTINCT ?ecli)" in query
    assert 'FILTER(?date >= "2024-01-01"^^xsd:date)' in query
    assert 'FILTER(?date <= "2024-12-31"^^xsd:date)' in query
    assert "cdm:case-law_ecli" in query
    assert "LIMIT" not in query and "ORDER BY" not in query
    assert calls[0]["params"]["format"] == "application/json"


def test_eu_count_open_ended(monkeypatch):
    provider, calls = _eu(monkeypatch, _sparql_count("47048"))
    assert provider.count_cases(None, None) == 47048
    assert "FILTER" not in calls[0]["params"]["query"]
    provider.count_cases("2025-01-01", None)
    q = calls[1]["params"]["query"]
    assert ">=" in q and "<=" not in q


def test_eu_count_zero(monkeypatch):
    provider, _ = _eu(monkeypatch, _sparql_count("0"))
    assert provider.count_cases("1800-01-01", "1800-01-02") == 0


def test_eu_count_missing_binding_raises(monkeypatch):
    provider, _ = _eu(monkeypatch, json.dumps({"results": {"bindings": []}}))
    with pytest.raises(ValueError):
        provider.count_cases("2024-01-01", "2024-12-31")


def test_eu_listing_query_unchanged_shape():
    provider = EuCaseProvider(date_from="2024-01-01", request_delay=0)
    query = provider._build_sparql_query(100, 200)
    assert "SELECT DISTINCT ?ecli ?date ?celex" in query
    assert 'FILTER(?date >= "2024-01-01"^^xsd:date)' in query
    assert query.rstrip().endswith("LIMIT 100\nOFFSET 200")
