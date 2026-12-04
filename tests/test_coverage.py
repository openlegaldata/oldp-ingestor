"""Tests for the coverage report (core, RIS and juris counts, CLI)."""

import json
import sys
from datetime import date

import pytest

from oldp_ingestor import cli, cli_coverage, coverage
from oldp_ingestor.providers.base import CaseProvider
from oldp_ingestor.providers.de import juris
from oldp_ingestor.providers.de.ris_cases import RISCaseProvider
from oldp_ingestor.providers.de.ris_common import RISBaseClient

COURTS = [
    {"id": 1, "code": "BGH", "court_type": "BGH", "state": 2, "slug": "bgh"},
    {"id": 2, "code": "BAG", "court_type": "BAG", "state": 2, "slug": "bag"},
    {"id": 3, "code": "OLGK", "court_type": "OLG", "state": 12, "slug": "olg-koln"},
    {"id": 4, "code": "OVGSN", "court_type": "OVG", "state": 15, "slug": "ovg-sn"},
    {"id": 5, "code": "LGL", "court_type": "LG", "state": 15, "slug": "lg-leipzig"},
]


class FakeOldpClient:
    """Answers /api/courts/ from COURTS and /api/cases/ from a count table."""

    def __init__(self, counts=None, courts=COURTS, fail_cases=False):
        self.counts = counts or {}
        self.courts = courts
        self.fail_cases = fail_cases
        self.calls = []

    def get(self, path, params=None):
        params = dict(params or {})
        self.calls.append((path, params))
        if path == "/api/courts/":
            off, lim = params["offset"], params["limit"]
            chunk = self.courts[off : off + lim]
            more = off + lim < len(self.courts)
            return {"results": chunk, "next": "x" if more else None}
        if self.fail_cases:
            raise RuntimeError("boom")
        key = (
            ("state", params["court__state"])
            if "court__state" in params
            else (
                "court",
                params["court"],
            )
        )
        return {"count": self.counts.get(key, 0)}


class CountingProvider(CaseProvider):
    COVERAGE_COURT_FILTER = {"state_ids": [12]}
    COVERAGE_NOTE = "test note"

    def __init__(self, counts=None, fail=False):
        self.counts = counts or {}
        self.fail = fail
        self.calls = []

    def count_cases(self, date_from, date_to):
        self.calls.append((date_from, date_to))
        if self.fail:
            raise ValueError("upstream down")
        return self.counts.get(date_from[:4], 0)


# --- date buckets ---------------------------------------------------------


def test_date_buckets_year_clipped():
    assert coverage.date_buckets("2024-03-05", "2025-02-01", "year") == [
        ("2024-03-05", "2024-12-31"),
        ("2025-01-01", "2025-02-01"),
    ]


def test_date_buckets_month_over_year_end():
    assert coverage.date_buckets("2025-11-15", "2026-01-10", "month") == [
        ("2025-11-15", "2025-11-30"),
        ("2025-12-01", "2025-12-31"),
        ("2026-01-01", "2026-01-10"),
    ]


def test_date_buckets_none_and_errors():
    assert coverage.date_buckets("2020-01-01", "2020-06-30", "none") == [
        ("2020-01-01", "2020-06-30")
    ]
    with pytest.raises(ValueError):
        coverage.date_buckets("2020-01-01", "2019-01-01", "year")
    with pytest.raises(ValueError):
        coverage.date_buckets("2020-01-01", "2021-01-01", "week")


# --- OLDP counter -----------------------------------------------------------


def test_courts_paginates(monkeypatch):
    monkeypatch.setattr(coverage.OldpCaseCounter, "PAGE_SIZE", 2)
    client = FakeOldpClient()
    counter = coverage.OldpCaseCounter(client)
    assert [c["id"] for c in counter.courts()] == [1, 2, 3, 4, 5]
    counter.courts()  # cached
    assert len([c for c in client.calls if c[0] == "/api/courts/"]) == 3


def test_scope_states_types_slugs_and_court():
    counter = coverage.OldpCaseCounter(FakeOldpClient())
    assert counter.scope({"state_ids": [12]}) == coverage.OldpScope([12], [])
    assert counter.scope({"court_types": ["BGH", "BAG"]}) == coverage.OldpScope(
        [], [1, 2]
    )
    # A slug inside a counted state is not counted twice.
    assert counter.scope({"state_ids": [15], "slugs": ["ovg-sn", "bgh"]}) == (
        coverage.OldpScope([15], [1])
    )
    assert counter.scope({"court_types": ["XYZ"]}).empty


def test_count_sums_queries_with_dates():
    client = FakeOldpClient({("state", 12): 10, ("court", 1): 5})
    counter = coverage.OldpCaseCounter(client)
    n = counter.count(coverage.OldpScope([12], [1]), "2024-01-01", "2024-12-31")
    assert n == 15
    assert client.calls[-1][1] == {
        "limit": 1,
        "court": 1,
        "date_after": "2024-01-01",
        "date_before": "2024-12-31",
    }


def test_overlapping_providers():
    counter = coverage.OldpCaseCounter(FakeOldpClient())
    filters = {
        "sn": {"state_ids": [15]},
        "sn-ovg": {"slugs": ["ovg-sn"]},
        "nrw": {"state_ids": [12]},
        "none": {},
    }
    assert coverage.overlapping_providers("sn", filters, counter) == ["sn-ovg"]
    assert coverage.overlapping_providers("nrw", filters, counter) == []
    assert coverage.overlapping_providers("none", filters, counter) == []


# --- measure / report --------------------------------------------------------


def test_measure_rows_totals_and_table():
    counter = coverage.OldpCaseCounter(FakeOldpClient({("state", 12): 80}))
    provider = CountingProvider({"2024": 100, "2025": 0})
    buckets = coverage.date_buckets("2024-01-01", "2025-12-31", "year")
    rep = coverage.measure("nrw", provider, counter, buckets, shared_with=["x"])
    assert [(r.source, r.oldp) for r in rep.rows] == [(100, 80), (0, 80)]
    assert rep.rows[0].ratio == 0.8 and rep.rows[1].ratio is None
    total = rep.to_dict()["total"]
    assert total["source"] == 100 and total["oldp"] == 160 and total["missing"] == 0
    assert not rep.has_errors
    table = coverage.format_table([rep])
    assert "80%" in table and "total" in table
    assert "test note" in table and "shared with x" in table


def test_measure_records_errors_per_bucket():
    counter = coverage.OldpCaseCounter(FakeOldpClient(fail_cases=True))
    rep = coverage.measure(
        "nrw",
        CountingProvider(fail=True),
        counter,
        [("2024-01-01", "2024-12-31")],
    )
    row = rep.rows[0]
    assert row.source is None and row.oldp is None
    assert "source: ValueError" in row.error and "oldp: RuntimeError" in row.error
    assert rep.has_errors
    assert rep.totals().source is None
    assert "upstream down" in coverage.format_table([rep])


def test_measure_unsupported_and_unscoped():
    counter = coverage.OldpCaseCounter(FakeOldpClient())

    class NoCount(CaseProvider):
        pass

    rep = coverage.measure("x", NoCount(), counter, [("2024-01-01", "2024-12-31")])
    assert not rep.supported and not rep.has_errors
    assert "does not support counting" in coverage.format_table([rep])

    class NoFilter(CountingProvider):
        COVERAGE_COURT_FILTER = {}

    rep = coverage.measure("x", NoFilter(), counter, [("2024-01-01", "2024-12-31")])
    assert rep.has_errors and "no OLDP court filter" in rep.error

    rep = coverage.measure(
        "x",
        CountingProvider(),
        counter,
        [("2024-01-01", "2024-12-31")],
        court="BGH",
    )
    assert "cannot count per court" in rep.error

    class PerCourt(CountingProvider):
        @classmethod
        def coverage_court_filter_for(cls, court):
            return {"court_types": [court]}

    client = FakeOldpClient({("court", 2): 9})
    rep = coverage.measure(
        "x",
        PerCourt({"2024": 10}),
        coverage.OldpCaseCounter(client),
        [("2024-01-01", "2024-12-31")],
        court="BAG",
    )
    assert (rep.rows[0].source, rep.rows[0].oldp) == (10, 9)
    assert [c[1].get("court") for c in client.calls if c[0] == "/api/cases/"] == [2]

    class Empty(CountingProvider):
        COVERAGE_COURT_FILTER = {"slugs": ["nope"]}

    rep = coverage.measure("x", Empty(), counter, [("2024-01-01", "2024-12-31")])
    assert "no OLDP courts match" in rep.error


def test_coverage_court_filter_falls_back_to_lookup():
    assert RISCaseProvider.coverage_court_filter() == {
        "court_types": ["BGH", "BFH", "BVerwG", "BAG", "BSG", "BPatG", "BVerfG"]
    }
    assert juris.HhCaseProvider.coverage_court_filter() == {"state_ids": [8]}
    assert CaseProvider.coverage_court_filter() == {}


def test_coverage_court_filter_for_per_provider():
    """--court maps the provider's own court value to OLDP courts."""
    from oldp_ingestor.providers.de.hb import BremenCaseProvider
    from oldp_ingestor.providers.de.rii import RiiCaseProvider
    from oldp_ingestor.providers.de.sn import COURTS, SnCaseProvider

    assert RISCaseProvider.coverage_court_filter_for("BAG") == {"court_types": ["BAG"]}
    assert RISCaseProvider.coverage_court_filter_for("OLG") is None
    assert BremenCaseProvider.coverage_court_filter_for("OVG") == {"slugs": ["ovghb"]}
    assert BremenCaseProvider.coverage_court_filter_for("ag") is None
    assert SnCaseProvider.coverage_court_filter_for("Landgericht Dresden") == {
        "slugs": ["lg-dresden"]
    }
    # No OLDP court for it, and every other COURTS key is mapped.
    assert SnCaseProvider.coverage_court_filter_for("Amtsgericht Stollberg") is None
    assert all(
        SnCaseProvider.coverage_court_filter_for(name)
        for name in COURTS
        if name != "Amtsgericht Stollberg"
    )
    # The search has no court filter / no per-court count.
    assert juris.HhCaseProvider.coverage_court_filter_for("OVG") is None
    assert RiiCaseProvider.coverage_court_filter_for("bgh") is None
    assert CaseProvider.coverage_court_filter_for("BGH") is None
    assert RISCaseProvider.supports_count()
    assert not CaseProvider.supports_count()


# --- RIS ----------------------------------------------------------------------


def test_ris_count_without_dates_uses_courts_endpoint(monkeypatch):
    def fake(self, path, **params):
        assert path == "/v1/rechtsprechung/courts"
        return [{"id": "BGH", "count": 30}, {"id": "BAG", "count": 7}]

    monkeypatch.setattr(RISBaseClient, "_get_json", fake)
    assert RISCaseProvider().count_cases(None, None) == 37
    assert RISCaseProvider(court="BAG").count_cases(None, None) == 7


def test_ris_count_with_dates_uses_total_items(monkeypatch):
    seen = []

    def fake(self, path, **params):
        seen.append(params)
        return {"totalItems": 1234, "member": []}

    monkeypatch.setattr(RISBaseClient, "_get_json", fake)
    assert RISCaseProvider(court="BGH").count_cases("2024-01-01", "2024-12-31") == 1234
    assert seen == [
        {
            "size": 1,
            "pageIndex": 0,
            "court": "BGH",
            "dateFrom": "2024-01-01",
            "dateTo": "2024-12-31",
        }
    ]


def test_ris_count_splits_capped_ranges(monkeypatch):
    today = date.today().isoformat()

    def fake(self, path, **params):
        start = date.fromisoformat(params.get("dateFrom", "1949-01-01"))
        end = date.fromisoformat(params.get("dateTo", today))
        return {"totalItems": min(((end - start).days + 1) * 100, 10_000)}

    monkeypatch.setattr(RISBaseClient, "_get_json", fake)
    # 366 days * 100 per day: every query above 99 days hits the cap.
    assert RISCaseProvider().count_cases("2024-01-01", "2024-12-31") == 36_600
    # Open end: splits up to today, still exact.
    days = (date.today() - date(2024, 12, 1)).days + 1
    assert RISCaseProvider().count_cases("2024-12-01", None) == days * 100


def test_ris_count_single_capped_day(monkeypatch):
    monkeypatch.setattr(
        RISBaseClient, "_get_json", lambda self, path, **p: {"totalItems": 10_000}
    )
    assert RISCaseProvider().count_cases("2024-01-01", "2024-01-01") == 10_000


# --- juris -------------------------------------------------------------------


class FakeLocator:
    def __init__(self, n, text=""):
        self.n, self.text = n, text

    def count(self):
        return self.n

    def inner_text(self):
        return self.text


class FakePage:
    def __init__(self, hits_text=None, no_hits=False):
        self.hits_text, self.no_hits, self.closed = hits_text, no_hits, False

    def locator(self, selector):
        if selector == "#searchhits":
            return FakeLocator(0 if self.hits_text is None else 1, self.hits_text)
        if "keine Treffer" in selector:
            return FakeLocator(1 if self.no_hits else 0)
        raise AssertionError(selector)

    def close(self):
        self.closed = True


class FakeContext:
    def __init__(self, pages):
        self.pages = list(pages)

    def new_page(self):
        return self.pages.pop(0)


def _juris(monkeypatch, pages, opener=None, request_delay=0):
    p = juris.HhCaseProvider(date_from="2020-01-01", request_delay=request_delay)
    p._context = FakeContext(pages)
    monkeypatch.setattr(p, "_ensure_browser", lambda: None)
    seen = []

    def default_open(page, url):
        seen.append((p.date_from, p.date_to, url))

    monkeypatch.setattr(p, "_open_search_results", opener or default_open)
    return p, seen


def test_juris_count_reads_hit_counter(monkeypatch):
    page = FakePage("1.165 Treffer")
    p, seen = _juris(monkeypatch, [page])
    assert p.count_cases("2024-01-01", "2024-12-31") == 1165
    assert seen == [("2024-01-01", "2024-12-31", p.BASE_URL + "/search")]
    assert page.closed
    assert (p.date_from, p.date_to) == ("2020-01-01", None)  # restored


def test_juris_count_waits_request_delay_before_each_search(monkeypatch):
    import time

    sleeps = []
    monkeypatch.setattr(time, "sleep", sleeps.append)
    p, seen = _juris(
        monkeypatch, [FakePage("3 Treffer"), FakePage("4 Treffer")], request_delay=2
    )
    assert p.count_cases("2024-01-01", "2024-06-30") == 3
    assert p.count_cases("2024-07-01", "2024-12-31") == 4
    assert sleeps == [2, 2] and len(seen) == 2


def test_juris_count_no_hits_and_missing_counter(monkeypatch):
    p, _ = _juris(monkeypatch, [FakePage(no_hits=True)])
    assert p.count_cases("2024-01-01", "2024-01-07") == 0
    p, _ = _juris(monkeypatch, [FakePage(hits_text=None)])
    with pytest.raises(RuntimeError, match="searchhits"):
        p.count_cases("2024-01-01", "2024-01-07")


def test_juris_count_retries_then_raises(monkeypatch):
    from playwright.sync_api import TimeoutError as PWTimeout

    calls = []

    def flaky(page, url):
        calls.append(url)
        if len(calls) < 3:
            raise PWTimeout("slow")

    pages = [FakePage("5 Treffer") for _ in range(3)]
    p, _ = _juris(monkeypatch, pages, opener=flaky)
    assert p.count_cases("2024-01-01", "2024-12-31") == 5
    assert len(calls) == 3

    def always(page, url):
        raise PWTimeout("down")

    p, _ = _juris(monkeypatch, [FakePage() for _ in range(3)], opener=always)
    with pytest.raises(PWTimeout):
        p.count_cases("2024-01-01", "2024-12-31")
    assert p.date_from == "2020-01-01"


# --- CLI -----------------------------------------------------------------------


def _run_cli(monkeypatch, argv, client, provider):
    ua = ["--user-agent-name", "test", "--user-agent-contact", "https://x.org"]
    monkeypatch.setattr(sys, "argv", ["oldp-ingestor", *ua, *argv])
    monkeypatch.setattr(cli_coverage, "OLDPClient", lambda url: client)
    made = []

    def make(args):
        made.append(args)
        return provider

    monkeypatch.setattr(cli, "_make_case_provider", make)
    code = 0
    try:
        cli.main()
    except SystemExit as exc:
        code = exc.code
    return code, made


def test_cli_coverage_json(monkeypatch, capsys):
    client = FakeOldpClient({("state", 12): 50})
    code, made = _run_cli(
        monkeypatch,
        [
            "coverage",
            "--provider",
            "nrw",
            "--date-from",
            "2024-01-01",
            "--date-to",
            "2025-06-30",
            "--json",
        ],
        client,
        CountingProvider({"2024": 100, "2025": 40}),
    )
    assert code == 0
    data = json.loads(capsys.readouterr().out)
    assert data[0]["provider"] == "nrw"
    assert [(r["source"], r["oldp"]) for r in data[0]["rows"]] == [(100, 50), (40, 50)]
    assert made[0].provider == "nrw" and made[0].date_from is None


def test_cli_coverage_table_courts_and_exit_code(monkeypatch, capsys):
    client = FakeOldpClient({("court", 1): 3})

    class Ris(CountingProvider):
        COVERAGE_COURT_FILTER = {"court_types": ["BGH", "BAG"]}

        @classmethod
        def coverage_court_filter_for(cls, court):
            return {"court_types": [court]}

    code, made = _run_cli(
        monkeypatch,
        ["coverage", "--provider", "ris", "--court", "BGH, BAG", "--group-by", "none"],
        client,
        Ris({}, fail=True),
    )
    assert code == 1  # source counts failed
    assert [a.court for a in made] == ["BGH", "BAG"]
    out = capsys.readouterr().out
    assert "ris:BGH" in out and "ris:BAG" in out


def test_cli_coverage_rejects_bad_date(monkeypatch):
    code, _ = _run_cli(
        monkeypatch,
        ["coverage", "--provider", "nrw", "--date-from", "2024-13-01"],
        FakeOldpClient(),
        CountingProvider(),
    )
    assert code == 1


def test_cli_coverage_all_providers(monkeypatch, capsys):
    from oldp_ingestor.providers import registry

    code, made = _run_cli(
        monkeypatch,
        ["coverage", "--provider", "all", "--group-by", "none", "--json"],
        FakeOldpClient(),
        CountingProvider(),
    )
    assert [a.provider for a in made] == registry.case_provider_names()
    assert code == 0
