"""Lookup by file number for by, hb, sn-ovg, sn-verfgh, sn and eu.

Hermetic: HTTP and Playwright are stubbed. The markup in the fixtures
follows what the portals returned on 2026-12-21.
"""

from __future__ import annotations

import json
import os

import pytest

from oldp_ingestor.providers.lookup import (
    LookupMixin,
    file_number_matches,
    normalise_file_number,
    validate_capability,
)

RESOURCES = os.path.join(os.path.dirname(__file__), "resources")


class _Resp:
    status_code = 200
    url = ""

    def __init__(self, text: str = "", status_code: int = 200):
        self.text = text
        self.status_code = status_code
        self.content = text.encode()

    def raise_for_status(self):
        pass

    def json(self):
        return json.loads(self.text)


# --- shared helpers --------------------------------------------------


def test_normalise_file_number_unifies_spacing_case_and_dashes():
    assert normalise_file_number("VI  ZR\xa0127/22 ") == "vi zr 127/22"
    assert normalise_file_number("C‑131/12") == "c-131/12"
    assert normalise_file_number(None) == ""


def test_file_number_matches_is_exact_per_listed_number():
    assert file_number_matches("4 A 2/25", "4 A 1/25, 4 A 2/25")
    assert file_number_matches("1 BvR 1/20", "1 BvR 1/20 und 1 BvR 2/20")
    assert file_number_matches("vi zr 1/20", "VI ZR 1/20")
    # A prefix or a longer number is another decision.
    assert not file_number_matches("1 A 1/25", "11 A 1/25")
    assert not file_number_matches("6 D 4", "6 D 4/26")
    assert not file_number_matches("", "6 D 4/26")


def test_lookup_mixin_source_url_defaults_to_unknown():
    mixin = LookupMixin()
    assert mixin.lookup_source_url("x") is None
    assert mixin._recall_lookup_entry("x") is None
    mixin._remember_lookup_entry("x", {"a": 1})
    assert mixin._recall_lookup_entry("x") == {"a": 1}


@pytest.mark.parametrize("name", ["by", "hb", "sn-ovg", "sn-verfgh", "sn", "eu"])
def test_new_lookup_providers_are_registered(name):
    from oldp_ingestor import cli_lookup

    cls = cli_lookup._load_provider_cls(name)
    assert issubclass(cls, LookupMixin)
    validate_capability(cls.LOOKUP_CAPABILITY)
    assert "file_number" in cls.LOOKUP_CAPABILITY.keys
    # Coverage and lookup describe the same courts.
    assert cls.LOOKUP_CAPABILITY.court_filter == cls.COVERAGE_COURT_FILTER


# --- by --------------------------------------------------------------

_BY_FORM = (
    '<form><input name="__RequestVerificationToken" value="tok123"/></form>'
    '<div id="hitlist"><ul></ul></div>'
)


def _by_hit(doc_id: str, title: str, subtitle: str) -> str:
    return f"""<li class="hitlistItem">
    <div style="display:table-cell;">
        <p class="hltitel"><a href="/Content/Document/{doc_id}?hl=true"><b>{title}</b></a></p>
        <p class="hlSubTitel">
{subtitle}            </p>
    </div>
</li>"""


_BY_HITS = (
    '<div id="hitlist"><ul>'
    + _by_hit(
        "Y-300-Z-BECKRS-B-2026-N-34143",
        "BayObLG: Vollstreckbarerkl&#xE4;rung ausl&#xE4;ndischer Schiedsspr&#xFC;che",
        "Beschluss vom 15.12.2026 &#x2013; 102 Sch 126/26 e",
    )
    + _by_hit(
        "Y-300-Z-BECKRS-B-2026-N-1",
        "VG Ansbach: Unzul&#xE4;ssigkeit des Asylantrags: Frist",
        "Urteil vom 3.2.2026 &#x2013; 102 Sch 126/261",
    )
    + _by_hit("Y-300-Z-BECKRS-B-2026-N-2", "Ohne Gericht", "kein Untertitel")
    + "</ul></div>"
)


def _by_provider(monkeypatch, hits_html: str = _BY_HITS):
    from oldp_ingestor.providers.de.by import ByCaseProvider

    calls: list[tuple[str, str, dict | None]] = []

    def mock_request(self, method, url, **kwargs):
        calls.append((method, url, kwargs.get("data")))
        if method == "POST":
            return _Resp(hits_html)
        return _Resp(_BY_FORM)

    monkeypatch.setattr(ByCaseProvider, "_request_with_retry", mock_request)
    return ByCaseProvider(request_delay=0), calls


def test_by_parse_hits():
    from oldp_ingestor.providers.de.by import ByCaseProvider

    hits = ByCaseProvider._parse_hits(_BY_HITS)
    assert [h["doc_id"] for h in hits] == [
        "Y-300-Z-BECKRS-B-2026-N-34143",
        "Y-300-Z-BECKRS-B-2026-N-1",
        "Y-300-Z-BECKRS-B-2026-N-2",
    ]
    first, second, third = hits
    # The hit list names the Munich courts without their seat.
    assert first["court_name"] == "Bayerisches Oberstes Landesgericht"
    assert first["file_number"] == "102 Sch 126/26 e"
    assert first["date"] == "2026-12-15"
    assert first["type"] == "Beschluss"
    assert first["snippet"].startswith("Vollstreckbarerklärung")
    assert second["court_name"] == "VG Ansbach"
    assert second["date"] == "2026-02-03"
    # Only the first colon separates court and headline.
    assert second["snippet"] == "Unzulässigkeit des Asylantrags: Frist"
    # A hit the parser does not understand keeps its id and empty fields.
    assert third["court_name"] == "" and third["file_number"] == ""


def test_by_lookup_search_filters_exact_and_reuses_session(monkeypatch):
    provider, calls = _by_provider(monkeypatch)

    # The citation leaves out the "e" of the electronic file.
    hits = provider.lookup_search(file_number="102 Sch 126/26")
    assert [h["doc_id"] for h in hits] == ["Y-300-Z-BECKRS-B-2026-N-34143"]
    assert [(m, u.rsplit("/", 1)[-1]) for m, u, _ in calls] == [
        ("GET", "rspr"),
        ("GET", "Hitlist"),
        ("POST", "Search"),
    ]
    data = calls[-1][2]
    assert data["SearchFields.Aktenzeichen"] == "102 Sch 126/26"
    assert data["__RequestVerificationToken"] == "tok123"
    assert data["SearchFields.DatumVon"] == ""

    # The second lookup only posts the form again.
    assert provider.lookup_search(file_number="102 Sch 126/26 e")
    assert [m for m, _, _ in calls[3:]] == ["POST"]

    # The form matches by prefix; a prefix is not a hit.
    assert provider.lookup_search(file_number="102 Sch 126") == []


def test_by_lookup_search_requires_file_number(monkeypatch):
    provider, _calls = _by_provider(monkeypatch)
    with pytest.raises(ValueError, match="file_number"):
        provider.lookup_search(ecli="ECLI:DE:X")


_BY_XML = """<?xml version="1.0" encoding="utf-8"?>
<byrecht-rspr doknr="Y-300-TEST">
  <metadaten>
    <aktenzeichen>102 Sch 126/26 e</aktenzeichen>
    <doktyp>Bes</doktyp>
    <entsch-datum>2026-12-15</entsch-datum>
    <gericht><gertyp>BayObLG</gertyp><gerort>München</gerort></gericht>
  </metadaten>
  <textdaten>
    <gruende><body><div><p>Reasons text</p></div></body></gruende>
  </textdaten>
</byrecht-rspr>"""


def test_by_lookup_fetch_and_source_url(monkeypatch):
    from oldp_ingestor.providers.de.by import ByCaseProvider

    provider = ByCaseProvider(request_delay=0)
    encodings = []

    def fake_zip(self, url, encoding="utf-8"):
        encodings.append((url, encoding))
        if encoding == "utf-8-sig":
            raise UnicodeDecodeError("utf-8", b"", 0, 1, "legacy document")
        return _BY_XML

    monkeypatch.setattr(ByCaseProvider, "_get_xml_from_zip", fake_zip)

    case = provider.lookup_fetch("Y-300-TEST")
    # Older documents are iso-8859-1: the download falls back to it.
    assert [e for _, e in encodings] == ["utf-8-sig", "iso-8859-1"]
    assert encodings[0][0].endswith("/Content/Zip/Y-300-TEST")
    assert case["file_number"] == "102 Sch 126/26 e"
    assert case["court_name"] == "Bayerisches Oberstes Landesgericht"
    assert case["type"] == "Beschluss"
    assert case["source_url"] == provider.lookup_source_url("Y-300-TEST")
    assert case["source_url"].endswith("/Content/Document/Y-300-TEST")


def test_by_lookup_fetch_without_xml_returns_none(monkeypatch):
    from oldp_ingestor.providers.de.by import ByCaseProvider

    monkeypatch.setattr(
        ByCaseProvider, "_get_xml_from_zip", lambda self, url, **kw: None
    )
    assert ByCaseProvider(request_delay=0).lookup_fetch("Y-300-TEST") is None


# --- sn-ovg ----------------------------------------------------------

_SN_OVG_RESULTS = """\
<h2>Ergebnisse f&uuml;r die Suche nach: <i>Aktenzeichen=4 A</i></h2>
<table id="tEntschList">
<tr><td><b>1.&nbsp;</b></td><td><h4>4 A 1/25, 4 A 2/25, Urteil vom 5.8.2026 (Baurecht)</h4><p><a href="./documents/25A1.U01.pdf">vollst&auml;ndiger Text</a></p></td></tr>
<tr><td><b>2.&nbsp;</b></td><td><h4>4 A 11/25, Beschluss vom 01.10.2026 (Waffenrecht)</h4><p><b>Amtlicher Leitsatz</b></p><p id="lst_2" class="ls_v">Ein Leitsatz.</p><p><a href="./documents/25A11.B01.pdf">vollst&auml;ndiger Text</a></p></td></tr>
<tr><td><b>3.&nbsp;</b></td><td><h4>4 A 1/25, Beschluss vom 1.2.2026</h4><p>kein Text</p></td></tr>
</table>"""


def _sn_ovg_provider(monkeypatch, text: str = _SN_OVG_RESULTS):
    from oldp_ingestor.providers.de.sn_ovg import SnOvgCaseProvider

    posts: list[dict] = []

    def mock_request(self, method, url, **kwargs):
        posts.append(kwargs.get("data"))
        return _Resp(text)

    monkeypatch.setattr(SnOvgCaseProvider, "_request_with_retry", mock_request)
    monkeypatch.setattr(
        SnOvgCaseProvider,
        "_extract_text_from_pdf",
        lambda self, url: f"Volltext aus {url} mit genug Inhalt",
    )
    return SnOvgCaseProvider(request_delay=0), posts


def test_sn_ovg_lookup_search_matches_joined_numbers_exactly(monkeypatch):
    provider, posts = _sn_ovg_provider(monkeypatch)

    hits = provider.lookup_search(file_number="4 A 2/25")
    # The joined decision matches; "4 A 11/25" and the row without a PDF do not.
    assert len(hits) == 1
    hit = hits[0]
    assert hit["doc_id"] == "4 A 1/25, 4 A 2/25::25A1.U01"
    assert hit["court_name"] == "Sächsisches Oberverwaltungsgericht"
    assert hit["date"] == "2026-08-05"
    assert hit["type"] == "Urteil"
    assert hit["snippet"] == "Baurecht"
    assert posts[0]["akz"] == "4 A 2/25"
    assert posts[0]["datumvon"] == "" and posts[0]["datumbis"] == ""


def test_sn_ovg_lookup_fetch_reuses_the_search(monkeypatch):
    provider, posts = _sn_ovg_provider(monkeypatch)
    hit = provider.lookup_search(file_number="4 A 11/25")[0]
    assert hit["snippet"] == "Ein Leitsatz."

    case = provider.lookup_fetch(hit["doc_id"])
    assert len(posts) == 1  # no second search
    assert case["file_number"] == "4 A 11/25"
    assert case["abstract"] == "Ein Leitsatz."
    assert case["source_url"] == provider.lookup_source_url(hit["doc_id"])
    assert case["source_url"].endswith("/documents/25A11.B01.pdf")


def test_sn_ovg_lookup_fetch_in_new_process_searches_again(monkeypatch):
    provider, posts = _sn_ovg_provider(monkeypatch)
    doc_id = "4 A 1/25, 4 A 2/25::25A1.U01"

    # Known before any request, from the id alone.
    assert provider.lookup_source_url(doc_id).endswith("/documents/25A1.U01.pdf")
    case = provider.lookup_fetch(doc_id)
    # Searched with the first of the joined numbers.
    assert posts[0]["akz"] == "4 A 1/25"
    assert case["file_number"] == "4 A 1/25, 4 A 2/25"
    assert case["type"] == "Urteil"

    assert provider.lookup_fetch("4 A 1/25::gone") is None


def test_sn_ovg_lookup_rejects_bad_input(monkeypatch):
    provider, _posts = _sn_ovg_provider(monkeypatch)
    with pytest.raises(ValueError, match="file_number"):
        provider.lookup_search()
    with pytest.raises(ValueError, match="document id"):
        provider.lookup_fetch("25A1.U01")
    assert provider.lookup_source_url("25A1.U01") is None


def test_sn_ovg_lookup_search_no_entries(monkeypatch):
    provider, _posts = _sn_ovg_provider(
        monkeypatch, "<p>Es wurden keine Eintr&auml;ge gefunden!</p>"
    )
    assert provider.lookup_search(file_number="9 Z 9/99") == []


# --- sn-verfgh -------------------------------------------------------

_SN_VERFGH_RESULTS = """\
<h2>Ergebnisse</h2><table id="tEntschList">
<tr><td><h4>S&auml;chsVerfGH, Beschluss vom 27. August 2026 - Vf. 1-IV-26/(HS)/Vf. 40-IV-26 (e.A.)</h4><p><a href="./internet/2026_001_IV/2026_001_IV.pdf">Text</a></p></td></tr>
<tr><td><h4>S&auml;chsVerfGH, Beschluss vom 15. Januar 2026 - Vf. 1-IV-25</h4><p><a href="./internet/2025_001_IV/2025_001_IV.pdf">Text</a></p></td></tr>
<tr><td><h4>S&auml;chsVerfGH, Urteil vom 3. M&auml;rz 2026 - Vf. 1-IV-26</h4><p>kein Text</p></td></tr>
</table>"""


def _sn_verfgh_provider(monkeypatch, text: str = _SN_VERFGH_RESULTS, pdf="x" * 40):
    from oldp_ingestor.providers.de.sn_verfgh import SnVerfghCaseProvider

    posts: list[dict] = []

    def mock_request(self, method, url, **kwargs):
        posts.append(kwargs.get("data"))
        return _Resp(text)

    monkeypatch.setattr(SnVerfghCaseProvider, "_request_with_retry", mock_request)
    monkeypatch.setattr(
        SnVerfghCaseProvider, "_extract_text_from_pdf", lambda self, url: pdf
    )
    return SnVerfghCaseProvider(request_delay=0), posts


def test_sn_verfgh_file_numbers():
    from oldp_ingestor.providers.de.sn_verfgh import _file_numbers

    assert _file_numbers("Vf. 1-IV-26/(HS)/Vf. 40-IV-26 (e.A.)") == [
        "Vf. 1-IV-26",
        "Vf. 40-IV-26",
    ]
    assert _file_numbers("vf.018 - iv - 25") == ["Vf. 18-IV-25"]
    assert _file_numbers("1 BvR 1/20") == []


def test_sn_verfgh_lookup_search_sends_one_plain_number(monkeypatch):
    provider, posts = _sn_verfgh_provider(monkeypatch)

    # Brackets and slashes get a 403 from the portal: only the first
    # number is sent, however the citation spells it.
    hits = provider.lookup_search(file_number="Vf.1-IV-26 (HS)")
    assert posts[0]["akz"] == "Vf. 1-IV-26"
    # "Vf. 1-IV-25" is another year; the 2026 row without a PDF is dropped.
    assert [h["doc_id"] for h in hits] == ["Vf. 1-IV-26::2026-08-27"]
    assert hits[0]["file_number"] == "Vf. 1-IV-26/(HS)/Vf. 40-IV-26 (e.A.)"
    assert hits[0]["type"] == "Beschluss"
    assert hits[0]["court_name"] == "Verfassungsgerichtshof des Freistaates Sachsen"


def test_sn_verfgh_lookup_fetch(monkeypatch):
    provider, posts = _sn_verfgh_provider(monkeypatch)
    doc_id = "Vf. 1-IV-26::2026-08-27"

    # The PDF path is only known from the result list.
    assert provider.lookup_source_url(doc_id) is None
    case = provider.lookup_fetch(doc_id)
    assert posts[0]["akz"] == "Vf. 1-IV-26"
    assert case["date"] == "2026-08-27"
    assert case["source_url"].endswith("/esaver/internet/2026_001_IV/2026_001_IV.pdf")
    assert "pdf_link" not in case
    assert provider.lookup_source_url(doc_id) == case["source_url"]

    # Same process: the listing entry is reused.
    provider.lookup_fetch(doc_id)
    assert len(posts) == 1
    assert provider.lookup_fetch("Vf. 1-IV-26::1999-01-01") is None


def test_sn_verfgh_lookup_edge_cases(monkeypatch):
    provider, _posts = _sn_verfgh_provider(monkeypatch, pdf="")
    with pytest.raises(ValueError, match="file_number"):
        provider.lookup_search()
    with pytest.raises(ValueError, match="Vf. 18-IV-25"):
        provider.lookup_search(file_number="1 BvR 1/20")
    with pytest.raises(ValueError, match="document id"):
        provider.lookup_fetch("Vf. 1-IV-26")
    # A PDF without text is not a case.
    assert provider.lookup_fetch("Vf. 1-IV-26::2026-08-27") is None

    empty, _ = _sn_verfgh_provider(
        monkeypatch, "Es wurden keine Eintr&auml;ge gefunden!"
    )
    assert empty.lookup_search(file_number="Vf. 9-IV-99") == []


# --- hb --------------------------------------------------------------


def _hb_provider(monkeypatch):
    from oldp_ingestor.providers.de.hb import BremenCaseProvider

    with open(os.path.join(RESOURCES, "hb", "1.html")) as f:
        listing = f.read()
    urls: list[str] = []

    def mock_request(self, method, url, **kwargs):
        urls.append(url)
        return _Resp(listing)

    monkeypatch.setattr(BremenCaseProvider, "_request_with_retry", mock_request)
    monkeypatch.setattr(
        BremenCaseProvider,
        "_extract_text_from_pdf",
        lambda self, url: "<p>Extracted PDF text</p>",
    )
    monkeypatch.setattr(
        BremenCaseProvider, "_fetch_abstract", lambda self, base, href: "Leitsatz"
    )
    return BremenCaseProvider(request_delay=0), urls


def test_hb_lookup_search_walks_one_court_and_caches(monkeypatch):
    provider, urls = _hb_provider(monkeypatch)

    hits = provider.lookup_search(file_number="1 W 42/25", court_hint="olghb")
    assert len(urls) == 1 and "oberlandesgericht.bremen.de" in urls[0]
    assert len(hits) == 1
    hit = hits[0]
    assert hit["court_name"] == "Hanseatisches Oberlandesgericht in Bremen"
    assert hit["date"] == "2025-12-15"
    assert hit["type"] == "Beschluss"
    assert hit["doc_id"].startswith("https://oberlandesgericht.bremen.de/sixcms/")
    assert provider.lookup_source_url(hit["doc_id"]) == hit["doc_id"]

    # The listing is cached: another number costs no request.
    assert provider.lookup_search(file_number="2 U 106/22", court_hint="olg")
    assert provider.lookup_search(file_number="2 U 106", court_hint="olg") == []
    assert len(urls) == 1


def test_hb_lookup_search_without_court_walks_all_portals(monkeypatch):
    provider, urls = _hb_provider(monkeypatch)
    hits = provider.lookup_search(file_number="2 U 106/22", court_hint="LG Bremen")
    # An unknown hint is no filter. The fixture is served for every portal.
    assert len(urls) == 5
    assert len(hits) == 5
    assert provider.lookup_search(file_number="2 U 106/22", limit=2) == hits[:2]


def test_hb_lookup_fetch(monkeypatch):
    provider, urls = _hb_provider(monkeypatch)
    hit = provider.lookup_search(file_number="2 U 106/22", court_hint="olg")[0]

    case = provider.lookup_fetch(hit["doc_id"])
    assert case["file_number"] == "2 U 106/22"
    assert case["source_url"] == hit["doc_id"]
    assert case["abstract"] == "Leitsatz"
    assert "pdf_link" not in case and "detail_href" not in case

    # A new process finds the row again by walking the court's listing.
    fresh, fresh_urls = _hb_provider(monkeypatch)
    assert fresh.lookup_fetch(hit["doc_id"])["file_number"] == "2 U 106/22"
    assert len(fresh_urls) == 1
    assert fresh.lookup_fetch("https://oberlandesgericht.bremen.de/gone.pdf") is None
    with pytest.raises(ValueError, match="document id"):
        fresh.lookup_fetch("https://example.org/x.pdf")
    with pytest.raises(ValueError, match="file_number"):
        fresh.lookup_search()


# --- eu --------------------------------------------------------------


def _sparql(*rows: tuple[str, str, str]) -> str:
    return json.dumps(
        {
            "results": {
                "bindings": [
                    {
                        "ecli": {"value": ecli},
                        "date": {"value": date},
                        "celex": {"value": celex},
                    }
                    for ecli, date, celex in rows
                ]
            }
        }
    )


_EU_ROWS = (
    ("ECLI:EU:C:2014:317", "2014-05-13", "62012CJ0131"),
    ("ECLI:EU:C:2014:317", "2014-05-13", "62012CJ0131_RES"),
    ("ECLI:EU:C:2013:424", "2013-06-25", "62012CC0131"),
)
_EU_HTML = "<html><body><p>" + "Urteil des Gerichtshofs. " * 10 + "</p></body></html>"


def _eu_provider(monkeypatch, sparql: str = _sparql(*_EU_ROWS), html=_EU_HTML):
    from oldp_ingestor.providers.de.eu import EuCaseProvider

    queries: list[str] = []
    fetched: list[str] = []

    def mock_request(self, method, url, **kwargs):
        if "sparql" in url:
            queries.append(kwargs["params"]["query"])
            return _Resp(sparql)
        fetched.append(url)
        return _Resp(html)

    monkeypatch.setattr(EuCaseProvider, "_request_with_retry", mock_request)
    return EuCaseProvider(request_delay=0), queries, fetched


@pytest.mark.parametrize(
    "cited, wanted, pattern",
    [
        ("C-131/12", "c-131/12", "^62012C[A-Z]0131"),
        ("C‑660/17 P", "c-660/17", "^62017C[A-Z]0660"),
        ("T-123/15", "t-123/15", "^62015T[A-Z]0123"),
        ("309/85", "309/85", "^61985C[A-Z]0309"),
        ("c-1/00", "c-1/00", "^62000C[A-Z]0001"),
    ],
)
def test_eu_celex_pattern(cited, wanted, pattern):
    from oldp_ingestor.providers.de.eu import _celex_pattern

    assert _celex_pattern(cited) == (wanted, pattern)


def test_eu_celex_pattern_rejects_other_numbers():
    from oldp_ingestor.providers.de.eu import _celex_pattern

    with pytest.raises(ValueError, match="EU case number"):
        _celex_pattern("VI ZR 127/22")


def test_eu_lookup_search_by_case_number(monkeypatch):
    provider, queries, _fetched = _eu_provider(monkeypatch)

    hits = provider.lookup_search(file_number="C-131/12")
    assert 'FILTER(REGEX(STR(?celex), "^62012C[A-Z]0131"))' in queries[0]
    # Opinion and judgment, oldest first; the _RES duplicate is dropped.
    assert [(h["doc_id"], h["type"], h["date"]) for h in hits] == [
        ("62012CC0131", "Schlussantrag des Generalanwalts", "2013-06-25"),
        ("62012CJ0131", "Urteil", "2014-05-13"),
    ]
    assert hits[1]["file_number"] == "C-131/12"
    assert hits[1]["ecli"] == "ECLI:EU:C:2014:317"
    assert hits[1]["court_name"] == "Europäischer Gerichtshof"
    assert provider.lookup_search(file_number="C-131/12", limit=1) == hits[:1]


def test_eu_lookup_search_drops_other_case_numbers(monkeypatch):
    # "1/15" is an opinion procedure; the judgment C-1/15 has the same digits.
    provider, _q, _f = _eu_provider(
        monkeypatch,
        _sparql(
            ("ECLI:EU:C:2017:592", "2017-07-26", "62015CV0001"),
            ("ECLI:EU:C:2016:1", "2016-01-14", "62015CJ0001"),
        ),
    )
    assert [h["doc_id"] for h in provider.lookup_search(file_number="1/15")] == [
        "62015CV0001"
    ]


def test_eu_lookup_search_by_ecli(monkeypatch):
    provider, queries, _f = _eu_provider(monkeypatch, _sparql(_EU_ROWS[0]))
    hits = provider.lookup_search(ecli="ECLI:EU:C:2014:317")
    assert 'FILTER(STR(?ecli) = "ECLI:EU:C:2014:317")' in queries[0]
    assert [h["doc_id"] for h in hits] == ["62012CJ0131"]

    # Input is put into the query: anything but a plain EU ECLI is refused.
    with pytest.raises(ValueError, match="EU ECLI"):
        provider.lookup_search(ecli='ECLI:EU:C:2014:317") } #')
    with pytest.raises(ValueError, match="file_number or ecli"):
        provider.lookup_search()


def test_eu_lookup_fetch(monkeypatch):
    provider, queries, fetched = _eu_provider(monkeypatch)
    provider.lookup_search(file_number="C-131/12")

    case = provider.lookup_fetch("62012CJ0131")
    assert len(queries) == 1  # ECLI and date come from the search
    assert case["file_number"] == "C-131/12"
    assert case["ecli"] == "ECLI:EU:C:2014:317"
    assert case["date"] == "2014-05-13"
    assert case["type"] == "Urteil"
    assert case["source_url"] == provider.lookup_source_url("62012CJ0131")
    assert fetched == [case["source_url"]]


def test_eu_lookup_fetch_in_new_process(monkeypatch):
    provider, queries, _f = _eu_provider(monkeypatch, _sparql(_EU_ROWS[0]))
    case = provider.lookup_fetch("62012CJ0131")
    assert 'FILTER(STR(?celex) = "62012CJ0131")' in queries[0]
    assert case["ecli"] == "ECLI:EU:C:2014:317"

    with pytest.raises(ValueError, match="CELEX"):
        provider.lookup_fetch('x") } #')

    unknown, _q, _f2 = _eu_provider(monkeypatch, _sparql())
    assert unknown.lookup_fetch("62012CJ0131") is None


def test_eu_lookup_fetch_without_text(monkeypatch):
    # 202 from EUR-Lex and CELLAR: the German text is not there (yet).
    from oldp_ingestor.providers.de.eu import EuCaseProvider

    provider, _q, _f = _eu_provider(monkeypatch, _sparql(_EU_ROWS[0]))
    monkeypatch.setattr(
        EuCaseProvider, "_fetch_case_content", lambda self, celex: (None, False)
    )
    assert provider.lookup_fetch("62012CJ0131") is None
    monkeypatch.setattr(
        EuCaseProvider,
        "_fetch_case_content",
        lambda self, celex: (("kurz", "https://x"), False),
    )
    assert provider.lookup_fetch("62012CJ0131") is None


# --- sn (ESAMOSplus) -------------------------------------------------


def _sn_row(n: int, date: str, az: str, court: str) -> str:
    return f"""<tr>
    <td><input type="submit" id="DV13_Table_ctl0{n}_DV13_Table_RowHeader0_C1" value=" "/></td>
    <td><input type="submit" id="DV13_Table_ctl0{n}_DV13_Table_Col0_C1" value="{date}"/></td>
    <td><input type="submit" id="DV13_Table_ctl0{n}_DV13_Table_Col1_C1" value="{az}" title="Leitsatz: LS {n}"/></td>
    <td><input type="submit" id="DV13_Table_ctl0{n}_DV13_Table_Col2_C1" value="{court}"/></td>
    <td><input type="submit" id="DV13_Table_ctl0{n}_DV13_Table_Col3_C1" name="btn{n}" value="pdf"/></td>
    </tr>"""


_SN_TABLE = (
    '<html><body><table id="DV13_Table">'
    + _sn_row(1, "15.06.2006", "1 T 483/06", "Landgericht Leipzig")
    + _sn_row(2, "01.02.2007", "1 T 483/06", "Landgericht Dresden")
    + _sn_row(3, "01.03.2006", "1 T 48/06", "Landgericht Leipzig")
    + "</table></body></html>"
)


class _SnPage:
    """Stands in for a Playwright page showing one result table."""

    def __init__(self, html: str, pdf_path: str, next_pages: int = 0):
        self.html = html
        self.pdf_path = pdf_path
        self.next_pages = next_pages
        self.filled: dict[str, str] = {}
        self.selected: dict[str, str] = {}
        self.clicked: list[str] = []
        self.closed = False

    def goto(self, url, timeout=0):
        pass

    def wait_for_selector(self, sel, timeout=0):
        pass

    def wait_for_load_state(self, state, timeout=0):
        pass

    def fill(self, sel, value):
        self.filled[sel] = value

    def select_option(self, sel, value):
        self.selected[sel] = value

    def click(self, sel="next"):
        self.clicked.append(sel)

    def query_selector(self, sel):
        if "DV13_Table" in sel:
            return True
        if "Vorwärts" in sel and self.next_pages > 0:
            self.next_pages -= 1
            return self
        return None

    def content(self):
        return self.html

    def expect_download(self, timeout=0):
        page = self

        class _Ctx:
            class value:  # noqa: N801 — mirrors playwright's attribute
                url = "https://www.justiz.sachsen.de/esamosplus/pages/treffer.aspx"

                @staticmethod
                def path():
                    return page.pdf_path

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        return _Ctx()

    def close(self):
        self.closed = True


def _sn_provider(monkeypatch, tmp_path, html: str = _SN_TABLE, next_pages: int = 0):
    import pymupdf

    from oldp_ingestor.providers.de import sn
    from oldp_ingestor.providers.de.sn import SnCaseProvider

    doc = pymupdf.open()
    doc.new_page().insert_text((72, 72), "BESCHLUSS\nGründe der Entscheidung.")
    pdf_path = tmp_path / "decision.pdf"
    doc.save(str(pdf_path))
    doc.close()

    pages: list[_SnPage] = []

    class _Context:
        def new_page(self):
            pages.append(_SnPage(html, str(pdf_path), next_pages))
            return pages[-1]

    monkeypatch.setattr(SnCaseProvider, "_ensure_browser", lambda self: None)
    monkeypatch.setattr(sn.time, "sleep", lambda s: None)
    provider = SnCaseProvider(request_delay=0)
    provider._context = _Context()
    return provider, pages


def test_sn_lookup_search_all_courts(monkeypatch, tmp_path):
    provider, pages = _sn_provider(monkeypatch, tmp_path)

    hits = provider.lookup_search(file_number="1 T 483/06")
    page = pages[0]
    assert page.filled["#DV1_C36"] == "1 T 483/06"
    # The prefilled "Oberlandesgericht Dresden" would hide the other courts.
    assert page.filled["#DV1_C33"] == ""
    assert page.selected == {}
    assert page.closed
    # The search matches by prefix; "1 T 48/06" is another file.
    assert [h["doc_id"] for h in hits] == [
        "Landgericht Leipzig::1 T 483/06::2006-06-15",
        "Landgericht Dresden::1 T 483/06::2007-02-01",
    ]
    assert hits[0]["snippet"] == "LS 1"
    assert provider.lookup_source_url(hits[0]["doc_id"]) is None


def test_sn_lookup_search_selects_the_hinted_court(monkeypatch, tmp_path):
    provider, pages = _sn_provider(monkeypatch, tmp_path)
    provider.lookup_search(file_number="1 T 483/06", court_hint="lg-leipzig")
    assert pages[0].selected == {"#DV1_C39": "1026"}
    assert "#DV1_C33" not in pages[0].filled

    provider.lookup_search(file_number="1 T 483/06", court_hint="Landgericht Dresden")
    assert pages[1].selected == {"#DV1_C39": "1020"}

    with pytest.raises(ValueError, match="file_number"):
        provider.lookup_search()


def test_sn_lookup_search_stops_after_a_few_pages(monkeypatch, tmp_path):
    from oldp_ingestor.providers.de.sn import _LOOKUP_MAX_PAGES

    provider, pages = _sn_provider(monkeypatch, tmp_path, next_pages=50)
    hits = provider.lookup_search(file_number="1 T 483/06", limit=100)
    assert len(hits) == 2 * _LOOKUP_MAX_PAGES
    assert pages[0].next_pages == 50 - (_LOOKUP_MAX_PAGES - 1)


def test_sn_lookup_fetch_clicks_the_row_of_the_id(monkeypatch, tmp_path):
    provider, pages = _sn_provider(monkeypatch, tmp_path)

    case = provider.lookup_fetch("Landgericht Dresden::1 T 483/06::2007-02-01")
    page = pages[0]
    assert page.selected == {"#DV1_C39": "1020"}
    assert 'input[name="btn2"]' in page.clicked
    assert case["court_name"] == "Landgericht Dresden"
    assert case["date"] == "2007-02-01"
    assert case["type"] == "Beschluss"
    assert "Gründe der Entscheidung" in case["content"]
    assert "doc_btn_name" not in case
    assert page.closed

    assert provider.lookup_fetch("Landgericht Leipzig::1 T 483/06::1999-01-01") is None
    with pytest.raises(ValueError, match="document id"):
        provider.lookup_fetch("1 T 483/06")


def test_sn_lookup_fetch_without_button_or_text(monkeypatch, tmp_path):
    no_button = _SN_TABLE.replace('name="btn1"', "")
    provider, _pages = _sn_provider(monkeypatch, tmp_path, no_button)
    doc_id = "Landgericht Leipzig::1 T 483/06::2006-06-15"
    assert provider.lookup_fetch(doc_id) is None

    import pymupdf

    provider, _pages = _sn_provider(monkeypatch, tmp_path)
    empty = pymupdf.open()
    empty.new_page()
    empty.save(str(tmp_path / "decision.pdf"))
    empty.close()
    assert provider.lookup_fetch(doc_id) is None
