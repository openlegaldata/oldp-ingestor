"""Tests for ``lookup batch``: the worklist loop and its CLI command."""

from __future__ import annotations

import io
import json
from datetime import datetime, timedelta, timezone

import pytest
import requests

from oldp_ingestor.lookup_batch import (
    STATE_FILE,
    BatchOptions,
    BatchState,
    CourtIndex,
    LookupBatch,
    WorklistItem,
    read_worklist,
)
from oldp_ingestor.providers.delivered import DeliveredSet
from oldp_ingestor.providers.http_client import BlockedHostError
from oldp_ingestor.providers.lookup import LookupCapability

COURTS = [
    {
        "id": 1,
        "name": "Bundesgerichtshof",
        "code": "BGH",
        "slug": "bgh",
        "court_type": "BGH",
        "state": 2,
        "aliases": "Bundesgerichtshof\nBGH",
    },
    {
        "id": 2,
        "name": "Oberlandesgericht Stuttgart",
        "code": "OLGSTUT",
        "slug": "olg-stuttgart",
        "court_type": "OLG",
        "state": 3,
        "aliases": "Oberlandesgericht Stuttgart\nOLG Stuttgart",
    },
    {
        "id": 3,
        "name": "Oberlandesgericht Karlsruhe",
        "code": "OLGKARL",
        "slug": "olg-karlsruhe",
        "court_type": "OLG",
        "state": 3,
        "aliases": "OLG Karlsruhe",
    },
    {
        "id": 4,
        "name": "Amtsgericht Frankfurt",
        "code": "AGFFM",
        "slug": "ag-frankfurt",
        "court_type": "AG",
        "state": 9,
        "aliases": "AG Frankfurt",
    },
    {
        "id": 5,
        "name": "Amtsgericht Frankfurt (Oder)",
        "code": "AGFFO",
        "slug": "ag-frankfurt-oder",
        "court_type": "AG",
        "state": 5,
        "aliases": "AG Frankfurt",
    },
]

CAPS = {
    "ris": LookupCapability(
        keys=("file_number", "ecli", "court"), court_filter={"court_types": ["BGH"]}
    ),
    "juris-bw": LookupCapability(
        keys=("file_number",), court_filter={"state_ids": [3]}, cost="high"
    ),
}

CONTENT = "<p>" + "Gründe der Entscheidung. " * 10 + "</p>"
T0 = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)


def _candidate(
    doc_id="D1", court="Bundesgerichtshof", fn="VI ZR 1/20", date="2020-05-05"
):
    return {
        "doc_id": doc_id,
        "court_name": court,
        "file_number": fn,
        "date": date,
        "ecli": "",
        "type": "Urteil",
        "snippet": "",
    }


class FakeProvider:
    """Lookup provider with canned answers, recording what it was asked."""

    SOURCE = {"name": "Fake", "homepage": "https://fake.example"}

    def __init__(self, candidates=None, cases=None, source_urls=True):
        # file number -> candidates, or an exception to raise
        self.candidates = candidates or {}
        # doc id -> case dict / None / exception
        self.cases = cases or {}
        self.source_urls = source_urls
        self.searches: list[dict] = []
        self.fetches: list[str] = []
        self.closed = False

    def lookup_search(self, **kwargs):
        self.searches.append(kwargs)
        answer = self.candidates.get(kwargs["file_number"] or kwargs["ecli"], [])
        if isinstance(answer, Exception):
            raise answer
        return answer

    def lookup_source_url(self, doc_id):
        return f"https://fake.example/{doc_id}" if self.source_urls else None

    def lookup_fetch(self, doc_id):
        self.fetches.append(doc_id)
        answer = self.cases.get(doc_id, "default")
        if isinstance(answer, Exception):
            raise answer
        if answer == "default":
            return _case(doc_id)
        return answer

    def close(self):
        self.closed = True


def _case(doc_id="D1", date="2020-05-05", **extra):
    case = {
        "court_name": "Bundesgerichtshof",
        "file_number": "VI ZR 1/20",
        "date": date,
        "content": CONTENT,
        "source_url": f"https://fake.example/{doc_id}",
        "title": None,
    }
    case.update(extra)
    return case


class FakeSink:
    def __init__(self, fail_with: int | None = None):
        self.cases: list[dict] = []
        self.fail_with = fail_with

    def write_case(self, case):
        if self.fail_with:
            resp = requests.Response()
            resp.status_code = self.fail_with
            resp._content = b'{"detail": "nope"}'
            raise requests.HTTPError(f"{self.fail_with} error", response=resp)
        self.cases.append(case)


def _batch(fakes, tmp_path=None, sink=None, now=T0, **kwargs):
    """A LookupBatch over fake providers; returns (batch, sink, made)."""
    made: list[str] = []

    def make_provider(name):
        made.append(name)
        return fakes[name]

    state = kwargs.pop("state", None)
    if state is None:
        state = BatchState(str(tmp_path / STATE_FILE) if tmp_path else None)
    option_names = BatchOptions.__dataclass_fields__
    options = BatchOptions(
        **{k: kwargs.pop(k) for k in list(kwargs) if k in option_names}
    )
    sink = sink or FakeSink()
    batch = LookupBatch(
        provider_caps=CAPS,
        make_provider=make_provider,
        sink=sink,
        state=state,
        load_courts=lambda: COURTS,
        options=options,
        now=lambda: now,
        **kwargs,
    )
    return batch, sink, made


def _item(**kwargs):
    kwargs.setdefault("court", "BGH")
    kwargs.setdefault("file_number", "VI ZR 1/20")
    fields = {k: v for k, v in kwargs.items() if k in WorklistItem.__dataclass_fields__}
    return WorklistItem(raw=dict(kwargs), **fields)


# --- worklist --------------------------------------------------------


def test_read_worklist_parses_json_lines():
    lines = [
        "# decisions cited but missing",
        "",
        '{"court": "BGH", "file_number": " VI ZR 1/20 ", "cites": 12}',
        '{"ecli": "ECLI:EU:C:2014:317", "provider": "eu", "date": "2014-05-13"}',
    ]
    first, second = read_worklist(lines)
    assert first.court == "BGH" and first.file_number == "VI ZR 1/20"
    assert first.raw["cites"] == 12
    assert second.provider == "eu" and second.ecli == "ECLI:EU:C:2014:317"
    assert second.date == "2014-05-13" and second.file_number == ""


@pytest.mark.parametrize("line, message", [("{oops", "not JSON"), ("[1]", "object")])
def test_read_worklist_names_the_bad_line(line, message):
    with pytest.raises(ValueError, match=f"line 2: .*{message}"):
        list(read_worklist(['{"file_number": "1"}', line]))


def test_item_key_ignores_spacing_and_case():
    a = WorklistItem(court="BGH", file_number="VI ZR 1/20")
    b = WorklistItem(court="bgh", file_number="vi  zr\xa01/20")
    assert a.key == b.key
    assert (
        a.key
        != WorklistItem(court="BGH", file_number="VI ZR 1/20", date="2020-01-01").key
    )
    # Without a court the provider scopes the file number.
    assert WorklistItem(provider="nrw", file_number="1 A 1/20").key.startswith("nrw|")
    assert a.label == "BGH VI ZR 1/20"


# --- state -----------------------------------------------------------


def test_batch_state_appends_and_reloads(tmp_path):
    path = tmp_path / "state" / STATE_FILE
    state = BatchState(str(path))
    assert len(state) == 0 and state.get("k") is None
    state.record({"key": "k", "status": "not_found"})
    state.record({"key": "k", "status": "ingested"})
    state.record({"key": "other", "status": "error"})
    assert len(path.read_text().splitlines()) == 3

    # A run killed mid-write leaves a cut line; a stray line has no key.
    with open(path, "a") as f:
        f.write('{"status": "x"}\n{"key": "cut", "sta')
    reloaded = BatchState(str(path))
    assert len(reloaded) == 2
    assert reloaded.get("k")["status"] == "ingested"  # the last one counts
    assert reloaded.get("cut") is None


def test_batch_state_without_file_keeps_outcomes_in_memory():
    state = BatchState(None)
    state.record({"key": "k", "status": "ingested"})
    assert state.get("k")["status"] == "ingested"


# --- courts ----------------------------------------------------------


def test_court_index_resolves_code_slug_and_names():
    index = CourtIndex(COURTS)
    assert index.resolve("bgh")["id"] == 1
    assert index.resolve("OLGSTUT")["id"] == 2
    assert index.resolve("olg-karlsruhe")["id"] == 3
    assert index.resolve("  oberlandesgericht   stuttgart ")["id"] == 2
    assert index.resolve("OLG Karlsruhe")["id"] == 3
    assert index.resolve("Landgericht Nirgendwo") is None
    # An alias shared by two courts does not pick either.
    assert index.resolve("AG Frankfurt") is None


def test_court_index_matches_candidate_court_names():
    index = CourtIndex(COURTS)
    stuttgart = COURTS[1]
    assert index.matches("OLG Stuttgart", stuttgart) is True
    # Another court OLDP knows, of the same type.
    assert index.matches("OLG Karlsruhe", stuttgart) is False
    # Unknown name of another court type.
    assert index.matches("Landgericht Stuttgart", stuttgart) is False
    # Unknown name of the same type, or no name: cannot tell.
    assert index.matches("Oberlandesgericht Stuttgart (Senat Ulm)", stuttgart) is None
    assert index.matches("", stuttgart) is None
    # The shared alias fits both courts.
    assert index.matches("AG Frankfurt", COURTS[3]) is True
    assert index.matches("AG Frankfurt", COURTS[4]) is True


# --- the loop --------------------------------------------------------


def test_batch_ingests_and_remembers(tmp_path):
    ris = FakeProvider({"VI ZR 1/20": [_candidate()]})
    delivered = DeliveredSet(str(tmp_path), "ris")
    batch, sink, made = _batch(
        {"ris": ris}, tmp_path, make_delivered=lambda name: delivered
    )

    summary = batch.run([_item(cites=7)])

    assert summary["status"] == "ok"
    assert summary["counts"] == {"ingested": 1, "items": 1}
    assert summary["providers"] == {"ris": {"ingested": 1}}
    assert summary["state_file"].endswith(STATE_FILE)
    assert made == ["ris"] and ris.closed
    # The search gets the OLDP slug as court hint.
    assert ris.searches[0]["court_hint"] == "bgh"
    assert ris.searches[0]["file_number"] == "VI ZR 1/20"
    posted = sink.cases[0]
    assert posted["source"] == FakeProvider.SOURCE
    assert "title" not in posted  # None values are dropped
    assert "https://fake.example/D1" in delivered

    record = json.loads((tmp_path / STATE_FILE).read_text())
    assert record["status"] == "ingested"
    assert record["provider"] == "ris"
    assert record["doc_ids"] == ["D1"]
    assert record["item"] == {"court": "BGH", "file_number": "VI ZR 1/20", "cites": 7}
    assert record["at"] == "2026-12-21T12:00:00+00:00"


def test_batch_rerun_skips_settled_items_without_any_request(tmp_path):
    first, _, _ = _batch(
        {"ris": FakeProvider({"VI ZR 1/20": [_candidate()]})}, tmp_path
    )
    first.run([_item()])

    ris = FakeProvider({"VI ZR 1/20": [_candidate()]})
    again, sink, made = _batch({"ris": ris}, tmp_path)
    summary = again.run([_item(), _item(file_number="vi zr  1/20")])

    assert summary["counts"] == {"duplicates": 1, "items": 2, "skipped_done": 1}
    assert made == [] and ris.searches == [] and sink.cases == []


def test_batch_asks_again_for_not_found_only_after_the_waiting_period(tmp_path):
    state_path = str(tmp_path / STATE_FILE)
    ris = FakeProvider()
    batch, _, _ = _batch({"ris": ris}, state=BatchState(state_path))
    assert batch.run([_item()])["counts"]["not_found"] == 1

    soon, _, made = _batch(
        {"ris": ris}, state=BatchState(state_path), now=T0 + timedelta(days=89)
    )
    assert soon.run([_item()])["counts"] == {"items": 1, "skipped_recent": 1}
    assert made == []

    later, _, made = _batch(
        {"ris": ris}, state=BatchState(state_path), now=T0 + timedelta(days=91)
    )
    assert later.run([_item()])["counts"]["not_found"] == 1
    assert made == ["ris"]

    # A record with a broken timestamp is not trusted.
    broken = BatchState(None)
    broken.record({"key": _item().key, "status": "not_found", "at": "yesterday"})
    retry, _, made = _batch({"ris": ris}, state=broken)
    retry.run([_item()])
    assert made == ["ris"]


def test_batch_retries_errors_on_the_next_run(tmp_path):
    boom = FakeProvider({"VI ZR 1/20": requests.ConnectionError("reset")})
    batch, _, _ = _batch({"ris": boom}, tmp_path)
    summary = batch.run([_item()])
    assert summary["status"] == "partial"
    assert summary["counts"]["error"] == 1
    assert "ConnectionError: reset" in batch.results[0]["reason"]
    assert boom.closed

    fine = FakeProvider({"VI ZR 1/20": [_candidate()]})
    again, _, _ = _batch({"ris": fine}, tmp_path)
    assert again.run([_item()])["counts"]["ingested"] == 1


def test_batch_stops_a_provider_after_errors_in_a_row():
    numbers = [f"VI ZR {n}/20" for n in range(1, 7)]
    ris = FakeProvider({fn: RuntimeError("upstream 500") for fn in numbers[:5]})
    ris.candidates[numbers[5]] = [_candidate(fn=numbers[5])]
    batch, _, _ = _batch({"ris": ris}, max_provider_errors=3)

    summary = batch.run([_item(file_number=fn) for fn in numbers])

    assert len(ris.searches) == 3
    assert summary["counts"]["error"] == 3
    assert summary["counts"]["deferred"] == 3
    assert summary["disabled_providers"] == {"ris": "3 errors in a row"}
    assert summary["status"] == "partial"


def test_batch_error_streak_is_reset_by_a_success():
    numbers = [f"VI ZR {n}/20" for n in range(1, 6)]
    ris = FakeProvider({fn: RuntimeError("x") for fn in numbers})
    ris.candidates[numbers[2]] = []  # a clean "not found" in between
    batch, _, _ = _batch({"ris": ris}, max_provider_errors=3)
    summary = batch.run([_item(file_number=fn) for fn in numbers])
    assert len(ris.searches) == 5
    assert summary["disabled_providers"] == {}


def test_batch_stops_a_blocked_provider_at_once_and_goes_on_with_others():
    ris = FakeProvider({"VI ZR 1/20": BlockedHostError("ris.example tripped")})
    bw = FakeProvider(
        {"1 U 1/20": [_candidate("B1", "OLG Stuttgart", "1 U 1/20")]},
        {"B1": _case("B1", court_name="OLG Stuttgart", file_number="1 U 1/20")},
    )
    batch, sink, _ = _batch({"ris": ris, "juris-bw": bw})

    summary = batch.run(
        [
            _item(),
            _item(file_number="VI ZR 2/20"),
            _item(court="olg-stuttgart", file_number="1 U 1/20"),
        ]
    )

    assert len(ris.searches) == 1
    assert summary["counts"]["error"] == 1 and summary["counts"]["deferred"] == 1
    assert "host blocked" in summary["disabled_providers"]["ris"]
    assert summary["providers"]["juris-bw"] == {"ingested": 1}
    assert len(sink.cases) == 1


def test_batch_reports_items_without_a_provider():
    batch, _, made = _batch({})
    summary = batch.run(
        [
            WorklistItem(file_number="1 C 1/20"),
            _item(court="Landgericht Nirgendwo"),
            _item(court="ag-frankfurt"),
            _item(provider="bogus"),
            WorklistItem(court="BGH"),
        ]
    )
    reasons = [r.get("reason", "") for r in batch.results]
    assert summary["counts"] == {"invalid": 1, "items": 5, "no_provider": 4}
    assert "neither court nor provider" in reasons[0]
    assert "not an OLDP court" in reasons[1]
    assert "no lookup provider covers 'Amtsgericht Frankfurt'" in reasons[2]
    assert "unknown lookup provider 'bogus'" in reasons[3]
    assert reasons[4] == "no file_number or ecli"
    assert made == [] and summary["status"] == "ok"


def test_batch_provider_filter_and_limit():
    ris = FakeProvider()
    bw = FakeProvider()
    items = [_item(file_number=f"VI ZR {n}/20") for n in range(1, 5)]
    items.append(_item(court="olg-stuttgart", file_number="1 U 1/20"))

    only_ris, _, made = _batch(
        {"ris": ris, "juris-bw": bw}, providers=frozenset({"ris"}), limit=3
    )
    summary = only_ris.run(items)
    assert made == ["ris"] and len(ris.searches) == 3
    assert summary["counts"]["other_provider"] == 1
    assert summary["counts"]["over_limit"] == 1
    assert summary["counts"]["not_found"] == 3

    # The limit spans providers: nothing is left for the second one.
    ris2, bw2 = FakeProvider(), FakeProvider()
    both, _, made = _batch({"ris": ris2, "juris-bw": bw2}, limit=4)
    summary = both.run(items)
    assert made == ["ris"] and bw2.searches == []
    assert summary["counts"]["over_limit"] == 1


def test_batch_skips_what_oldp_already_has():
    ris = FakeProvider({"VI ZR 2/20": [_candidate("D2", fn="VI ZR 2/20")]})
    asked: list[tuple[int, str]] = []

    def oldp_has_case(court, item):
        asked.append((court["id"], item.file_number))
        if item.file_number == "VI ZR 3/20":
            raise requests.ConnectionError("OLDP down")
        return item.file_number == "VI ZR 1/20"

    batch, _, made = _batch({"ris": ris}, oldp_has_case=oldp_has_case, limit=2)
    summary = batch.run(
        [
            _item(),
            _item(file_number="VI ZR 2/20"),
            _item(file_number="VI ZR 3/20"),
            _item(provider="ris", court="", ecli="ECLI:DE:BGH:1", file_number=""),
        ]
    )

    assert asked == [(1, "VI ZR 1/20"), (1, "VI ZR 2/20"), (1, "VI ZR 3/20")]
    assert batch.results[0]["status"] == "exists"
    assert batch.results[0]["reason"] == "already in OLDP"
    # An item OLDP already has does not use up the limit; a failed check
    # does not stop the lookup.
    assert [s["file_number"] for s in ris.searches] == ["VI ZR 2/20", "VI ZR 3/20"]
    assert summary["counts"]["over_limit"] == 1


def test_batch_skips_delivered_documents_before_fetching(tmp_path):
    delivered = DeliveredSet(str(tmp_path), "ris")
    delivered.add("https://fake.example/D1")
    ris = FakeProvider(
        {"VI ZR 1/20": [_candidate("D1"), _candidate("D2", date="2021-01-01")]},
        {"D2": _case("D2", date="2021-01-01")},
    )
    batch, sink, _ = _batch({"ris": ris}, make_delivered=lambda name: delivered)

    batch.run([_item()])

    assert ris.fetches == ["D2"]
    assert batch.results[0]["status"] == "ingested"
    assert batch.results[0]["reason"] == "already delivered"
    assert len(sink.cases) == 1
    assert "https://fake.example/D2" in delivered

    # A provider that only knows the URL after the fetch records nothing.
    blind = FakeProvider({"VI ZR 1/20": [_candidate("D9")]}, source_urls=False)
    untouched = DeliveredSet(str(tmp_path), "blind")
    batch, _, _ = _batch({"ris": blind}, make_delivered=lambda name: untouched)
    batch.run([_item()])
    assert len(untouched) == 0


def test_batch_keeps_only_candidates_of_the_cited_court():
    bw = FakeProvider(
        {
            "1 U 1/20": [
                _candidate("K1", "OLG Karlsruhe", "1 U 1/20"),
                _candidate("S1", "OLG Stuttgart", "1 U 1/20"),
            ],
            "1 U 2/20": [_candidate("K2", "OLG Karlsruhe", "1 U 2/20")],
            "1 U 3/20": [_candidate("X3", "Oberlandesgericht Stuttgart, 3. Senat")],
        },
    )
    batch, _, _ = _batch({"juris-bw": bw})
    batch.run(
        [
            _item(court="olg-stuttgart", file_number="1 U 1/20"),
            _item(court="olg-stuttgart", file_number="1 U 2/20"),
            _item(court="olg-stuttgart", file_number="1 U 3/20"),
        ]
    )

    assert bw.fetches == ["S1", "X3"]  # X3: court name unknown, not ruled out
    assert [r["status"] for r in batch.results] == ["ingested", "not_found", "ingested"]
    assert batch.results[1]["reason"] == "other court: OLG Karlsruhe"


def test_batch_without_court_refuses_candidates_of_several_courts():
    bw = FakeProvider(
        {
            "1 U 1/20": [
                _candidate("K1", "OLG Karlsruhe", "1 U 1/20"),
                _candidate("S1", "OLG Stuttgart", "1 U 1/20"),
            ],
            "1 U 2/20": [_candidate("K2", "OLG Karlsruhe", "1 U 2/20")],
        }
    )
    batch, _, _ = _batch({"juris-bw": bw})
    batch.run(
        [
            _item(provider="juris-bw", court="", file_number="1 U 1/20"),
            _item(provider="juris-bw", court="", file_number="1 U 2/20"),
        ]
    )
    assert [r["status"] for r in batch.results] == ["ambiguous", "ingested"]
    assert "OLG Karlsruhe, OLG Stuttgart" in batch.results[0]["reason"]
    # Without a court record the item's own court text is the hint (none here).
    assert bw.searches[0]["court_hint"] is None


def test_batch_date_selects_the_decision():
    candidates = [
        _candidate("D1", date="2020-05-05"),
        _candidate("D2", date="2021-01-01"),
        _candidate("D3", date=""),  # the source lists no date
    ]
    ris = FakeProvider(
        {"VI ZR 1/20": candidates},
        {"D2": _case("D2", date="2021-01-01"), "D3": _case("D3", date="2019-09-09")},
    )
    batch, sink, _ = _batch({"ris": ris})
    batch.run([_item(date="2021-01-01"), _item(date="2018-01-01")])

    # The undated candidate is fetched and checked afterwards.
    assert ris.fetches == ["D2", "D3", "D3"]
    assert [c["date"] for c in sink.cases] == ["2021-01-01"]
    first, second = batch.results
    assert first["status"] == "ingested"
    assert first["reason"] == "D3: other date 2019-09-09"
    assert second["status"] == "not_found"

    dated = FakeProvider({"VI ZR 1/20": candidates[:2]})
    batch, _, _ = _batch({"ris": dated})
    batch.run([_item(date="2018-01-01")])
    assert dated.fetches == []
    assert batch.results[0]["reason"] == "other date: 2020-05-05, 2021-01-01"


def test_batch_without_date_takes_all_decisions_up_to_a_cap():
    four = [_candidate(f"D{n}", date=f"202{n}-01-01") for n in range(4)]
    cases = {c["doc_id"]: _case(c["doc_id"], date=c["date"]) for c in four}
    ris = FakeProvider({"VI ZR 1/20": four[:3], "VI ZR 2/20": four}, cases)
    batch, sink, _ = _batch({"ris": ris})
    batch.run([_item(), _item(file_number="VI ZR 2/20")])

    assert len(sink.cases) == 3
    assert ris.searches[0]["limit"] == 10
    assert batch.results[0]["doc_ids"] == ["D0", "D1", "D2"]
    assert batch.results[1]["status"] == "ambiguous"
    assert batch.results[1]["reason"] == "ambiguous: 4 decisions and no date given"


@pytest.mark.parametrize(
    "case, sink_status, expected, reason",
    [
        (None, None, "unavailable", "D1: document not retrievable"),
        (_case(content="kurz"), None, "invalid", "D1: content too short"),
        (_case(), 409, "exists", ""),
        (_case(), 500, "error", "D1: OLDP API: 500 error"),
    ],
)
def test_batch_outcomes_of_a_fetch(tmp_path, case, sink_status, expected, reason):
    ris = FakeProvider({"VI ZR 1/20": [_candidate()]}, {"D1": case})
    delivered = DeliveredSet(str(tmp_path), "ris")
    batch, _, _ = _batch(
        {"ris": ris}, sink=FakeSink(sink_status), make_delivered=lambda name: delivered
    )
    summary = batch.run([_item()])

    result = batch.results[0]
    assert result["status"] == expected
    assert result.get("reason", "").startswith(reason)
    # Only what OLDP holds is marked as delivered.
    assert ("https://fake.example/D1" in delivered) == (expected == "exists")
    assert summary["status"] == ("partial" if expected == "error" else "ok")


def test_batch_http_error_without_response_is_an_error():
    class Sink:
        def write_case(self, case):
            raise requests.HTTPError("redirected")

    ris = FakeProvider({"VI ZR 1/20": [_candidate()]})
    batch, _, _ = _batch({"ris": ris}, sink=Sink())
    batch.run([_item()])
    assert batch.results[0]["status"] == "error"
    assert batch.results[0]["reason"] == "D1: OLDP API: redirected"


def test_batch_queries_a_provider_cannot_take_are_invalid():
    ris = FakeProvider({"ECLI:DE:BGH:1": [_candidate()]})
    bw = FakeProvider({"Vf. 1": ValueError("not a file number of this court")})
    batch, _, _ = _batch({"ris": ris, "juris-bw": bw})
    batch.run(
        [
            _item(provider="ris", court="", ecli="ECLI:DE:BGH:1", file_number=""),
            _item(provider="juris-bw", court="", ecli="ECLI:DE:X:1", file_number=""),
            _item(provider="juris-bw", court="", file_number="Vf. 1"),
        ]
    )
    assert [r["status"] for r in batch.results] == ["ingested", "invalid", "invalid"]
    assert ris.searches[0]["ecli"] == "ECLI:DE:BGH:1"
    assert ris.searches[0]["file_number"] is None
    assert batch.results[1]["reason"] == "juris-bw cannot search by ECLI"
    assert batch.results[2]["reason"] == "not a file number of this court"
    # Only the third reached the provider; the ECLI is not passed on.
    assert len(bw.searches) == 1 and bw.searches[0]["ecli"] is None


def test_batch_survives_a_provider_that_fails_to_close():
    class Sticky(FakeProvider):
        def close(self):
            raise RuntimeError("browser already gone")

    batch, _, _ = _batch({"ris": Sticky()})
    assert batch.run([_item()])["counts"]["not_found"] == 1


# --- CLI -------------------------------------------------------------


class _Args:
    def __init__(self, **kw):
        defaults = dict(
            provider=[],
            limit=0,
            max_per_item=3,
            retry_after_days=90,
            max_provider_errors=3,
            check_oldp=True,
            request_delay=0,
            proxy=None,
            sink="api",
            state_dir="",
        )
        defaults.update(kw)
        self.__dict__.update(defaults)


def _cli(monkeypatch, provider, sink=None, courts=COURTS):
    """Stub everything ``cmd_lookup_batch`` reaches for outside the process."""
    from oldp_ingestor import cli, cli_lookup
    from oldp_ingestor.client import OLDPClient

    sink = sink or FakeSink()
    gets: list[dict] = []

    class Client:
        def get(self, path, params=None):
            gets.append({"path": path, **params})
            return {"count": 1 if params["file_number"] == "VI ZR 9/20" else 0}

    def fetch_courts():
        if isinstance(courts, Exception):
            raise courts
        return courts

    monkeypatch.setattr(cli_lookup, "_instantiate", lambda name, args: provider)
    monkeypatch.setattr(cli_lookup, "_fetch_all_courts", fetch_courts)
    monkeypatch.setattr(cli, "_make_sink", lambda args: sink)
    monkeypatch.setattr(OLDPClient, "from_settings", classmethod(lambda cls: Client()))
    return cli_lookup.cmd_lookup_batch, sink, gets


def _worklist(tmp_path, *records) -> str:
    path = tmp_path / "worklist.jsonl"
    path.write_text("\n".join(json.dumps(r) for r in records))
    return str(path)


def test_cli_batch_runs_a_worklist(monkeypatch, tmp_path, capsys):
    ris = FakeProvider({"VI ZR 1/20": [_candidate()]})
    cmd, sink, gets = _cli(monkeypatch, ris)
    worklist = _worklist(
        tmp_path,
        {"court": "BGH", "file_number": "VI ZR 1/20", "date": "2020-05-05"},
        {"court": "BGH", "file_number": "VI ZR 9/20"},
    )
    state_dir = tmp_path / "state"

    rc = cmd(_Args(input=worklist, state_dir=str(state_dir)))
    summary = json.loads(capsys.readouterr().out)

    assert rc == 0 and summary["status"] == "ok"
    assert summary["counts"] == {"exists": 1, "ingested": 1, "items": 2}
    assert len(sink.cases) == 1
    # The OLDP check: court id and exact file number, plus the date if known.
    assert gets[0] == {
        "path": "/api/cases/",
        "court": 1,
        "file_number": "VI ZR 1/20",
        "limit": 1,
        "date": "2020-05-05",
    }
    assert "date" not in gets[1]
    # State and delivered state land in the state directory.
    assert summary["state_file"] == str(state_dir / STATE_FILE)
    assert json.loads((state_dir / "delivered_ris.json").read_text())

    rc = cmd(_Args(input=worklist, state_dir=str(state_dir)))
    assert json.loads(capsys.readouterr().out)["counts"] == {
        "items": 2,
        "skipped_done": 2,
    }


def test_cli_batch_reads_stdin_and_reports_partial(monkeypatch, capsys):
    ris = FakeProvider({"VI ZR 1/20": RuntimeError("boom")})
    cmd, _sink, gets = _cli(monkeypatch, ris)
    monkeypatch.setattr(
        "sys.stdin", io.StringIO('{"court": "BGH", "file_number": "VI ZR 1/20"}\n')
    )

    rc = cmd(_Args(input="-", check_oldp=False))
    summary = json.loads(capsys.readouterr().out)

    assert rc == 1 and summary["status"] == "partial"
    assert summary["counts"]["error"] == 1
    assert summary["state_file"] == ""
    assert gets == []  # --no-check-oldp


def test_cli_batch_file_sink_does_not_ask_oldp(monkeypatch, tmp_path, capsys):
    ris = FakeProvider({"VI ZR 1/20": [_candidate()]})
    cmd, sink, gets = _cli(monkeypatch, ris)
    worklist = _worklist(tmp_path, {"court": "BGH", "file_number": "VI ZR 1/20"})
    assert cmd(_Args(input=worklist, sink="json-file")) == 0
    capsys.readouterr()
    assert gets == [] and len(sink.cases) == 1


@pytest.mark.parametrize("content", ["{not json", None])
def test_cli_batch_unusable_worklist(monkeypatch, tmp_path, capsys, content):
    cmd, _sink, _gets = _cli(monkeypatch, FakeProvider())
    path = tmp_path / "worklist.jsonl"
    if content is not None:
        path.write_text(content)

    rc = cmd(_Args(input=str(path)))
    payload = json.loads(capsys.readouterr().out)
    assert rc == 2 and payload["status"] == "error"


def test_cli_batch_courts_api_down(monkeypatch, tmp_path, capsys):
    cmd, _sink, _gets = _cli(
        monkeypatch, FakeProvider(), courts=requests.ConnectionError("no route")
    )
    worklist = _worklist(tmp_path, {"court": "BGH", "file_number": "VI ZR 1/20"})

    rc = cmd(_Args(input=worklist))
    payload = json.loads(capsys.readouterr().out)
    assert rc == 2
    assert payload == {"status": "error", "reason": "ConnectionError: no route"}


def test_sanitise_case_truncates_and_drops_none():
    from oldp_ingestor.validation import sanitise_case

    case = {
        "file_number": "x" * 150,
        "title": "t" * 300,
        "court_name": "c",
        "ecli": None,
    }
    clean = sanitise_case(case)
    assert len(clean["file_number"]) == 100 and len(clean["title"]) == 255
    assert "ecli" not in clean
    assert len(case["file_number"]) == 150  # the input is left alone
