import json
import os
import subprocess
import sys
import tempfile

import pytest


def test_cli_help():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert "laws" in result.stdout
    assert "info" in result.stdout


def test_cli_laws_help():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "laws", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert "--provider" in result.stdout
    assert "--path" in result.stdout
    assert "--search-term" in result.stdout
    assert "--limit" in result.stdout


def test_cli_laws_requires_provider():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "laws"],
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "--provider" in result.stderr


def test_cli_laws_dummy_requires_path(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    monkeypatch.setenv("OLDP_API_TOKEN", "test-token")

    from oldp_ingestor.cli import _make_law_provider

    class FakeArgs:
        provider = "dummy"
        path = None

    import pytest

    with pytest.raises(SystemExit):
        _make_law_provider(FakeArgs())


# --- Cases subcommand ---


def test_cli_help_includes_cases():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert "cases" in result.stdout


def test_cli_cases_help():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "cases", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert "--provider" in result.stdout
    assert "--path" in result.stdout
    assert "--limit" in result.stdout
    assert "ris" in result.stdout
    assert "--court" in result.stdout
    assert "--date-from" in result.stdout
    assert "--date-to" in result.stdout
    assert "--request-delay" in result.stdout


def test_cli_cases_requires_provider():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "cases"],
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "--provider" in result.stderr


def _env_without_ua():
    env = {k: v for k, v in os.environ.items() if not k.startswith("OLDP_USER_AGENT_")}
    env.setdefault("OLDP_API_URL", "http://localhost:8000")
    env.setdefault("OLDP_API_TOKEN", "test-token")
    return env


def test_cli_cases_requires_user_agent():
    """Network subcommand fails fast when name+contact are missing."""
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "oldp_ingestor.cli",
            "cases",
            "--provider",
            "dummy",
            "--path",
            "/tmp/x.json",
        ],
        capture_output=True,
        text=True,
        env=_env_without_ua(),
    )
    assert result.returncode != 0
    assert "user-agent" in result.stderr.lower()


def test_cli_cases_rejects_invalid_contact():
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "oldp_ingestor.cli",
            "--user-agent-name",
            "acme-bot",
            "--user-agent-contact",
            "not-a-url-or-email",
            "cases",
            "--provider",
            "dummy",
            "--path",
            "/tmp/x.json",
        ],
        capture_output=True,
        text=True,
        env=_env_without_ua(),
    )
    assert result.returncode != 0
    assert "contact" in result.stderr.lower()


def test_cli_status_does_not_require_user_agent(tmp_path):
    """status reads local files only and must not require name+contact."""
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "oldp_ingestor.cli",
            "--results-dir",
            str(tmp_path),
            "status",
        ],
        capture_output=True,
        text=True,
        env=_env_without_ua(),
    )
    # Exit code may be 0 or 1 (stale providers); the point is no UA error.
    assert "User-Agent is not configured" not in result.stderr
    assert "user-agent contact" not in result.stderr


def test_cli_cases_dummy_requires_path(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    monkeypatch.setenv("OLDP_API_TOKEN", "test-token")

    from oldp_ingestor.cli import _make_case_provider

    class FakeArgs:
        provider = "dummy"
        path = None

    with pytest.raises(SystemExit):
        _make_case_provider(FakeArgs())


# --- _make_law_provider / _make_case_provider: ris branch ---


def test_make_law_provider_ris(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_law_provider
    from oldp_ingestor.providers.de.ris import RISProvider

    class FakeArgs:
        provider = "ris"
        search_term = "BGB"
        limit = 5
        date_from = "2025-01-01"
        date_to = "2025-12-31"
        request_delay = 0.5
        proxy = None

    provider = _make_law_provider(FakeArgs())
    assert isinstance(provider, RISProvider)
    assert provider.search_term == "BGB"
    assert provider.limit == 5


def test_make_case_provider_ris(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_case_provider
    from oldp_ingestor.providers.de.ris_cases import RISCaseProvider

    class FakeArgs:
        provider = "ris"
        court = "BGH"
        date_from = "2026-01-01"
        date_to = "2026-06-30"
        limit = 10
        request_delay = 0.3
        proxy = None

    provider = _make_case_provider(FakeArgs())
    assert isinstance(provider, RISCaseProvider)
    assert provider.court == "BGH"


def test_make_law_provider_gii(monkeypatch, tmp_path):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    # Settings are read at import; the module may already be loaded.
    monkeypatch.setattr("oldp_ingestor.settings.OLDP_API_URL", "http://localhost:8000")
    monkeypatch.setenv("OLDP_API_TOKEN", "tok")
    from oldp_ingestor.cli import _make_law_provider
    from oldp_ingestor.providers.de.gii import GiiLawProvider

    class FakeArgs:
        provider = "gii"
        cache_dir = str(tmp_path / "c")
        toc_url = None
        full = False
        limit = None
        request_delay = 0.2
        proxy = None
        search_term = None
        date_from = None
        date_to = None

    provider = _make_law_provider(FakeArgs())
    assert isinstance(provider, GiiLawProvider)
    assert provider.cache_dir == FakeArgs.cache_dir


def test_make_law_provider_gii_requires_cache_dir(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_law_provider

    class FakeArgs:
        provider = "gii"
        cache_dir = None
        toc_url = None
        full = False
        limit = None
        request_delay = 0.2
        proxy = None

    with pytest.raises(SystemExit):
        _make_law_provider(FakeArgs())


def test_make_law_provider_unknown(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_law_provider

    class FakeArgs:
        provider = "unknown_xyz"

    with pytest.raises(SystemExit):
        _make_law_provider(FakeArgs())


def test_make_case_provider_unknown(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_case_provider

    class FakeArgs:
        provider = "unknown_xyz"

    with pytest.raises(SystemExit):
        _make_case_provider(FakeArgs())


# --- cmd_laws integration ---


def _make_fixture_file(data):
    f = tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False)
    json.dump(data, f)
    f.close()
    return f.name


LAW_FIXTURES = [
    {
        "model": "laws.lawbook",
        "pk": 1,
        "fields": {
            "code": "TST",
            "title": "Test Book",
            "revision_date": "2024-01-01",
            "order": 0,
            "changelog": "[]",
            "footnotes": "[]",
            "sections": "{}",
        },
    },
    {
        "model": "laws.law",
        "pk": 1,
        "fields": {
            "book": 1,
            "content": "<p>Content</p>",
            "title": "First",
            "section": "§ 1",
            "slug": "s-1",
            "order": 1,
        },
    },
]

_DUMMY_CONTENT = (
    "<p>BUNDESGERICHTSHOF IM NAMEN DES VOLKES URTEIL I ZR 1/21 Verkündet am: "
    "15. Januar 2024 in dem Rechtsstreit der Kläger gegen die Beklagte wegen "
    "Unterlassung. Der I. Zivilsenat des Bundesgerichtshofs hat auf die mündliche "
    "Verhandlung vom 15. Januar 2024 durch den Vorsitzenden Richter für Recht erkannt: "
    "Die Revision der Beklagten gegen das Urteil des Oberlandesgerichts wird zurückgewiesen.</p>"
)

CASE_FIXTURES = [
    {
        "model": "courts.court",
        "pk": 1,
        "fields": {"name": "Bundesgerichtshof", "code": "BGH", "slug": "bgh"},
    },
    {
        "model": "cases.case",
        "pk": 1,
        "fields": {
            "court": 1,
            "file_number": "I ZR 1/21",
            "date": "2024-01-15",
            "content": _DUMMY_CONTENT,
        },
    },
]


def test_cmd_laws_dummy_creates_and_skips(monkeypatch):
    """cmd_laws creates books/laws and handles 409 duplicates."""
    import requests

    from oldp_ingestor.cli import cmd_laws

    fixture_path = _make_fixture_file(LAW_FIXTURES)

    post_calls = []

    class FakeResponse:
        status_code = 201

        def json(self):
            return {}

        def raise_for_status(self):
            pass

    class FakeResponse409:
        status_code = 409

        def json(self):
            return {}

    class FakeClient:
        def post(self, path, data):
            post_calls.append((path, data))
            if len(post_calls) == 1:
                return FakeResponse().json()  # book created
            # Second call: law — simulate 409
            exc = requests.HTTPError(response=FakeResponse409())
            raise exc

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False

    cmd_laws(FakeArgs())
    assert len(post_calls) == 2
    assert post_calls[0][0] == "/api/law_books/"
    assert post_calls[1][0] == "/api/laws/"


def test_cmd_laws_book_409_still_uploads_laws(monkeypatch):
    """When book already exists (409), laws are still posted.

    Regression for the partial-ingest recovery case: a previous run may
    have created the book but failed to POST any laws (e.g. transient
    OLDP auth issue, network blip). Re-running must still attempt the
    law POSTs so the empty book can be backfilled — even though both
    POSTs return 409 here, the important thing is that ``write_law`` is
    invoked. The per-law 409 handler keeps the run a no-op when the
    book really is fully ingested. Discovered during the EUR-Lex
    provider e2e (PR #11).
    """
    import requests

    from oldp_ingestor.cli import cmd_laws

    fixture_path = _make_fixture_file(LAW_FIXTURES)

    post_calls = []

    class FakeResponse409:
        status_code = 409

        def json(self):
            return {}

    class FakeClient:
        def post(self, path, data):
            post_calls.append(path)
            exc = requests.HTTPError(response=FakeResponse409())
            raise exc

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False

    cmd_laws(FakeArgs())
    # Both the book POST and the law POST happen; the 409 on the book
    # does not short-circuit the laws-upload loop.
    assert post_calls == ["/api/law_books/", "/api/laws/"]


def test_cmd_laws_book_409_recovers_partial_ingest(monkeypatch, tmp_path):
    """Book POST 409s but law POSTs succeed — partial-ingest recovery.

    Simulates the empirically-hit scenario from the EUR-Lex e2e: book
    already exists in the OLDP DB (previous attempt got past the book
    POST), but its laws were never persisted. The new code must call
    ``sink.write_law`` for every law the provider yields, and report
    ``books_skipped=1`` plus a non-zero ``laws_created`` in the result
    file.
    """
    import requests

    from oldp_ingestor.cli import cmd_laws

    # Provider yields multiple laws so we can assert all of them are posted.
    fixtures = [
        {
            "model": "laws.lawbook",
            "pk": 1,
            "fields": {
                "code": "DSGVO",
                "title": "Datenschutz-Grundverordnung",
                "revision_date": "2016-04-27",
                "order": 0,
                "changelog": "[]",
                "footnotes": "[]",
                "sections": "{}",
            },
        },
    ] + [
        {
            "model": "laws.law",
            "pk": i,
            "fields": {
                "book": 1,
                "content": f"<p>Article {i}</p>",
                "title": f"Art. {i}",
                "section": f"Art. {i}",
                "slug": f"art-{i}",
                "order": i,
            },
        }
        for i in range(1, 4)
    ]
    fixture_path = _make_fixture_file(fixtures)

    book_posts = []
    law_posts = []

    class FakeResponse409:
        status_code = 409

        def json(self):
            return {}

    class FakeClient:
        def post(self, path, data):
            if path == "/api/law_books/":
                book_posts.append(data)
                raise requests.HTTPError(response=FakeResponse409())
            # Law POSTs succeed (book existed but its laws did not).
            law_posts.append(data)
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    rdir = str(tmp_path / "results")

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        results_dir = rdir

    exit_code = cmd_laws(FakeArgs())
    assert exit_code == 0

    # Book POST was attempted exactly once and returned 409.
    assert len(book_posts) == 1
    # All 3 laws were posted despite the book 409 — the bug fix.
    assert len(law_posts) == 3
    assert [p["slug"] for p in law_posts] == ["art-1", "art-2", "art-3"]

    # Result file reflects books_skipped=1 and laws_created=3.
    with open(os.path.join(rdir, "laws_dummy.json")) as f:
        data = json.load(f)
    assert data["status"] == "ok"
    assert data["errors"] == 0
    # created counter aggregates books_created + laws_created (= 0 + 3).
    assert data["created"] == 3
    # skipped counter aggregates books_skipped + laws_skipped (= 1 + 0).
    assert data["skipped"] == 1


def test_cmd_laws_book_other_error(monkeypatch):
    """Non-409 error on book continues to next book."""
    import requests

    from oldp_ingestor.cli import cmd_laws

    fixture_path = _make_fixture_file(LAW_FIXTURES)

    class FakeResponse500:
        status_code = 500

        def json(self):
            return {"detail": "error"}

        @property
        def text(self):
            return "error"

    class FakeClient:
        def post(self, path, data):
            exc = requests.HTTPError(response=FakeResponse500())
            raise exc

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False

    cmd_laws(FakeArgs())  # should not raise


def test_cmd_laws_law_other_error(monkeypatch):
    """Non-409 error on law logs error but continues."""
    import requests

    from oldp_ingestor.cli import cmd_laws

    fixture_path = _make_fixture_file(LAW_FIXTURES)

    call_count = [0]

    class FakeResponse500:
        status_code = 500

        def json(self):
            return {"detail": "error"}

        @property
        def text(self):
            return "error"

    class FakeClient:
        def post(self, path, data):
            call_count[0] += 1
            if path == "/api/law_books/":
                return {}
            exc = requests.HTTPError(response=FakeResponse500())
            raise exc

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False

    cmd_laws(FakeArgs())
    assert call_count[0] == 2  # book + law


def test_cmd_laws_limit(monkeypatch):
    """--limit caps the number of books processed."""
    from oldp_ingestor.cli import cmd_laws

    # Create fixture with 2 books
    fixtures = [
        {
            "model": "laws.lawbook",
            "pk": i,
            "fields": {
                "code": f"B{i}",
                "title": f"Book {i}",
                "revision_date": "2024-01-01",
                "order": i,
                "changelog": "[]",
                "footnotes": "[]",
                "sections": "{}",
            },
        }
        for i in range(1, 3)
    ]
    fixture_path = _make_fixture_file(fixtures)

    post_calls = []

    class FakeClient:
        def post(self, path, data):
            post_calls.append(data)
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = 1
        verbose = False

    cmd_laws(FakeArgs())
    assert len(post_calls) == 1  # only 1 book


def test_cmd_laws_empty_title_fallback(monkeypatch):
    """Law with empty title gets title from section."""
    from oldp_ingestor.cli import cmd_laws

    fixtures = [
        {
            "model": "laws.lawbook",
            "pk": 1,
            "fields": {
                "code": "X",
                "title": "X Book",
                "revision_date": "2024-01-01",
                "order": 0,
                "changelog": "[]",
                "footnotes": "[]",
                "sections": "{}",
            },
        },
        {
            "model": "laws.law",
            "pk": 1,
            "fields": {
                "book": 1,
                "content": _DUMMY_CONTENT,
                "title": "",
                "section": "§ 1",
                "slug": "s",
                "order": 1,
            },
        },
    ]
    fixture_path = _make_fixture_file(fixtures)

    law_data = []

    class FakeClient:
        def post(self, path, data):
            if path == "/api/laws/":
                law_data.append(data)
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False

    cmd_laws(FakeArgs())
    assert law_data[0]["title"] == "§ 1"


# --- cmd_cases integration ---


def test_cmd_cases_dummy_creates(monkeypatch):
    from oldp_ingestor.cli import cmd_cases

    fixture_path = _make_fixture_file(CASE_FIXTURES)

    post_calls = []

    class FakeClient:
        def post(self, path, data):
            post_calls.append((path, data))
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False

    cmd_cases(FakeArgs())
    assert len(post_calls) == 1
    assert post_calls[0][0] == "/api/cases/"
    assert post_calls[0][1]["court_name"] == "Bundesgerichtshof"


def test_cmd_cases_409_skipped(monkeypatch):
    import requests

    from oldp_ingestor.cli import cmd_cases

    fixture_path = _make_fixture_file(CASE_FIXTURES)

    class FakeResponse409:
        status_code = 409

        def json(self):
            return {}

    class FakeClient:
        def post(self, path, data):
            raise requests.HTTPError(response=FakeResponse409())

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False

    cmd_cases(FakeArgs())  # should not raise


def test_cmd_cases_other_error(monkeypatch):
    import requests

    from oldp_ingestor.cli import cmd_cases

    fixture_path = _make_fixture_file(CASE_FIXTURES)

    class FakeResponse500:
        status_code = 500

        def json(self):
            raise ValueError("no json")

        @property
        def text(self):
            return "server error"

    class FakeClient:
        def post(self, path, data):
            raise requests.HTTPError(response=FakeResponse500())

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False

    cmd_cases(FakeArgs())  # should not raise, just logs


def _delivered_run(monkeypatch, tmp_path, track: bool):
    """Three cases: the API creates the first, has the second (409) and
    fails on the third (500). Returns the delivered state file path."""
    import requests

    from oldp_ingestor.cli import cmd_cases
    from oldp_ingestor.providers.dummy.dummy_cases import DummyCaseProvider

    fixtures = [CASE_FIXTURES[0]] + [
        {
            "model": "cases.case",
            "pk": i,
            "fields": {
                "court": 1,
                "file_number": f"I ZR {i}/21",
                "date": "2024-01-15",
                "content": _DUMMY_CONTENT,
                "source_url": f"https://example.org/{i}.pdf",
            },
        }
        for i in (1, 2, 3)
    ]
    fixture_path = _make_fixture_file(fixtures)

    class Resp:
        def __init__(self, code):
            self.status_code = code
            self.text = "x"

        def json(self):
            return {}

    class FakeClient:
        def post(self, path, data):
            if data["file_number"] == "I ZR 2/21":
                raise requests.HTTPError(response=Resp(409))
            if data["file_number"] == "I ZR 3/21":
                raise requests.HTTPError(response=Resp(500))
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )
    monkeypatch.setattr(DummyCaseProvider, "TRACK_DELIVERED", track)

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        state_dir = str(tmp_path)

    cmd_cases(FakeArgs())
    return tmp_path / "delivered_dummy.json"


def test_cmd_cases_records_delivered_urls(monkeypatch, tmp_path):
    path = _delivered_run(monkeypatch, tmp_path, track=True)
    # 201 and 409 are recorded; the failed post is retried next run.
    assert sorted(json.loads(path.read_text())) == [
        "https://example.org/1.pdf",
        "https://example.org/2.pdf",
    ]


def test_cmd_cases_delivered_needs_opt_in(monkeypatch, tmp_path):
    assert not _delivered_run(monkeypatch, tmp_path, track=False).exists()


def test_cmd_cases_reports_provider_skips(monkeypatch, tmp_path):
    """Documents the provider skips itself (already in OLDP, failing for good)
    land in skipped_known / skipped_failing, not in skipped (409s, which
    ingest.sh compares with --limit)."""
    from oldp_ingestor.cli import cmd_cases
    from oldp_ingestor.providers.dummy.dummy_cases import DummyCaseProvider

    state = tmp_path / "state"
    state.mkdir()
    (state / "delivered_dummy.json").write_text(
        json.dumps({"https://example.org/known": "2026-01-01T00:00:00+00:00"})
    )
    (state / "failures_dummy.json").write_text(json.dumps({"bad": {"count": 9}}))

    real_get_cases = DummyCaseProvider.get_cases

    def get_cases(self):
        assert self.delivered.is_known("https://example.org/known")
        assert not self.delivered.is_known("https://example.org/new")
        assert self.failure_tracker.should_skip("bad")
        return real_get_cases(self)

    monkeypatch.setattr(DummyCaseProvider, "get_cases", get_cases)
    monkeypatch.setattr(DummyCaseProvider, "TRACK_DELIVERED", True)

    class FakeClient:
        def post(self, path, data):
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )
    fixture_path = _make_fixture_file(CASE_FIXTURES)

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        state_dir = str(state)
        results_dir = str(tmp_path / "results")

    assert cmd_cases(FakeArgs()) == 0
    result = json.loads((tmp_path / "results" / "cases_dummy.json").read_text())
    assert result["skipped_known"] == 1
    assert result["skipped_failing"] == 1
    assert result["skipped"] == 0
    assert result["created"] > 0


def test_cmd_cases_limit(monkeypatch):
    from oldp_ingestor.cli import cmd_cases

    fixtures = [
        {
            "model": "courts.court",
            "pk": 1,
            "fields": {"name": "BGH", "code": "BGH", "slug": "bgh"},
        },
    ] + [
        {
            "model": "cases.case",
            "pk": i,
            "fields": {
                "court": 1,
                "file_number": f"ZR {i}/21",
                "date": "2024-01-01",
                "content": _DUMMY_CONTENT,
            },
        }
        for i in range(1, 4)
    ]
    fixture_path = _make_fixture_file(fixtures)

    post_calls = []

    class FakeClient:
        def post(self, path, data):
            post_calls.append(data)
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = 2
        verbose = False

    cmd_cases(FakeArgs())
    assert len(post_calls) == 2


def test_cmd_cases_truncates_long_fields(monkeypatch):
    from oldp_ingestor.cli import cmd_cases

    fixtures = [
        {
            "model": "courts.court",
            "pk": 1,
            "fields": {"name": "X" * 300, "code": "X", "slug": "x"},
        },
        {
            "model": "cases.case",
            "pk": 1,
            "fields": {
                "court": 1,
                "file_number": "Y" * 200,
                "date": "2024-01-01",
                "content": _DUMMY_CONTENT,
                "title": "Z" * 300,
            },
        },
    ]
    fixture_path = _make_fixture_file(fixtures)

    posted = []

    class FakeClient:
        def post(self, path, data):
            posted.append(data)
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False

    cmd_cases(FakeArgs())
    case = posted[0]
    assert len(case["file_number"]) == 100
    assert len(case["title"]) == 255
    assert len(case["court_name"]) == 255


# --- cmd_info ---


def test_cmd_info(monkeypatch, capsys):
    from oldp_ingestor.cli import cmd_info

    class FakeClient:
        def get(self, path, **kwargs):
            return {"laws": "/api/laws/", "cases": "/api/cases/"}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        pass

    cmd_info(FakeArgs())
    captured = capsys.readouterr()
    assert '"laws"' in captured.out


# --- main() ---


def test_main_no_command(monkeypatch):
    monkeypatch.setattr("sys.argv", ["oldp-ingestor"])
    from oldp_ingestor.cli import main

    with pytest.raises(SystemExit):
        main()


# --- New provider CLI tests ---


def test_cli_cases_help_includes_new_providers():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "cases", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    for provider in [
        "rii",
        "by",
        "nrw",
        "juris-bb",
        "juris-hh",
        "juris-he",
        "juris-th",
    ]:
        assert provider in result.stdout, f"Provider '{provider}' not in help output"


def test_make_case_provider_rii(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_case_provider
    from oldp_ingestor.providers.de.rii import RiiCaseProvider

    class FakeArgs:
        provider = "rii"
        court = "bgh"
        date_from = None
        date_to = None
        limit = 5
        request_delay = 0.1
        proxy = None

    provider = _make_case_provider(FakeArgs())
    assert isinstance(provider, RiiCaseProvider)
    assert provider.court == "bgh"
    assert provider.limit == 5


def test_make_case_provider_by(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_case_provider
    from oldp_ingestor.providers.de.by import ByCaseProvider

    class FakeArgs:
        provider = "by"
        court = None
        date_from = None
        date_to = None
        limit = 10
        request_delay = 0.1
        proxy = None

    provider = _make_case_provider(FakeArgs())
    assert isinstance(provider, ByCaseProvider)


def test_make_case_provider_nrw(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_case_provider
    from oldp_ingestor.providers.de.nrw import NrwCaseProvider

    class FakeArgs:
        provider = "nrw"
        court = None
        date_from = "2024-01-01"
        date_to = "2024-12-31"
        limit = 10
        request_delay = 0.1
        proxy = None

    provider = _make_case_provider(FakeArgs())
    assert isinstance(provider, NrwCaseProvider)


def test_make_case_provider_juris_bb(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_case_provider
    from oldp_ingestor.providers.de.juris import BbBeCaseProvider

    class FakeArgs:
        provider = "juris-bb"
        court = None
        date_from = None
        date_to = None
        limit = 5
        request_delay = 0.5
        proxy = None

    provider = _make_case_provider(FakeArgs())
    assert isinstance(provider, BbBeCaseProvider)


def test_make_case_provider_juris_he(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_case_provider
    from oldp_ingestor.providers.de.juris import HeCaseProvider

    class FakeArgs:
        provider = "juris-he"
        court = None
        date_from = None
        date_to = None
        limit = 5
        request_delay = 0.5
        proxy = None

    provider = _make_case_provider(FakeArgs())
    assert isinstance(provider, HeCaseProvider)


def test_make_case_provider_juris_th(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    from oldp_ingestor.cli import _make_case_provider
    from oldp_ingestor.providers.de.juris import ThCaseProvider

    class FakeArgs:
        provider = "juris-th"
        court = None
        date_from = None
        date_to = None
        limit = 5
        request_delay = 0.5
        proxy = None

    provider = _make_case_provider(FakeArgs())
    assert isinstance(provider, ThCaseProvider)


# --- Results dir and error counting ---


def test_cmd_cases_writes_result_file(monkeypatch, tmp_path):
    from oldp_ingestor.cli import cmd_cases

    fixture_path = _make_fixture_file(CASE_FIXTURES)

    class FakeClient:
        def post(self, path, data):
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    rdir = str(tmp_path / "results")

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        results_dir = rdir

    exit_code = cmd_cases(FakeArgs())
    assert exit_code == 0

    result_file = os.path.join(rdir, "cases_dummy.json")
    assert os.path.exists(result_file)

    with open(result_file) as f:
        data = json.load(f)
    assert data["provider"] == "dummy"
    assert data["command"] == "cases"
    assert data["status"] == "ok"
    assert data["created"] == 1
    assert data["errors"] == 0


def test_cmd_cases_error_counting(monkeypatch, tmp_path):
    import requests

    from oldp_ingestor.cli import cmd_cases

    fixture_path = _make_fixture_file(CASE_FIXTURES)

    class FakeResponse500:
        status_code = 500

        def json(self):
            raise ValueError("no json")

        @property
        def text(self):
            return "server error"

    class FakeClient:
        def post(self, path, data):
            raise requests.HTTPError(response=FakeResponse500())

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    rdir = str(tmp_path / "results")

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        results_dir = rdir

    exit_code = cmd_cases(FakeArgs())
    assert exit_code == 1  # partial failure

    with open(os.path.join(rdir, "cases_dummy.json")) as f:
        data = json.load(f)
    assert data["status"] == "partial"
    assert data["errors"] == 1


def test_cmd_cases_abort_keeps_posted_counts(monkeypatch, tmp_path):
    """A provider that aborts mid-stream (e.g. BlockedHostError) still reports
    the cases it already posted, and saves the posts that failed."""
    import requests

    from oldp_ingestor.cli import cmd_cases
    from oldp_ingestor.providers.dummy.dummy_cases import DummyCaseProvider
    from oldp_ingestor.providers.http_client import BlockedHostError

    case = {
        "court_name": "BGH",
        "file_number": "I ZR 1/21",
        "date": "2024-01-15",
        "content": _DUMMY_CONTENT,
        "source_url": "https://example.org/1",
    }

    def iter_cases(self):
        yield dict(case)
        yield dict(case, file_number="I ZR 2/21", source_url="https://example.org/2")
        raise BlockedHostError("host stopped answering")

    monkeypatch.setattr(DummyCaseProvider, "iter_cases", iter_cases)

    class Resp:
        status_code = 400
        text = "court_not_found"

        def json(self):
            return {"court": "not found"}

    class FakeClient:
        def post(self, path, data):
            if data["file_number"] == "I ZR 2/21":
                raise requests.HTTPError(response=Resp())
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )
    rdir = tmp_path / "results"

    class FakeArgs:
        provider = "dummy"
        path = _make_fixture_file(CASE_FIXTURES)
        limit = None
        verbose = False
        results_dir = str(rdir)

    assert cmd_cases(FakeArgs()) == 2
    data = json.loads((rdir / "cases_dummy.json").read_text())
    assert data["status"] == "error"
    assert data["created"] == 1
    assert data["errors"] == 2  # the failed post + the abort
    failed = json.loads((rdir / "failed_dummy.json").read_text())
    assert [f["case"]["file_number"] for f in failed] == ["I ZR 2/21"]


def test_cmd_cases_no_results_dir(monkeypatch):
    """When results_dir is empty, no file is written."""
    from oldp_ingestor.cli import cmd_cases

    fixture_path = _make_fixture_file(CASE_FIXTURES)

    class FakeClient:
        def post(self, path, data):
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        results_dir = ""

    exit_code = cmd_cases(FakeArgs())
    assert exit_code == 0


def test_cmd_laws_writes_result_file(monkeypatch, tmp_path):
    from oldp_ingestor.cli import cmd_laws

    fixture_path = _make_fixture_file(LAW_FIXTURES)

    class FakeClient:
        def post(self, path, data):
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    rdir = str(tmp_path / "results")

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        results_dir = rdir

    exit_code = cmd_laws(FakeArgs())
    assert exit_code == 0

    result_file = os.path.join(rdir, "laws_dummy.json")
    assert os.path.exists(result_file)

    with open(result_file) as f:
        data = json.load(f)
    assert data["provider"] == "dummy"
    assert data["command"] == "laws"
    assert data["status"] == "ok"
    assert data["created"] == 2  # 1 book + 1 law
    assert data["errors"] == 0


def test_cmd_laws_error_counting(monkeypatch, tmp_path):
    """Non-409 errors are counted in results."""
    import requests

    from oldp_ingestor.cli import cmd_laws

    fixture_path = _make_fixture_file(LAW_FIXTURES)

    call_count = [0]

    class FakeResponse500:
        status_code = 500

        def json(self):
            return {"detail": "error"}

        @property
        def text(self):
            return "error"

    class FakeClient:
        def post(self, path, data):
            call_count[0] += 1
            if path == "/api/law_books/":
                return {}
            exc = requests.HTTPError(response=FakeResponse500())
            raise exc

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    rdir = str(tmp_path / "results")

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        results_dir = rdir

    exit_code = cmd_laws(FakeArgs())
    assert exit_code == 1  # partial failure

    with open(os.path.join(rdir, "laws_dummy.json")) as f:
        data = json.load(f)
    assert data["status"] == "partial"
    assert data["errors"] == 1


def test_cmd_laws_book_error_counted(monkeypatch, tmp_path):
    """Non-409 error on book is counted as books_errors."""
    import requests

    from oldp_ingestor.cli import cmd_laws

    fixture_path = _make_fixture_file(LAW_FIXTURES)

    class FakeResponse500:
        status_code = 500

        def json(self):
            return {"detail": "error"}

        @property
        def text(self):
            return "error"

    class FakeClient:
        def post(self, path, data):
            exc = requests.HTTPError(response=FakeResponse500())
            raise exc

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    rdir = str(tmp_path / "results")

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        results_dir = rdir

    exit_code = cmd_laws(FakeArgs())
    assert exit_code == 1

    with open(os.path.join(rdir, "laws_dummy.json")) as f:
        data = json.load(f)
    assert data["errors"] == 1


# --- Status subcommand ---


def test_cli_status_help():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "status", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert "--stale-hours" in result.stdout
    assert "--json" in result.stdout


def test_cmd_status_empty_dir(tmp_path):
    from oldp_ingestor.cli import cmd_status

    class FakeArgs:
        results_dir = str(tmp_path)
        stale_hours = 168
        json = False

    exit_code = cmd_status(FakeArgs())
    assert exit_code == 1  # unhealthy — all providers missing


def test_cmd_status_json_output(tmp_path, capsys):
    from datetime import datetime, timezone

    from oldp_ingestor.cli import cmd_status
    from oldp_ingestor.results import write_result

    started = datetime(2026, 2, 9, 3, 0, 0, tzinfo=timezone.utc)
    finished = datetime(2026, 2, 9, 3, 10, 0, tzinfo=timezone.utc)
    write_result(
        str(tmp_path),
        "cases",
        "rii",
        started,
        finished,
        created=50,
        skipped=10,
        errors=0,
    )

    class FakeArgs:
        results_dir = str(tmp_path)
        stale_hours = 168
        json = True

    cmd_status(FakeArgs())
    captured = capsys.readouterr()
    data = json.loads(captured.out)
    assert isinstance(data, list)
    assert len(data) == 1
    assert data[0]["provider"] == "rii"


def test_cmd_status_table_output(tmp_path, capsys):
    from datetime import datetime, timezone

    from oldp_ingestor.cli import cmd_status
    from oldp_ingestor.results import write_result

    started = datetime(2026, 2, 9, 3, 0, 0, tzinfo=timezone.utc)
    finished = datetime(2026, 2, 9, 3, 10, 0, tzinfo=timezone.utc)
    write_result(
        str(tmp_path),
        "cases",
        "rii",
        started,
        finished,
        created=50,
        skipped=10,
        errors=0,
    )

    class FakeArgs:
        results_dir = str(tmp_path)
        stale_hours = 168
        json = False

    cmd_status(FakeArgs())
    captured = capsys.readouterr()
    assert "Provider" in captured.out
    assert "rii" in captured.out
    assert "(never)" in captured.out  # other providers never ran


# --- Exit code from main ---


def test_main_results_dir_from_env(monkeypatch, tmp_path):
    """--results-dir defaults to OLDP_RESULTS_DIR env var."""
    monkeypatch.setenv("OLDP_RESULTS_DIR", str(tmp_path))
    monkeypatch.setattr("sys.argv", ["oldp-ingestor", "status", "--help"])
    from oldp_ingestor.cli import main

    with pytest.raises(SystemExit) as exc_info:
        main()
    assert exc_info.value.code == 0


# --- Source injection ---


def test_cmd_cases_includes_source(monkeypatch):
    """cmd_cases should inject provider.SOURCE into each case POST data."""
    from oldp_ingestor.cli import cmd_cases

    fixture_path = _make_fixture_file(CASE_FIXTURES)

    post_calls = []

    class FakeClient:
        def post(self, path, data):
            post_calls.append((path, data))
            return {}

    monkeypatch.setattr(
        "oldp_ingestor.cli.OLDPClient.from_settings", lambda **kw: FakeClient()
    )

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False

    cmd_cases(FakeArgs())
    assert len(post_calls) == 1
    assert "source" in post_calls[0][1]
    assert post_calls[0][1]["source"]["name"] == "Dummy"


# --- Sink CLI tests ---


def test_cmd_laws_json_file_sink(tmp_path):
    from oldp_ingestor.cli import cmd_laws

    fixture_path = _make_fixture_file(LAW_FIXTURES)
    _output_dir = str(tmp_path / "export")

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        sink = "json-file"
        output_dir = _output_dir

    exit_code = cmd_laws(FakeArgs())
    assert exit_code == 0

    # Check law book file
    book_path = os.path.join(_output_dir, "law_books", "TST.json")
    assert os.path.exists(book_path)
    with open(book_path) as f:
        data = json.load(f)
    assert data["code"] == "TST"

    # Check law file
    law_path = os.path.join(_output_dir, "laws", "TST", "s-1.json")
    assert os.path.exists(law_path)
    with open(law_path) as f:
        data = json.load(f)
    assert data["section"] == "§ 1"


def test_cmd_cases_json_file_sink(tmp_path):
    from oldp_ingestor.cli import cmd_cases

    fixture_path = _make_fixture_file(CASE_FIXTURES)
    _output_dir = str(tmp_path / "export")

    class FakeArgs:
        provider = "dummy"
        path = fixture_path
        limit = None
        verbose = False
        sink = "json-file"
        output_dir = _output_dir

    exit_code = cmd_cases(FakeArgs())
    assert exit_code == 0

    case_path = os.path.join(_output_dir, "cases", "I_ZR_1_21.json")
    assert os.path.exists(case_path)
    with open(case_path) as f:
        data = json.load(f)
    assert data["file_number"] == "I ZR 1/21"
    assert data["court_name"] == "Bundesgerichtshof"


def test_make_sink_json_file_requires_output_dir():
    from oldp_ingestor.cli import _make_sink

    class FakeArgs:
        sink = "json-file"
        output_dir = None

    with pytest.raises(SystemExit):
        _make_sink(FakeArgs())


def test_make_sink_default_is_api(monkeypatch):
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    # Settings are read at import; the module may already be loaded.
    monkeypatch.setattr("oldp_ingestor.settings.OLDP_API_URL", "http://localhost:8000")
    monkeypatch.setenv("OLDP_API_TOKEN", "test-token")

    from oldp_ingestor.cli import _make_sink
    from oldp_ingestor.sinks.api import ApiSink

    class FakeArgs:
        sink = "api"

    sink = _make_sink(FakeArgs())
    assert isinstance(sink, ApiSink)


def test_make_sink_no_attr_defaults_to_api(monkeypatch):
    """FakeArgs without sink attribute defaults to api sink."""
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    # Settings are read at import; the module may already be loaded.
    monkeypatch.setattr("oldp_ingestor.settings.OLDP_API_URL", "http://localhost:8000")
    monkeypatch.setenv("OLDP_API_TOKEN", "test-token")

    from oldp_ingestor.cli import _make_sink
    from oldp_ingestor.sinks.api import ApiSink

    class FakeArgs:
        pass

    sink = _make_sink(FakeArgs())
    assert isinstance(sink, ApiSink)


# --- Write delay tests ---


def test_cli_cases_help_includes_write_delay():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "cases", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert "--write-delay" in result.stdout


def test_cli_laws_help_includes_write_delay():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "laws", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert "--write-delay" in result.stdout


def test_cli_replay_help():
    result = subprocess.run(
        [sys.executable, "-m", "oldp_ingestor.cli", "replay", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert "--input" in result.stdout


def test_save_and_load_failed_cases():
    from oldp_ingestor.cli import _load_failed_cases, _save_failed_cases

    with tempfile.TemporaryDirectory() as tmpdir:
        failed = [
            {
                "case": {"court_name": "Test Court", "file_number": "1 O 1/25"},
                "error": "court_not_found",
            }
        ]
        _save_failed_cases(tmpdir, "test-provider", failed)

        path = os.path.join(tmpdir, "failed_test-provider.json")
        assert os.path.exists(path)

        loaded = _load_failed_cases(path)
        assert len(loaded) == 1
        assert loaded[0]["case"]["file_number"] == "1 O 1/25"
        assert loaded[0]["error"] == "court_not_found"


def test_cmd_replay_success(monkeypatch):
    """Replay command creates cases from saved failures."""
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    monkeypatch.setenv("OLDP_API_TOKEN", "test-token")

    import importlib

    import oldp_ingestor.settings

    importlib.reload(oldp_ingestor.settings)

    with tempfile.TemporaryDirectory() as tmpdir:
        # Write a failed cases file
        failed_path = os.path.join(tmpdir, "failed_test.json")
        with open(failed_path, "w") as f:
            json.dump(
                [
                    {
                        "case": {
                            "court_name": "Amtsgericht Berlin",
                            "file_number": "1 C 1/25",
                            "date": "2025-01-15",
                            "content": "x" * 200,
                        },
                        "error": "court_not_found",
                    }
                ],
                f,
            )

        from oldp_ingestor.cli import cmd_replay

        class FakeArgs:
            input = failed_path
            sink = "api"
            write_delay = 0.0
            results_dir = tmpdir

        # Mock the sink to succeed
        monkeypatch.setattr(
            "oldp_ingestor.cli._make_sink",
            lambda args: type("FakeSink", (), {"write_case": lambda self, c: None})(),
        )

        exit_code = cmd_replay(FakeArgs())
        assert exit_code == 0
        # Failed file should be removed on success
        assert not os.path.exists(failed_path)


def test_write_delay_flag_passed(monkeypatch):
    """--write-delay value is passed through to OLDPClient."""
    monkeypatch.setenv("OLDP_API_URL", "http://localhost:8000")
    monkeypatch.setenv("OLDP_API_TOKEN", "test-token")

    import importlib

    import oldp_ingestor.settings

    importlib.reload(oldp_ingestor.settings)

    from oldp_ingestor.cli import _make_sink

    class FakeArgs:
        sink = "api"
        write_delay = 0.5

    sink = _make_sink(FakeArgs())
    assert sink.client.write_delay == 0.5
