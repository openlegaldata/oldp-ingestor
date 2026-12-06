"""Persistent record of documents OLDP already holds, across cron runs.

Providers with a long lookback list the same decisions on every run. For
most of them that is cheap: the listing carries the text, and the existing
case comes back as 409. Some have to download one file per decision first
(sn-ovg: a PDF), so every run re-fetches the whole window, and a portal
that rate-limits bursts answers part of it with 403.

:class:`DeliveredSet` persists, per provider, the ``source_url`` of every
case the API accepted (201) or already had (409). A provider that sets
``TRACK_DELIVERED = True`` checks ``self.delivered.is_known(url)`` before it
downloads anything and skips known documents. The CLI records the URLs, so
a case that failed to post is never marked and is tried again next run.

Like :class:`~oldp_ingestor.providers.failure_tracker.FailureTracker`, it
needs ``--state-dir`` (env ``OLDP_STATE_DIR``); without it the no-op
:class:`NullDeliveredSet` is used and providers behave as before.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


class NullDeliveredSet:
    """No-op default: knows nothing, records nothing."""

    def __contains__(self, key: object) -> bool:
        return False

    def __len__(self) -> int:
        return 0

    def is_known(self, key: str) -> bool:
        return False

    @property
    def known_count(self) -> int:
        return 0

    def add(self, key: str) -> None:
        return None


class DeliveredSet:
    """JSON-backed set of delivered ``source_url`` values for one provider.

    State layout (``delivered_<provider>.json``)::

        {"https://.../26B203.B01.pdf": "2026-12-03T21:02:20+00:00", ...}

    The value is when the URL was first recorded. Writes are atomic
    (temp file + rename); cron runs are serialized per provider.

    Args:
        state_dir: Directory holding the state file. Created on first write.
        provider: Provider name, used for the file name.
    """

    def __init__(self, state_dir: str, provider: str) -> None:
        if not state_dir:
            raise ValueError("state_dir is required (use NullDeliveredSet)")
        if not provider:
            raise ValueError("provider name is required")
        self.state_dir = state_dir
        self.provider = provider
        self._path = os.path.join(state_dir, f"delivered_{provider}.json")
        self._lock = threading.Lock()
        self._state: dict[str, str] = self._load()
        # Keys a provider skipped this run via is_known() (one run = one
        # instance); reported by the CLI as ``skipped_known``.
        self._known_hits: set[str] = set()

    def _load(self) -> dict[str, str]:
        if not os.path.isfile(self._path):
            return {}
        try:
            with open(self._path, encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, ValueError) as exc:
            logger.warning(
                "DeliveredSet: failed to load %s (%s); starting empty",
                self._path,
                exc,
            )
            return {}
        if not isinstance(data, dict):
            logger.warning(
                "DeliveredSet: state file %s is not a dict, starting empty",
                self._path,
            )
            return {}
        return data

    def _save(self) -> None:
        os.makedirs(self.state_dir, exist_ok=True)
        tmp_path = self._path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(self._state, f, indent=1, sort_keys=True, ensure_ascii=False)
            f.write("\n")
        os.replace(tmp_path, self._path)

    def __contains__(self, key: object) -> bool:
        return key in self._state

    def __len__(self) -> int:
        return len(self._state)

    def is_known(self, key: str) -> bool:
        """Return True if *key* was delivered before; counts it as skipped.

        Providers call this (not ``in``) before downloading a document, so the
        run can report how many documents it skipped as already in OLDP.
        """
        if key in self._state:
            self._known_hits.add(key)
            return True
        return False

    @property
    def known_count(self) -> int:
        """Distinct documents skipped via :meth:`is_known` in this run."""
        return len(self._known_hits)

    def add(self, key: str) -> None:
        """Record *key*; a no-op for an empty or already known key."""
        if not key:
            return
        with self._lock:
            if key in self._state:
                return
            self._state[key] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            self._save()
