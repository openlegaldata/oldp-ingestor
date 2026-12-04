"""``oldp-ingestor coverage`` — compare upstream counts with OLDP.

See :mod:`oldp_ingestor.coverage` and ``docs/coverage.md``.
"""

from __future__ import annotations

import argparse
import json
import logging
from datetime import date

from oldp_ingestor import coverage
from oldp_ingestor.client import OLDPClient
from oldp_ingestor.providers import registry

logger = logging.getLogger("oldp_ingestor")

#: Years covered when ``--date-from`` is not given (current year included).
DEFAULT_YEARS = 5


def add_parser(subparsers) -> argparse.ArgumentParser:
    """Register the ``coverage`` subcommand."""
    parser = subparsers.add_parser(
        "coverage",
        help="Compare the number of decisions each source holds with OLDP "
        "(per date bucket, without fetching documents)",
    )
    parser.add_argument(
        "--provider",
        action="append",
        required=True,
        choices=["all", *registry.case_provider_names()],
        help="Case provider to check; repeat for several, or 'all'",
    )
    parser.add_argument(
        "--court",
        help="Restrict to court(s), comma-separated; one report per court. "
        "Values are the provider's own --court values: ris (BGH,BAG), "
        "hb (olg,ovg,vg,lag,stgh), sn (court name, e.g. 'Landgericht "
        "Dresden'). Other providers cannot count per court",
    )
    parser.add_argument(
        "--date-from",
        help=f"Start date (ISO 8601; default: 1 Jan, {DEFAULT_YEARS - 1} years ago)",
    )
    parser.add_argument("--date-to", help="End date (ISO 8601; default: today)")
    parser.add_argument(
        "--group-by",
        choices=coverage.GROUP_BY_CHOICES,
        default="year",
        help="Date bucket size (default: year)",
    )
    parser.add_argument(
        "--request-delay",
        type=float,
        default=0.5,
        help="Delay in seconds between provider requests (default: 0.5)",
    )
    parser.add_argument(
        "--oldp-url",
        help="OLDP instance to count cases on; public read-only API, no "
        "token is sent (default: env OLDP_PROD_API_URL, "
        "https://de.openlegaldata.io)",
    )
    parser.add_argument("--json", action="store_true", help="Output JSON")
    return parser


def _selected_providers(names: list[str]) -> list[str]:
    if "all" in names:
        return registry.case_provider_names()
    return list(dict.fromkeys(names))


def _provider_args(args, name: str, court: str | None) -> argparse.Namespace:
    """Namespace for :func:`cli._make_case_provider` (no date window)."""
    return argparse.Namespace(
        provider=name,
        court=court,
        date_from=None,
        date_to=None,
        limit=None,
        request_delay=args.request_delay,
        proxy=args.proxy,
        cache_dir=None,
        path=None,
    )


def cmd_coverage(args) -> int:
    """Print source vs. OLDP counts per provider and date bucket.

    Exit codes: 0 = all counts obtained, 1 = some counts failed.
    Providers that cannot count are listed but do not fail the run.
    """
    from oldp_ingestor.cli import _make_case_provider, _validate_date
    from oldp_ingestor.cli_lookup import _try_close

    today = date.today()
    date_from = args.date_from or date(today.year - DEFAULT_YEARS + 1, 1, 1).isoformat()
    date_to = args.date_to or today.isoformat()
    _validate_date(date_from, "--date-from")
    _validate_date(date_to, "--date-to")
    buckets = coverage.date_buckets(date_from, date_to, args.group_by)

    from oldp_ingestor import settings

    oldp_url = args.oldp_url or settings.OLDP_PROD_API_URL
    counter = coverage.OldpCaseCounter(OLDPClient(oldp_url))
    names = _selected_providers(args.provider)
    filters = {
        name: registry.load_case_provider_class(name).coverage_court_filter()
        for name in registry.case_provider_names()
    }
    courts = [c.strip() for c in args.court.split(",")] if args.court else [None]

    reports: list[coverage.ProviderCoverage] = []
    for name in names:
        try:
            shared = coverage.overlapping_providers(name, filters, counter)
        except Exception as exc:  # noqa: BLE001 — not essential for the report
            logger.warning("Could not resolve OLDP courts: %s", exc)
            shared = []
        for court in courts:
            provider = _make_case_provider(_provider_args(args, name, court))
            try:
                reports.append(
                    coverage.measure(
                        name,
                        provider,
                        counter,
                        buckets,
                        court=court,
                        shared_with=shared,
                    )
                )
            finally:
                _try_close(provider)

    if args.json:
        print(json.dumps([r.to_dict() for r in reports], indent=2, ensure_ascii=False))
    else:
        print(coverage.format_table(reports), end="")
    return 1 if any(r.has_errors for r in reports) else 0
