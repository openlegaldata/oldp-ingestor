# Coverage: source totals vs. OLDP

`oldp-ingestor coverage` estimates how complete OLDP is **per source**
without re-scraping. For each provider and date bucket it reports:

- **Source**: how many decisions the upstream source lists for the range,
  from `CaseProvider.count_cases()`. This is a hit counter or API total;
  no documents are fetched.
- **OLDP**: how many OLDP cases fall in the same range for the courts the
  provider feeds (`CaseProvider.coverage_court_filter()`), from the public
  cases API.
- **Cov.**: OLDP / Source.

It measures *ingestion* gaps (outages, missing years, broken providers).
It does not measure how much of all German case law is published: courts
publish only a few percent of their decisions (see the publication-rate
figures from Destatis or the 2026 SWR study for that question).

## Usage

```bash
# Last 5 calendar years per year (default), table output
oldp-ingestor coverage --provider ris

# Several providers, explicit range, JSON
oldp-ingestor coverage --provider ris --provider rii \
    --date-from 2010-01-01 --date-to 2025-12-31 --json

# Per court, per month (ris, hb and sn only, see "Per-court counts")
oldp-ingestor coverage --provider ris --court BGH,BAG --group-by month
oldp-ingestor coverage --provider hb --court ovg,vg

# Everything (Playwright providers included; takes a while)
oldp-ingestor coverage --provider all --group-by none
```

Like every network subcommand it needs `--user-agent-name` and
`--user-agent-contact` (or the env vars). OLDP is queried at
`--oldp-url` (default `OLDP_PROD_API_URL`, `https://de.openlegaldata.io`)
without a token. Only public list endpoints are used.

Options: `--date-from` / `--date-to` (default 1 Jan four years ago until
today), `--group-by year|month|none`, `--request-delay` (provider pacing,
default 0.5s), `--proxy` (global option, provider requests only).

Exit codes: `0` all counts obtained, `1` at least one count failed.
Providers that cannot count are listed with a note and do not fail the run.

### Per-court counts

`--court` takes the provider's own `--court` values, and the provider maps
each one to OLDP courts (`CaseProvider.coverage_court_filter_for()`):

| Provider | Values | OLDP side |
|---|---|---|
| `ris` | federal court codes (`BGH`, `BAG`, ...) | `court_types` |
| `hb` | `olg`, `ovg`, `vg`, `lag`, `stgh` | that court's slug |
| `sn` | ESAMOSplus court names (`"Landgericht Dresden"`) | that court's slug; "Amtsgericht Stollberg" has no OLDP court |

The other providers report "provider cannot count per court": their
source count would cover more than the one OLDP court (the juris portals
and the rii date search have no court filter; nrw filters by court type,
not court).

### Sample output

```
Provider       From       To            Source      OLDP   Cov.  Notes
----------------------------------------------------------------------
ris            2020-01-01 2020-12-31     4,446     1,855    42%
ris            2024-01-01 2024-12-31     5,728     5,314    93%
ris            2026-01-01 2026-12-03     3,368       693    21%
ris            total                    13,542     7,862    58%
               note: OLDP count shared with rii
```

## Reading the numbers

- **Shared OLDP scope.** Several providers can feed the same OLDP courts
  (`ris` and `rii` both cover the federal courts; `sn`, `sn-ovg` and
  `sn-verfgh` all cover Sachsen). The OLDP count then includes cases from
  the other providers, and the report says so ("OLDP count shared with").
  For those, compare the group, not a single provider.
- **Recent buckets look low.** Sources publish weeks to months after the
  decision date and ingestion trails them (see `LOOKBACK_DAYS`). Judge
  the last few months with that in mind.
- **Counting semantics differ per source.** Each provider's
  `COVERAGE_NOTE` (shown under its rows) states caveats, e.g. hit counters
  that include decisions OLDP cannot map to a court, or counts derived
  from listing pages. A ratio slightly above 100% is normal: OLDP may hold
  the same decision from a second source, or the source may have removed it.
- **Date field.** Both sides count by decision date.
- **Public cases only.** The OLDP column comes from the anonymous cases API,
  which lists accepted cases only. Cases created through the API wait in
  review as `pending`, so a freshly ingested backlog counts as missing
  until it is accepted. The table ends with a line saying so.

## How each source is counted

| Provider | Method |
|---|---|
| `ris` | No range: per-court `count` of `/v1/rechtsprechung/courts`. Range: `totalItems` of `/v1/rechtsprechung?size=1&dateFrom&dateTo[&court]`. `totalItems` is capped at 10,000, so capped ranges are split in half until each part is below the cap. |
| `juris-*` | Playwright: the same extended date search as ingestion, restricted to the decision category, then the `#searchhits` counter ("1.165 Treffer") is read. No paging. Waits `--request-delay` before each search and retries like the listing search. |
| others | See the "Coverage count" section in each provider's doc under [providers/de/](providers/de/). |

`oldp-ingestor providers` lists `count: true/false` per case provider.

## Implementing `count_cases` for a provider

```python
class MyCaseProvider(ScraperBaseClient, CaseProvider):
    # OLDP courts this provider feeds (same spec as LookupCapability.court_filter):
    # state_ids / court_types / slugs, OR-combined. Providers with a
    # LOOKUP_CAPABILITY inherit its court_filter automatically.
    COVERAGE_COURT_FILTER = {"state_ids": [12]}
    COVERAGE_NOTE = "hit counter of the search page"

    def count_cases(self, date_from: str | None, date_to: str | None) -> int:
        ...  # one search request; parse the total
```

Rules:

- Stay cheap: read a counter or total. Count listing entries only as a
  last resort, and never fetch decision documents.
- Honour the provider's own filters (e.g. `self.court`) as `iter_cases` does.
- Support `--court` only if the count honours `self.court`: override
  `coverage_court_filter_for(court)` to return the matching OLDP filter.
  The default (`None`) makes the CLI refuse a per-court count.
- Let upstream failures raise. The CLI records them per bucket.
- Reuse the provider's search helpers rather than duplicating request code.

## Code

- `src/oldp_ingestor/coverage.py`: date buckets, OLDP counting
  (`OldpCaseCounter`), `measure()`, table formatting.
- `src/oldp_ingestor/cli_coverage.py`: the `coverage` subcommand.
- `CaseProvider.count_cases` / `COVERAGE_COURT_FILTER` /
  `coverage_court_filter_for` / `COVERAGE_NOTE` in
  `src/oldp_ingestor/providers/base.py`.
