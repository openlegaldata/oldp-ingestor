# Targeted citation-based lookup

The `oldp-ingestor lookup` subcommand group is a small set of typed tools
designed for an AI agent (e.g. Claude Code) to fetch a specific decision
when OLDP could not resolve an extracted citation. Unlike the streaming
`cases` flow, each lookup call performs **one** upstream request and
returns JSON with a three-status contract.

The agent owns citation parsing, court → provider routing, hit
adjudication (date proximity, AZ normalization, court synonyms). The CLI
exposes the four mechanical primitives: list providers, search, fetch
one document, ingest one document.

For a whole list of missing decisions there is [`lookup batch`](#lookup-batch):
it does the routing, matching and ingesting itself, skips what OLDP
already has and can be stopped and rerun.

## Output contract

Every command writes one JSON object to stdout:

```json
{ "status": "ok",        "result": ...,  "candidates": [...], "case": ... }
{ "status": "not_found", "reason": "..." }
{ "status": "error",     "reason": "...", "details": ... }
```

| status | exit code | meaning |
|---|---|---|
| `ok` | 0 | upstream returned data |
| `not_found` | 1 | upstream ran successfully but yielded zero hits |
| `error` | 2 | bad arguments or upstream/network failure |

This lets a calling agent distinguish "the index does not have this
citation" from "the query was malformed" without parsing stderr.

## Commands

### `lookup providers`

Lists every lookup-capable provider with the keys it accepts, a coarse
`cost` hint, and (unless `--no-resolve-courts`) the live OLDP courts the
provider covers. Court coverage is resolved by joining each provider's
declared `court_filter` against the public OLDP courts API at
`OLDP_PROD_API_URL` (defaults to `https://de.openlegaldata.io`, **no
auth header sent** — so it works from a dev shell with no OLDP token).

```bash
oldp-ingestor lookup providers
```

Sample output (truncated):

```json
{
  "status": "ok",
  "result": {
    "ris": {
      "lookup_keys": ["file_number", "ecli", "court"],
      "cost": "low",
      "court_filter": {"court_types": ["BGH","BFH","BVerwG","BAG","BSG","BPatG","BVerfG"]},
      "courts": [{"id": 6, "name": "Bundesgerichtshof", "code": "BGH", ...}, ...],
      "courts_total": 7,
      "source": {"name": "...", "homepage": "..."}
    },
    "nrw": {
      "lookup_keys": ["file_number"],
      "cost": "medium",
      "court_filter": {"state_ids": [12]},
      "courts": [...],
      "courts_total": 227
    },
    "juris-rlp": {
      "lookup_keys": ["file_number"],
      "cost": "high",
      "court_filter": {"state_ids": [13]},
      ...
    }
  }
}
```

The `cost` hint:

- `low` — single API request, no headless browser.
- `medium` — single SSR request (HTTP scrape).
- `high` — Playwright (Chromium) launch; ~1-2s cold start.

### `lookup search`

Searches one provider for candidates matching a citation. Returns a
list of lightweight candidate dicts (no full content) so the agent can
choose before paying for a fetch.

```bash
oldp-ingestor lookup search --provider ris --ecli "ECLI:DE:BGH:2024:120524UVIZR12722.0"
oldp-ingestor lookup search --provider ris --file-number "VI ZR 127/22" --court-hint BGH
oldp-ingestor lookup search --provider juris-rlp --file-number "5 T 16/26"
oldp-ingestor lookup search --provider nrw --file-number "23 A 416/25.A"
oldp-ingestor lookup search --provider ns --file-number "10 B 1105/26"
```

Each candidate:

```json
{
  "doc_id":      "KORE615402026",
  "court_name":  "Bundesgerichtshof Karlsruhe",
  "file_number": "VIa ZR 482/23",
  "date":        "2026-06-02",
  "ecli":        "ECLI:DE:BGH:2026:020626BVIAZR482.23.0",
  "type":        "Beschluss",
  "snippet":     "BGH, 02.06.2026, VIa ZR 482/23"
}
```

`doc_id` is opaque to the agent — it's passed back to `fetch` / `ingest`
verbatim. Format varies per provider (RIS document number, juris
SPA id, NRW absolute URL, voris path, gesetze-bayern.de document id,
CELEX id, Bremen PDF URL). Where the document itself is a bare PDF and
only the result list has the metadata, the id carries what is needed to
find the row again: `6 D 4/26::26D4.B01` (sn-ovg: file number and PDF
name), `Vf. 1-IV-26::2026-08-27` (sn-verfgh: file number and date),
`Landgericht Leipzig::1 T 483/06::2006-06-15` (sn: court, file number,
date). Quote it on the command line.

Capability rules:

- `--ecli` is honoured by `ris` and `eu`. The other providers raise
  `error: ... requires file_number`.
- `--court-hint` is honoured by RIS when it matches a known federal
  court code (`BGH`, `BFH`, `BVerwG`, `BAG`, `BSG`, `BPatG`, `BVerfG`,
  any case), and by `hb` and `sn`, whose portals hold several courts:
  `hb` takes `olg`/`ovg`/`vg`/`lag`/`stgh` or the OLDP slug (`ovghb`),
  `sn` the ESAMOSplus court name (`"Landgericht Leipzig"`) or the OLDP
  slug (`lg-leipzig`). Without a usable hint both search all their
  courts. Other providers ignore it (their portal scope is already
  jurisdiction-specific).
- `--date` is currently a hint only — the candidate list is not
  pre-filtered by date. The agent reads `date` from each candidate.
- `--limit` defaults to 10. All providers filter candidates to *exact*
  file-number / ECLI matches before truncating, so the typical result
  is one candidate. The upstream searches themselves match by prefix
  or substring (`6 D 4` also lists `6 D 41/24`); spacing and case do
  not matter, but `6D4/26` without spaces finds nothing upstream.
- A decision that lists several file numbers (`4 A 1/25, 4 A 2/25`)
  matches each of them.

### `lookup fetch`

Fetches the full case dict for `(provider, doc_id)` — same shape as
the streaming `cases` flow yields, including HTML `content`.

```bash
oldp-ingestor lookup fetch --provider ris --doc-id KORE615402026
```

Use this when the agent wants to inspect content before ingesting
(e.g. to verify the citation matches the body text).

### `lookup ingest`

Fetches the case and POSTs it to the OLDP API in one step. Returns the
OLDP case id (when the backend supplies one) and a slim echo of the
case metadata (without `content` to keep the response small).

```bash
oldp-ingestor lookup ingest --provider ris --doc-id KORE615402026
```

Idempotency:

- A 409 from OLDP (case already exists) is **not** an error — the
  response is `status: "ok"` with `already_exists: true`. A retrying
  agent that doesn't track its own state can safely re-call
  `ingest` for the same `doc_id`.

### `lookup batch`

Works through a worklist of decisions, for example the decisions that
citations in OLDP point to but OLDP does not hold.

```bash
oldp-ingestor --state-dir state lookup batch --input missing.jsonl

# One provider, at most 25 lookups, slower pacing
oldp-ingestor --state-dir state lookup batch --input missing.jsonl \
    --provider ris --limit 25 --request-delay 2

# Dry run: write the cases as files instead of posting them
oldp-ingestor --sink json-file --output-dir out --state-dir /tmp/dry \
    lookup batch --input missing.jsonl
```

The worklist is JSON Lines, one decision per line (`-` reads stdin;
blank lines and lines starting with `#` are skipped):

```json
{"court": "BGH", "file_number": "VI ZR 127/14"}
{"court": "ovgsn", "file_number": "6 D 4/26", "date": "2026-09-28"}
{"provider": "eu", "file_number": "C-131/12", "date": "2014-05-13"}
```

| Field | Meaning |
|---|---|
| `file_number` | Aktenzeichen as cited. Required unless `ecli` is given. |
| `ecli` | ECLI, used with providers that search by it (`ris`, `eu`). |
| `court` | OLDP court code, slug or name (`BGH`, `olg-stuttgart`, `Oberlandesgericht Stuttgart`). Picks the provider and filters the candidates. |
| `date` | Decision date (`YYYY-MM-DD`). Only decisions of that date are ingested. |
| `provider` | Lookup provider to use instead of routing by `court`. |
| anything else | Kept and echoed in the result (`id`, `cite_count`, ...). |

Per item the batch

1. skips it if an earlier run settled it (see "State" below),
2. picks the first lookup provider whose courts include `court` (the
   courts come from the public OLDP courts API, as in `lookup providers`),
3. asks OLDP whether it already has a case of that court with that file
   number (and date, if given); if so the item is `exists` and no source
   is contacted. `--no-check-oldp` turns this off; it is also off with
   `--sink json-file`,
4. searches the provider and keeps the candidates that fit: a candidate
   whose court name is a name or alias of *another* OLDP court, or names
   another court type, is dropped; with a `date`, only that date is kept
   (a candidate without a date is fetched and checked afterwards),
5. skips candidates whose `source_url` is already in
   `delivered_<provider>.json`, the state the cron runs keep,
6. fetches the rest, validates them like the `cases` command and posts
   them (`409` counts as `exists`).

Without a `date` every decision under the file number is ingested (a
judgment and the order that preceded it, or for `eu` the judgment and the
Advocate General's opinion). More than `--max-per-item` (3) candidates
are not ingested but reported as `ambiguous`; so are candidates of
several courts when the item names no court.

Outcome per item:

| Status | Meaning | Next run |
|---|---|---|
| `ingested` | at least one decision was created | skipped |
| `exists` | OLDP already had it | skipped |
| `not_found` | the source has no such decision (or only of another court or date) | asked again after `--retry-after-days` (90) |
| `ambiguous` | several candidates and no way to choose | same |
| `unavailable` | listed, but the document could not be retrieved or read | same |
| `invalid` | not a query the provider takes, or the fetched case failed validation | same |
| `no_provider` | no lookup provider covers the court | same |
| `error` | upstream, network or OLDP API failure | retried |

Options: `--provider` (repeatable; items of other providers are left for
another run), `--limit` (stop after this many items were sent to a
provider; skipped items do not count), `--request-delay` (default 1.0 s),
`--write-delay`, `--max-per-item`, `--retry-after-days`,
`--max-provider-errors` (default 3: after that many errors in a row the
provider is dropped for the rest of the run, and at once when its host
trips the circuit breaker), `--no-check-oldp`. The global `--proxy`,
`--max-rpm` and `--state-dir` apply as usual.

stdout is one JSON object, the run summary:

```json
{
  "status": "ok",
  "counts": {"items": 12, "ingested": 5, "exists": 2, "not_found": 3,
             "no_provider": 1, "skipped_done": 1},
  "providers": {"ris": {"ingested": 3, "not_found": 2}, "by": {"ingested": 2}},
  "disabled_providers": {},
  "state_file": "state/lookup_batch.jsonl"
}
```

Further counts: `duplicates` (same item twice in the worklist),
`skipped_done` / `skipped_recent` (settled, or answered within the
waiting period), `other_provider` (excluded by `--provider`),
`over_limit` (left over by `--limit`), `deferred` (left over because the
provider was dropped). Exit code `0` = every processed item got an
answer, `1` = `partial` (errors, or a provider was dropped), `2` = the
worklist or the courts API could not be read. Progress is logged per
item on stderr.

#### State

With `--state-dir` (env `OLDP_STATE_DIR`) every outcome is appended to
`<state-dir>/lookup_batch.jsonl`: the item, status, provider, reason,
document ids and time. The file is the result log and the memory of the
next run. An item is recognised by court (or provider), file number,
ECLI and date, ignoring spacing and case; its last line counts. Without a
state dir a rerun asks the sources for everything again.

The batch reads and extends the same `delivered_<provider>.json` files as
the cron runs (see `docs/politeness.md`), so a decision the daily run
already delivered is not downloaded again, and the other way round. Do
not run a batch for a provider while that provider's cron job is
running: both rewrite the file.

Requests per item that reaches a provider (search + fetch):

| Provider | Requests |
|---|---|
| `ris` | 1 + 2 |
| `nrw`, `ns` | 1 + 1 |
| `juris-*` | 1 + 1 page loads (browser) |
| `by` | 1 + 1 (two more once per run for the session) |
| `sn-ovg`, `sn-verfgh` | 1 + 1 |
| `sn` | 1 + 2 page loads (the fetch repeats the search to click the row) |
| `hb` | 0 + up to 2; the listings (one or two pages per court, five courts) are read once per run |
| `eu` | 1 + 1 (+1 if EUR-Lex has no German text and CELLAR is tried) |

## Agent loop

A typical agent flow when OLDP signals "couldn't resolve this citation":

1. `lookup providers` (once per session, cache locally) — agent learns
   which provider covers which court.
2. Parse citation → `(court, file_number, date)` or `ecli`.
3. Pick provider by mapping court → providers' `courts` array.
4. `lookup search` against the chosen provider; pick a candidate by
   date proximity and exact AZ.
5. `lookup ingest` for the picked `doc_id`.

If step 4 returns `not_found`, the agent can fall back to a second
provider (e.g. RIS → juris federal mirror) or report back to OLDP.

## Provider coverage

| Provider | Cost | Keys | Covered courts | Upstream search |
|---|---|---|---|---|
| `ris` | low | `file_number`, `ecli`, `court` | 7 federal courts (BGH/BFH/BVerwG/BAG/BSG/BPatG/BVerfG) | API filters `fileNumber` / `ecli` |
| `nrw` | medium | `file_number` | all Nordrhein-Westfalen courts (227) | Aktenzeichen form field |
| `ns` | medium | `file_number` | all Niedersachsen courts (129) | quoted phrase search |
| `juris-bb` | high | `file_number` | Berlin + Brandenburg | portal search box |
| `juris-hh` | high | `file_number` | Hamburg | portal search box |
| `juris-mv` | high | `file_number` | Mecklenburg-Vorpommern | portal search box |
| `juris-rlp` | high | `file_number` | Rheinland-Pfalz | portal search box |
| `juris-sa` | high | `file_number` | Sachsen-Anhalt | portal search box |
| `juris-sh` | high | `file_number` | Schleswig-Holstein | portal search box |
| `juris-bw` | high | `file_number` | Baden-Württemberg | portal search box |
| `juris-sl` | high | `file_number` | Saarland | portal search box |
| `juris-he` | high | `file_number` | Hessen | portal search box |
| `juris-th` | high | `file_number` | Thüringen | portal search box |
| `by` | medium | `file_number` | all Bayern courts | Aktenzeichen form field |
| `hb` | medium | `file_number`, `court` | OLG, OVG, VG, LAG, StGH Bremen | none: the listings are read and matched locally |
| `sn-ovg` | medium | `file_number` | Sächsisches OVG | `akz` form field |
| `sn-verfgh` | medium | `file_number` | VerfGH Sachsen | `akz` form field (first file number of a decision only) |
| `sn` | high | `file_number`, `court` | OLG Dresden and the Saxon LG/AG on ESAMOSplus | Aktenzeichen form field (browser) |
| `eu` | medium | `file_number`, `ecli` | EuGH, EuG, EuGöD | SPARQL on the CELEX id / ECLI |

Court totals are resolved at runtime against the OLDP courts API and
will track whatever OLDP currently knows. The order of the table is the
routing order of `lookup batch`.

`rii` has no lookup: it publishes the same federal decisions as `ris`,
whose API answers a file-number query in one request, while the RII
search needs a browser session.

## Adding a new provider

1. Have the provider class inherit from `LookupMixin` (declared in
   `src/oldp_ingestor/providers/lookup.py`).
2. Declare `LOOKUP_CAPABILITY = LookupCapability(...)` with the
   keys it accepts and either a `court_types` list or a `state_ids`
   list (or both) describing the OLDP court coverage.
3. Implement `lookup_search` — one upstream request, return candidate
   dicts with `doc_id`, `court_name`, `file_number`, `date`, `ecli`,
   `type`, `snippet`. Return only exact matches: compare with
   `file_number_matches()` from `providers/lookup.py`, since the
   upstream searches match by prefix or substring. `lookup batch`
   relies on this and does not compare file numbers again.
4. Implement `lookup_fetch` — one upstream request, return a case dict
   identical in shape to what `iter_cases` yields (so `lookup ingest`
   can reuse the existing OLDP sink). It must work in a new process,
   from the `doc_id` alone. If the metadata only exists in the result
   list, put what is needed to find the row again into the id and keep
   the row with `_remember_lookup_entry()` so that a fetch right after
   the search costs no second search.
5. Implement `lookup_source_url(doc_id)` if the case's `source_url` can
   be told from the id without a request. `lookup batch` uses it to skip
   documents listed in `delivered_<provider>.json` before fetching them.
6. Add an entry to `_LOOKUP_PROVIDERS` in `cli_lookup.py`. Its position
   is the routing priority of `lookup batch`.
7. Tests: parser hermetic test + capability validation + at least one
   `lookup_search` exact-match path.
