# BY — Gesetze Bayern (Bavarian Courts)

## Portal

- **URL**: https://www.gesetze-bayern.de
- **Name**: Gesetze Bayern — Bayerische Rechtsprechung
- **Technology**: Server-rendered HTML with session-based search, ZIP/XML archives
- **Authentication**: None required

## Architecture

`ScraperBaseClient` -> `ByCaseProvider`

The provider navigates a session-based search interface, downloads per-document
ZIP archives containing XML with structured metadata and content.

## Search

1. POST to `/Search/Filter/DOKTYP/rspr` to initialise a search session (cookies)
2. GET `/Search/Page/{page}` for paginated result pages
3. Extract document IDs via regex: `/Content/Document/(.*?)`

## Document Retrieval

Each document is a ZIP archive downloaded from:

```
/Content/Zip/{doc_id}
```

The ZIP contains an XML file encoded as **ISO-8859-1**. The provider decodes it
to UTF-8 and updates the XML encoding declaration before parsing with lxml.

## Field Mappings

Metadata from `//metadaten/`, content from `//textdaten/`:

| XML Field | OLDP Field | Notes |
|---|---|---|
| `gericht/gertyp` + `gerort` | `court_name` | Concatenated |
| `doktyp` | `type` | Expanded: Bes->Beschluss, Urt->Urteil, Ent->Entscheidung |
| `entsch-datum` | `date` | Already YYYY-MM-DD format |
| `aktenzeichen` | `file_number` | Court file number |
| `leitsatz` | `abstract` | Optional (guiding principle) |
| `titelzeile` | `title` | Optional (tags stripped) |

Content is assembled from the same XML sections as RII:

| XML Tag | Content |
|---|---|
| `tenor` | Operative part |
| `tatbestand` | Facts |
| `entschgruende` | Reasoning |
| `gruende` | Grounds (alternative) |
| `abwmeinung` | Dissenting opinion |
| `sonstlt` | Other long text |

## Pagination

- 1-indexed pages (`/Search/Page/1`, `/Search/Page/2`, ...)
- Session-based: the search session must be initialised first via POST
- Stops when a page returns no document IDs

## Usage

```bash
# Fetch 10 Bavarian court cases
oldp-ingestor -v cases --provider by --limit 10

# Via deployment script
bash dev-deployment/ingest.sh cases by
```

## Date Filtering

Date filtering is server-side via POST to `/Search` with ASP.NET form fields:

- `SearchFields.DatumVon` — start date (DD.MM.YYYY, converted from ISO)
- `SearchFields.DatumBis` — end date (DD.MM.YYYY, converted from ISO)

The POST also includes a `__RequestVerificationToken` (ASP.NET CSRF token)
extracted from the search form HTML. The server returns only results matching
the requested date range.

## Coverage Count

`count_cases(date_from, date_to)` (used by `oldp-ingestor coverage`) runs the
same search as the ingestion (`/Search/Filter/DOKTYP/rspr`, then the CSRF
token and `POST /Search` with `DatumVon`/`DatumBis` when dates are given) and
reads the hit list header `4146 Treffer in 4146 Gerichtsentscheidungen`
(2-3 requests, no paging). "keine Übereinstimmungen gefunden" yields 0; a page
with neither raises. The search state lives in the server-side session, so the
session cookies are cleared before each count.

Caveat: counts every listed decision, including ones the ingestor may skip
(empty content, parse failures).

Live check (2026-12-03): 2024 → 4,146 vs. OLDP 3,592 (`court__state=4`); all
dates → 27,424 vs. 18,232.

## Known Quirks

- **ISO-8859-1 encoding**: The XML inside the ZIP is ISO-8859-1 encoded. The
  provider must re-encode to UTF-8 and patch the `encoding="..."` declaration
  before parsing. Failure to do this causes lxml errors on German special
  characters (umlauts, eszett).
- **Session cookies**: Search requires an active session. The provider POSTs to
  the filter endpoint first to establish cookies.
- **Empty content**: Cases with no text content sections are skipped.

## Lookup by file number

`lookup search --provider by --file-number "102 Sch 126/26"` posts the same
search form with `SearchFields.Aktenzeichen` and no dates. The field matches
by prefix, so the hit list (`li.hitlistItem`: `p.hltitel` = "<court>:
<headline>" with the link to `/Content/Document/<id>`, `p.hlSubTitel` =
"Beschluss vom 15.12.2026 – 102 Sch 126/26 e") is filtered to the exact file
number. Bavarian courts append ` e` to the numbers of electronic files;
citations usually leave it out, so both spellings match. Only the first page
of hits is read.

The document id is the gesetze-bayern.de id (`Y-300-Z-BECKRS-B-2026-N-34143`);
`lookup fetch` downloads `/Content/Zip/<id>` like the regular run. The first
search of a process costs three requests (filter, token, search), later ones
one: a new POST replaces the previous search of the session and the token
stays valid.
