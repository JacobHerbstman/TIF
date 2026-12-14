# download_council_journals

## Purpose

Fresh, reproducible acquisition of Chicago City Council Journals of the Proceedings (1984–2010) directly from the Office of the City Clerk website (`chicityclerk.com`), covering the pre-eLMS TIF era from Chicago's first TIF district (1984) through the start of eLMS (Dec 2010).

## Inputs

- Live Office of the City Clerk Journals archive (`https://www.chicityclerk.com/legislation-records/journals-and-reports/journals-proceedings`)

## Outputs

- `output/council_journal_manifest.csv` — complete paginated meeting index (1984–2010) with meeting dates, meeting types, document titles, public PDF URLs, and deterministic `journal_id` keys
- `output/council_journal_index_requests.csv` — per-year/per-page request log confirming pagination completeness
- `output/journal_pdfs/*.pdf` — verified raw City Council Journal PDFs (directory justified to isolate ~600 raw binary PDFs)
- `output/council_journal_pdf_manifest.csv` — integrity and provenance manifest (HTTP status, bytes, page count, selectable-text check, SHA-256, retrieval date)
