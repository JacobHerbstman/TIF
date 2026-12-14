# parse_council_journals_tif

## Purpose

Extracts pre-2010 Chicago TIF legislation (1984–2010) directly from the freshly downloaded City Council Journals of the Proceedings (`download_council_journals`), matching the spending-channel and amendment taxonomy of the post-2010 eLMS pipeline (`private_rda`, `public_iga`, `sbif`, `tif_admin_or_plan`; in-flight substitutes vs. post-passage RDA amendments vs. TIF district/plan extensions; introduction-to-passage lags).

## Inputs

- `input/council_journal_pdf_manifest.csv` (from `download_council_journals`)
- `input/journal_pdfs/` (symlink to `download_council_journals/output/journal_pdfs`)
- `input/portal_tif_crosswalk.parquet` (from `build_portal_tif_crosswalk`, for cross-checking pre-2010 funded projects)
- `input/elms_tif_amendment_parsed.parquet` (from `parse_rda_amendments`, for resolving post-2010 amendments back to pre-2010 Journal parent RDAs)

## Outputs

- `output/journal_tif_pages.parquet` — compact page-level cache of all TIF-relevant pages across 1984–2010 Council Journals (keyed by `journal_id`, `pdf_page`)
- `output/council_journal_scan_summary.csv` — per-meeting scan audit (total pages, TIF-flagged pages, Committee on Finance TOC detection)
- `output/journal_tif_ordinances.parquet` — discrete pre-2010 TIF legislative actions (introductions, committee passages, substitutes, post-passage RDA amendments, TIF district designations/extensions, extracted caps/dates/addresses/PINs, and pre-2010 intro-to-passage lags)
