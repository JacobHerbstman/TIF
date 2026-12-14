# setwd("tasks/parse_council_journals_tif/code")
# Scans every freshly downloaded 1984-2010 Chicago City Council Journal PDF in memory via
# pdftotext (splitting on form-feed \f) using 6 parallel workers, and caches ONLY TIF-relevant
# pages (plus 1-page leading context for committee/ordinance headers) into one compact Parquet
# table so downstream pre-2010 ordinance parsing iterates in seconds without writing hundreds of
# thousands of tiny text files to disk.
# Outputs:
#   ../output/journal_tif_pages.parquet
#   ../output/council_journal_scan_summary.csv
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

manifest <- read_csv("../input/council_journal_pdf_manifest.csv", show_col_types = FALSE) |>
  arrange(meeting_date, journal_id)

# Pre-1993 Illinois TIF statute was Ill. Rev. Stat. ch. 24, par. 11-74.4;
# post-1993 recodified as 65 ILCS 5/11-74.4.
tif_page_re <- paste0(
  "(?i)(tax\\s+increment|redevelopment\\s+project\\s+area|",
  "special\\s+tax\\s+allocation\\s+fund|incremental\\s+taxes|",
  "11-74\\.4|redevelopment\\s+agreement|",
  "small\\s+business\\s+improvement|\\bsbif\\b|tifworks|tif-?nip)"
)

extract_printed_page <- function(page_txt) {
  lines <- str_split(page_txt, "\r?\n")[[1]]
  head_lines <- trimws(head(lines[nzchar(trimws(lines))], 4L))
  if (length(head_lines) == 0L) return(NA_integer_)
  # Chicago Council Journals print the continuous session page number (e.g. "87145" or "1234")
  # at the top left/right of each page, often standalone or next to the meeting date.
  for (ln in head_lines) {
    m_only <- str_match(ln, "^([0-9]{1,6})$")
    if (!is.na(m_only[1, 2])) {
      v <- suppressWarnings(as.integer(m_only[1, 2]))
      if (!is.na(v) && v >= 1L && v <= 250000L && !(v >= 1980L && v <= 2015L)) return(v)
    }
    m_edge <- str_match(ln, "^([0-9]{3,6})\\s+[A-Z]|\\s+([0-9]{3,6})$")
    cand <- coalesce(m_edge[1, 2], m_edge[1, 3])
    if (!is.na(cand)) {
      v <- suppressWarnings(as.integer(cand))
      if (!is.na(v) && v >= 1L && v <= 250000L && !(v >= 1980L && v <= 2015L)) return(v)
    }
  }
  NA_integer_
}

parse_toc_finance_page <- function(first_pages) {
  toc_txt <- paste(head(first_pages, 6L), collapse = "\n")
  m <- str_match(toc_txt, "(?i)Committee\\s+On\\s+Finance[^0-9\\n]{0,40}\\n?\\s*[^0-9\\n]{0,20}([0-9]{2,6})")
  if (!is.na(m[1, 2])) return(suppressWarnings(as.integer(m[1, 2])))
  NA_integer_
}

scan_one_journal <- function(idx) {
  row <- manifest[idx, ]
  pdf_file <- file.path("../input/journal_pdfs", row$pdf_filename)
  stopifnot(file.exists(pdf_file))

  raw_lines <- suppressWarnings(system2("pdftotext", c(pdf_file, "-"), stdout = TRUE, stderr = FALSE))
  full_str <- paste(raw_lines, collapse = "\n")
  pages <- str_split(full_str, "\f")[[1]]
  # Drop trailing empty element produced by final form feed
  if (length(pages) > 0L && !nzchar(trimws(pages[length(pages)]))) {
    pages <- pages[-length(pages)]
  }
  n_pg <- length(pages)
  if (n_pg == 0L) {
    return(list(
      summary = tibble(
        journal_id = row$journal_id, year = as.integer(row$year),
        meeting_date = row$meeting_date, meeting_type = row$meeting_type,
        pdf_pages = as.integer(row$pdf_pages), extracted_pages = 0L,
        n_tif_hit_pages = 0L, n_cached_pages = 0L, finance_toc_page = NA_integer_
      ),
      pages = tibble()
    ))
  }

  fin_toc_pg <- parse_toc_finance_page(pages)
  is_hit <- grepl(tif_page_re, pages, perl = TRUE)
  # Keep every TIF hit page plus 1 leading page before a new TIF run (captures section/committee headers)
  keep <- is_hit
  hit_idx <- which(is_hit)
  if (length(hit_idx) > 0L) {
    lead_idx <- pmax(1L, hit_idx - 1L)
    keep[lead_idx] <- TRUE
  }
  keep_idx <- which(keep)

  if (length(keep_idx) > 0L) {
    printed_pgs <- vapply(pages[keep_idx], extract_printed_page, integer(1))
    page_tbl <- tibble(
      journal_id = row$journal_id,
      year = as.integer(row$year),
      meeting_date = row$meeting_date,
      meeting_type = row$meeting_type,
      pdf_page = as.integer(keep_idx),
      printed_page = printed_pgs,
      is_direct_tif_hit = is_hit[keep_idx],
      finance_toc_page = fin_toc_pg,
      page_text = pages[keep_idx]
    )
  } else {
    page_tbl <- tibble()
  }

  summary_tbl <- tibble(
    journal_id = row$journal_id,
    year = as.integer(row$year),
    meeting_date = row$meeting_date,
    meeting_type = row$meeting_type,
    pdf_pages = as.integer(row$pdf_pages),
    extracted_pages = as.integer(n_pg),
    n_tif_hit_pages = as.integer(sum(is_hit)),
    n_cached_pages = as.integer(length(keep_idx)),
    finance_toc_page = fin_toc_pg
  )

  list(summary = summary_tbl, pages = page_tbl)
}

n_journals <- nrow(manifest)
n_workers <- min(6L, max(1L, parallel::detectCores(logical = FALSE) - 1L))
cat(sprintf("Indexing TIF pages across %d Council Journals (%d-%d) using %d workers...\n",
  n_journals, min(manifest$year), max(manifest$year), n_workers))

# Process in chunks of 60 journals to keep memory bounded and print progress
chunk_size <- 60L
chunks <- split(seq_len(n_journals), ceiling(seq_len(n_journals) / chunk_size))
sum_parts <- vector("list", length(chunks))
pg_parts <- vector("list", length(chunks))

for (c_idx in seq_along(chunks)) {
  idxs <- chunks[[c_idx]]
  res <- parallel::mclapply(idxs, scan_one_journal, mc.cores = n_workers)
  sum_parts[[c_idx]] <- bind_rows(lapply(res, `[[`, "summary"))
  pg_parts[[c_idx]] <- bind_rows(lapply(res, `[[`, "pages"))
  cat(sprintf("  Chunk %d/%d (%d-%d): %d TIF hit pages (%d cached with header buffer)\n",
    c_idx, length(chunks), min(idxs), max(idxs),
    sum(sum_parts[[c_idx]]$n_tif_hit_pages),
    nrow(pg_parts[[c_idx]])))
}

scan_summary <- bind_rows(sum_parts) |> arrange(meeting_date, journal_id)
tif_pages <- bind_rows(pg_parts) |> arrange(meeting_date, journal_id, pdf_page)

cat(sprintf("Indexed %d journals (%d total pages): cached %d TIF/context pages across %d meetings.\n",
  nrow(scan_summary), sum(scan_summary$extracted_pages),
  nrow(tif_pages), n_distinct(tif_pages$journal_id)))

SaveData(scan_summary, "journal_id", "../output/council_journal_scan_summary.csv")
SaveData(tif_pages, c("journal_id", "pdf_page"), "../output/journal_tif_pages.parquet")
