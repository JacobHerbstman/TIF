# setwd("tasks/download_council_journals/code")
# Scrapes the official Chicago City Clerk Journals of the Proceedings archive (1984-2010),
# following Drupal pagination (?field_year_value=<val>&page=<p>) on every year so years with
# >25 meetings are never truncated.
# Outputs:
#   ../output/council_journal_manifest.csv
#   ../output/council_journal_index_requests.csv
journals_base_url <- "https://www.chicityclerk.com/legislation-records/journals-and-reports/journals-proceedings"
target_years <- 1984L:2010L

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

fetch_html_page <- function(url, query = list()) {
  req <- httr2::request(url) |>
    httr2::req_user_agent("ChicagoTIFResearch/1.0 (academic research)") |>
    httr2::req_timeout(60) |>
    httr2::req_retry(
      max_tries = 6,
      is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
      backoff = function(attempt) 3 * attempt
    )
  if (length(query) > 0L) {
    req <- do.call(httr2::req_url_query, c(list(.req = req), query))
  }
  resp <- httr2::req_perform(req)
  list(
    url = resp$url,
    status = httr2::resp_status(resp),
    html = httr2::resp_body_string(resp)
  )
}

parse_meeting_date <- function(title_txt, pdf_url, yr) {
  # Primary: MM/DD/YYYY or M/D/YYYY in document title
  m <- str_match(title_txt, "\\b([0-9]{1,2})/([0-9]{1,2})/((?:19|20)[0-9]{2})\\b")
  if (!is.na(m[1, 1])) {
    d <- suppressWarnings(as.Date(sprintf("%s-%02d-%02d", m[1, 4], as.integer(m[1, 2]), as.integer(m[1, 3]))))
    if (!is.na(d)) return(d)
  }
  # Secondary: Month DD, YYYY in title
  m2 <- str_match(
    title_txt,
    "(?i)\\b(January|February|March|April|May|June|July|August|September|October|November|December)\\s+([0-9]{1,2}),?\\s+((?:19|20)[0-9]{2})\\b"
  )
  if (!is.na(m2[1, 1])) {
    d <- suppressWarnings(as.Date(paste(m2[1, 2], m2[1, 3], m2[1, 4]), format = "%B %d %Y"))
    if (!is.na(d)) return(d)
  }
  # Fallback: MMDDYY or YYYY_MM_DD in URL filename
  fn <- basename(sub("\\?.*$", "", pdf_url))
  m3 <- str_match(fn, "((?:19|20)[0-9]{2})[_-]?([0-9]{2})[_-]?([0-9]{2})")
  if (!is.na(m3[1, 1])) {
    d <- suppressWarnings(as.Date(sprintf("%s-%s-%s", m3[1, 2], m3[1, 3], m3[1, 4])))
    if (!is.na(d)) return(d)
  }
  m4 <- str_match(fn, "^([0-9]{2})([0-9]{2})([0-9]{2})")
  if (!is.na(m4[1, 1])) {
    yy <- as.integer(m4[1, 4])
    full_yr <- if (yy >= 70L) 1900L + yy else 2000L + yy
    d <- suppressWarnings(as.Date(sprintf("%04d-%s-%s", full_yr, m4[1, 2], m4[1, 3])))
    if (!is.na(d)) return(d)
  }
  as.Date(NA)
}

classify_meeting_type <- function(title_txt, pdf_url) {
  x <- tolower(paste(title_txt, basename(sub("\\?.*$", "", pdf_url))))
  case_when(
    grepl("special|sp\\.pdf", x) ~ "special",
    grepl("reconvened|adjourned", x) ~ "reconvened",
    grepl("budget|annual\\s+appropriation", x) ~ "budget",
    grepl("regular", x) ~ "regular",
    TRUE ~ "regular"
  )
}

# --- 1. Discover year filter values from landing page ---
landing <- fetch_html_page(journals_base_url)
stopifnot(landing$status == 200L)
doc_land <- xml2::read_html(landing$html)

opt_nodes <- xml2::xml_find_all(doc_land, "//select[@name='field_year_value']/option")
year_map <- tibble(
  filter_value = xml2::xml_attr(opt_nodes, "value"),
  label = str_squish(xml2::xml_text(opt_nodes))
) |>
  mutate(year = suppressWarnings(as.integer(str_extract(label, "\\b(19|20)[0-9]{2}\\b")))) |>
  filter(!is.na(year), nzchar(filter_value)) |>
  distinct(year, .keep_all = TRUE)

missing_years <- setdiff(target_years, year_map$year)
if (length(missing_years) > 0L) {
  stop("Missing target years on City Clerk site: ", paste(missing_years, collapse = ", "))
}
year_map <- year_map |>
  filter(year %in% target_years) |>
  arrange(year)

cat(sprintf("Discovered filter values for all %d target years (%d-%d).\n",
  nrow(year_map), min(year_map$year), max(year_map$year)))

# --- 2. Scrape every year across all pagination pages ---
all_rows <- list()
req_logs <- list()
row_idx <- 0L
log_idx <- 0L

for (i in seq_len(nrow(year_map))) {
  yr <- year_map$year[i]
  fval <- year_map$filter_value[i]
  seen_urls_yr <- character()
  page_num <- 0L

  repeat {
    res <- fetch_html_page(journals_base_url, query = list(field_year_value = fval, page = page_num))
    stopifnot(res$status == 200L)
    doc <- xml2::read_html(res$html)

    tr_nodes <- xml2::xml_find_all(doc, "//table//tbody/tr")
    if (length(tr_nodes) == 0L) tr_nodes <- xml2::xml_find_all(doc, "//table//tr[td]")

    page_rows <- 0L
    new_urls_page <- 0L

    for (tr in tr_nodes) {
      a_nodes <- xml2::xml_find_all(tr, ".//a[@href]")
      hrefs <- str_squish(xml2::xml_attr(a_nodes, "href"))
      pdf_href <- hrefs[grepl("\\.pdf(\\?|$)", hrefs, ignore.case = TRUE)][1]
      if (is.na(pdf_href) || !nzchar(pdf_href)) next

      row_text <- str_squish(xml2::xml_text(tr))
      if (!grepl("journal|proceedings", row_text, ignore.case = TRUE)) next

      title_node <- xml2::xml_find_first(tr, ".//td[contains(@class, 'views-field-title')]")
      doc_title <- if (!inherits(title_node, "xml_missing")) {
        str_squish(xml2::xml_text(title_node))
      } else {
        row_text
      }
      pdf_href_enc <- gsub(" ", "%20", pdf_href, fixed = TRUE)
      pdf_url <- if (grepl("^https?://", pdf_href_enc, ignore.case = TRUE)) {
        pdf_href_enc
      } else {
        xml2::url_absolute(pdf_href_enc, journals_base_url)
      }

      page_rows <- page_rows + 1L
      if (pdf_url %in% seen_urls_yr) next
      seen_urls_yr <- c(seen_urls_yr, pdf_url)
      new_urls_page <- new_urls_page + 1L

      row_idx <- row_idx + 1L
      all_rows[[row_idx]] <- tibble(
        year = as.integer(yr),
        year_filter_value = fval,
        source_page = as.integer(page_num),
        document_title = doc_title,
        meeting_date = parse_meeting_date(doc_title, pdf_url, yr),
        meeting_type = classify_meeting_type(doc_title, pdf_url),
        pdf_url = pdf_url
      )
    }

    log_idx <- log_idx + 1L
    req_logs[[log_idx]] <- tibble(
      request_id = log_idx,
      year = as.integer(yr),
      page = as.integer(page_num),
      url = res$url,
      http_status = as.integer(res$status),
      n_rows_page = as.integer(page_rows),
      n_new_urls = as.integer(new_urls_page),
      retrieved_on = Sys.Date()
    )

    # Check if next page link exists (Drupal pager uses page=<page_num + 1>)
    pager_hrefs <- xml2::xml_attr(xml2::xml_find_all(doc, "//a[contains(@href, 'page=')]"), "href")
    next_pat <- paste0("page=", page_num + 1L, "(&|$)")
    has_next <- any(grepl(next_pat, pager_hrefs)) && new_urls_page > 0L

    if (!has_next) break
    page_num <- page_num + 1L
    if (page_num > 20L) stop("Unexpected pagination depth > 20 on year ", yr)
  }

  cat(sprintf("  %d: %d unique PDFs across %d page(s)\n", yr, length(seen_urls_yr), page_num + 1L))
}

manifest <- bind_rows(all_rows) |>
  distinct(pdf_url, .keep_all = TRUE) |>
  arrange(year, meeting_date, meeting_type, document_title, pdf_url) |>
  mutate(
    date_tag = if_else(!is.na(meeting_date), format(meeting_date, "%Y-%m-%d"), paste0(year, "-unknown")),
    base_key = paste0(date_tag, "_", meeting_type)
  ) |>
  mutate(
    dup_seq = row_number(),
    dup_n = n(),
    .by = base_key
  ) |>
  mutate(
    journal_id = if_else(dup_n == 1L, base_key, sprintf("%s_%02d", base_key, dup_seq)),
    pdf_filename = paste0(journal_id, ".pdf")
  ) |>
  select(journal_id, year, year_filter_value, source_page, meeting_date, meeting_type,
    document_title, pdf_url, pdf_filename)

req_log_df <- bind_rows(req_logs)

stopifnot(nrow(manifest) >= 500L)
stopifnot(!anyDuplicated(manifest$journal_id))
stopifnot(!anyDuplicated(manifest$pdf_url))
stopifnot(all(grepl("^https?://", manifest$pdf_url)))
stopifnot(sum(is.na(manifest$meeting_date)) == 0L)

cat(sprintf("Scraped %d unique City Council Journal PDFs (%d-%d).\n",
  nrow(manifest), min(manifest$year), max(manifest$year)))

SaveData(req_log_df, "request_id", "../output/council_journal_index_requests.csv")
SaveData(manifest, "journal_id", "../output/council_journal_manifest.csv")
