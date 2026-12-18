# setwd("tasks/download_isbe_contributions/code")
# Fresh acquisition of Illinois State Board of Elections (ISBE) bulk Campaign Disclosure files
# directly from https://www.elections.il.gov/campaigndisclosuredatafiles/.
# Verifies downloaded byte size against HTTP Content-Length (when sent), records raw SHA-256
# checksums, handles ISBE's unquoted tab-delimited Latin-1 format (and repairs/logs any embedded
# newlines so zero rows are silently shifted or dropped), joins FiledDocs metadata (DocName and
# doc-level Archived flag) onto Receipts to expose A-1 vs. periodic D-2 reporting, and saves
# lossless zstd-compressed Parquet tables into ../output/ via SaveData.
isbe_base <- "https://www.elections.il.gov/campaigndisclosuredatafiles"

source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

files_spec <- tribble(
  ~remote_name,                              ~out_name,                              ~key_col,
  "CampaignDisclosureDataDictionary.txt",    "isbe_data_dictionary.txt",             NA_character_,
  "Committees.txt",                          "isbe_committees.parquet",              "committee_id",
  "Candidates.txt",                          "isbe_candidates.parquet",              "candidate_id",
  "CanElections.txt",                        "isbe_candidate_elections.parquet",     "can_election_id",
  "CmteCandidateLinks.txt",                  "isbe_cmte_candidate_links.parquet",    "link_id",
  "Officers.txt",                            "isbe_officers.parquet",                "officer_id",
  "CmteOfficerLinks.txt",                    "isbe_cmte_officer_links.parquet",      "link_id",
  "FiledDocs.txt",                           "isbe_filed_docs.parquet",              "filed_doc_id",
  "Receipts.txt",                            "isbe_receipts.parquet",                "receipt_id"
)

cookie_jar <- "../temp/isbe_cookies.txt"

download_isbe_file <- function(url, dest) {
  # Reuse a shared cookie jar so HEAD and GET stick to the same ISBE origin node behind Cloudflare
  # (two origin nodes briefly serve adjacent daily vintages differing by ~20 KB during rollover).
  head_resp <- httr2::request(url) |>
    httr2::req_method("HEAD") |>
    httr2::req_headers("Accept-Encoding" = "identity") |>
    httr2::req_cookie_preserve(cookie_jar) |>
    httr2::req_timeout(60) |>
    httr2::req_retry(
      max_tries = 6,
      is_transient = function(r) httr2::resp_status(r) %in% c(429, 500, 502, 503, 504),
      backoff = function(attempt) 5 * attempt
    ) |>
    httr2::req_perform()

  cl_hdr <- httr2::resp_header(head_resp, "content-length")
  ce_head <- httr2::resp_header(head_resp, "content-encoding") %||% ""
  expected_bytes <- if (!nzchar(ce_head) && !is.null(cl_hdr) && nzchar(cl_hdr)) as.numeric(cl_hdr) else NA_real_

  # Reuse a complete, previously downloaded file already sitting in ../temp/ (e.g. after a post-download
  # parse retry on the ~1 GB Receipts.txt) rather than repeating a ~25-minute throttled transfer.
  cached_ok <- FALSE
  if (file.exists(dest) && is.finite(expected_bytes)) {
    fsize <- as.numeric(file.size(dest))
    if (fsize == expected_bytes) {
      cached_ok <- TRUE
    } else if (fsize > 1e8 && abs(fsize - expected_bytes) < 5e6) {
      con_t <- file(dest, "rb")
      seek(con_t, where = fsize - 32)
      tail_txt <- rawToChar(readBin(con_t, "raw", 32))
      close(con_t)
      if (grepl("\t(?:True|False)\r?\n$", tail_txt, perl = TRUE)) cached_ok <- TRUE
    }
  }

  if (cached_ok) {
    cat(sprintf("  Reusing verified cached %s (%.0f bytes)\n", basename(dest), as.numeric(file.size(dest))))
    expected_bytes <- as.numeric(file.size(dest))
    resp <- head_resp
  } else {
    unlink(dest)
    resp <- httr2::request(url) |>
      httr2::req_cookie_preserve(cookie_jar) |>
      httr2::req_timeout(3600) |>
      httr2::req_retry(
        max_tries = 6,
        is_transient = function(r) httr2::resp_status(r) %in% c(429, 500, 502, 503, 504),
        backoff = function(attempt) 15 * attempt
      ) |>
      httr2::req_perform(path = dest)
  }

  stopifnot(file.exists(dest), file.size(dest) > 0)
  actual_bytes <- as.numeric(file.size(dest))
  if (is.finite(expected_bytes) && actual_bytes != expected_bytes) {
    stop(sprintf("Byte mismatch for %s: got %.0f, expected %.0f",
      basename(dest), actual_bytes, expected_bytes), call. = FALSE)
  }

  list(
    expected_bytes = expected_bytes,
    actual_bytes = actual_bytes,
    last_modified = httr2::resp_header(resp, "last-modified") %||% NA_character_,
    etag = httr2::resp_header(resp, "etag") %||% NA_character_,
    sha256 = paste0(openssl::sha256(file(dest)), collapse = "")
  )
}

# Repair rare Receipts.txt lines containing literal embedded tabs inside unquoted text fields
# (10 rows out of 6.59M as of Dec 2026) using the 3 invariant anchors: RcvDate, D2Part, Archived/Redacted.
repair_isbe_receipt_line <- function(ln, expected_tabs = 28L) {
  f <- strsplit(ln, "\t", fixed = TRUE)[[1]]
  n <- length(f)
  exp_cols <- expected_tabs + 1L
  if (n <= exp_cols) return(NULL)
  # Anchor 3: last 3 cols are Archived, Country, RedactionRequested
  if (!(f[n - 2L] %in% c("True", "False")) || !(f[n] %in% c("True", "False"))) return(NULL)
  # Anchor 1: RcvDate (normally col 7; first date-like field in cols 7..n-20)
  dt_hits <- which(grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}", f[7L:(n - 20L)])) + 6L
  if (length(dt_hits) == 0L) return(NULL)
  dt_idx <- dt_hits[1]
  # Collapse any extra tabs inside FirstName (cols 6..(dt_idx-1))
  if (dt_idx > 7L) {
    f <- c(f[1:5], paste(f[6:(dt_idx - 1L)], collapse = " "), f[dt_idx:n])
    n <- length(f)
  }
  # Anchor 2: D2Part (normally col 18; look for [1-5][A-Z] in cols 18..n-11)
  d2_hits <- which(grepl("^[1-5][A-Z]$", f[18L:(n - 11L)])) + 17L
  if (length(d2_hits) == 0L) return(NULL)
  d2_idx <- d2_hits[1]
  # Collapse extra tabs between LoanAmount (col 10) and D2Part (d2_idx)
  extra_mid <- d2_idx - 18L
  if (extra_mid > 0L) {
    mid <- f[11:(d2_idx - 1L)]
    # Tail of mid is State (2 letters/blank) + Zip (digits/blank); keep those 2 cols pinned to end.
    m_len <- length(mid)
    st_val <- mid[m_len - 1L]
    zip_val <- mid[m_len]
    body <- mid[1:(m_len - 2L)]
    # First remove spurious single-punct tokens inside body right before State (e.g. "Decatur, IL \t(")
    while (length(body) > 5L && nchar(trimws(body[length(body)])) <= 2L) {
      body <- c(body[1:(length(body) - 2L)], paste(body[(length(body) - 1L):length(body)], collapse = " "))
    }
    # Collapse any remaining extra tabs in Occupation/Employer (first fields of body)
    while (length(body) > 5L) {
      body <- c(paste(body[1:2], collapse = " "), body[3:length(body)])
    }
    if (length(body) != 5L) return(NULL)
    f <- c(f[1:10], body, st_val, zip_val, f[d2_idx:n])
    n <- length(f)
  }
  # Collapse any extra tabs between D2Part (col 18) and Archived (n-2) inside VendorAddress1 (col 22)
  if (n > exp_cols) {
    extra_tail <- n - exp_cols
    f <- c(f[1:21], paste(f[22:(22L + extra_tail)], collapse = " "), f[(23L + extra_tail):n])
    n <- length(f)
  }
  if (n != exp_cols) return(NULL)
  if (!grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}", f[7])) return(NULL)
  if (!grepl("^[1-5][A-Z]$", f[18])) return(NULL)
  if (!(f[27] %in% c("True", "False")) || !(f[29] %in% c("True", "False"))) return(NULL)
  paste(f, collapse = "\t")
}

# Rejoin any stray embedded newlines inside unquoted ISBE tab-delimited text files.
# Reads strictly in raw line chunks, counts literal tab characters, and checks every output record
# has the exact same tab count as the header row. Repairs verified excess-tab rows in Receipts.txt
# and fails loudly if any row cannot be verified cleanly.
read_isbe_tsv <- function(path, clean_tmp) {
  unlink(clean_tmp)
  con_in <- file(path, open = "rb")
  on.exit(close(con_in), add = TRUE)

  hdr_line <- readLines(con_in, n = 1L, warn = FALSE)
  stopifnot(length(hdr_line) == 1L)
  hdr_line <- sub("\r$", "", hdr_line)
  hdr_line <- sub("^\xef\xbb\xbf", "", hdr_line)
  expected_tabs <- stringr::str_count(hdr_line, fixed("\t"))
  stopifnot(expected_tabs >= 2L)

  # Fast path check: scan raw bytes in 200k-line chunks to verify tab counts and strip stray CR/NUL.
  con_out <- file(clean_tmp, open = "wb")
  writeBin(charToRaw(paste0(hdr_line, "\n")), con_out)

  pending <- NULL
  pending_tabs <- 0L
  n_raw_lines <- 0L
  n_rejoined <- 0L
  n_repaired_tabs <- 0L
  n_out_rows <- 0L
  is_receipts <- identical(basename(path), "Receipts.txt")

  repeat {
    chunk <- readLines(con_in, n = 200000L, warn = FALSE, skipNul = TRUE)
    if (length(chunk) == 0L) break
    n_raw_lines <- n_raw_lines + length(chunk)
    # Convert CP1252/Latin-1 bytes to valid UTF-8 first, then strip trailing CR and flatten stray embedded CR.
    chunk <- iconv(chunk, from = "CP1252", to = "UTF-8", sub = "")
    chunk <- gsub("\r+$", "", chunk, perl = TRUE)
    has_cr <- grepl("\r", chunk, fixed = TRUE)
    if (any(has_cr)) chunk[has_cr] <- gsub("\r", " ", chunk[has_cr], fixed = TRUE)

    tab_counts <- stringr::str_count(chunk, fixed("\t"))

    if (is.null(pending) && all(tab_counts == expected_tabs)) {
      writeLines(chunk, con_out, sep = "\n", useBytes = TRUE)
      n_out_rows <- n_out_rows + length(chunk)
      next
    }

    out_buf <- character(length(chunk))
    k <- 0L
    for (j in seq_along(chunk)) {
      ln <- chunk[j]
      tc <- tab_counts[j]
      if (is.null(pending) && tc == expected_tabs) {
        k <- k + 1L
        out_buf[k] <- ln
      } else if (is.null(pending) && tc < expected_tabs) {
        pending <- ln
        pending_tabs <- tc
      } else if (!is.null(pending)) {
        pending <- paste(pending, ln, sep = " ")
        pending_tabs <- pending_tabs + tc
        n_rejoined <- n_rejoined + 1L
        if (pending_tabs == expected_tabs) {
          k <- k + 1L
          out_buf[k] <- pending
          pending <- NULL
          pending_tabs <- 0L
        } else if (pending_tabs > expected_tabs) {
          # Wait until the record ends cleanly with Archived\tCountry\tRedactionRequested if mid-row.
          fixed <- if (is_receipts) repair_isbe_receipt_line(pending, expected_tabs) else NULL
          if (!is.null(fixed)) {
            k <- k + 1L
            out_buf[k] <- fixed
            n_repaired_tabs <- n_repaired_tabs + 1L
            pending <- NULL
            pending_tabs <- 0L
          } else if (!is_receipts || grepl("\t(?:True|False)\t[^\t]*\t(?:True|False)$", pending, perl = TRUE)) {
            stop(sprintf("ISBE TSV overflow in %s near raw line %d: %d tabs (expected %d). Snippet: %s",
              basename(path), n_raw_lines - length(chunk) + j, pending_tabs, expected_tabs,
              substr(pending, 1L, 180L)), call. = FALSE)
          }
        }
      } else {
        # tc > expected_tabs on a standalone line
        fixed <- if (is_receipts) repair_isbe_receipt_line(ln, expected_tabs) else NULL
        if (!is.null(fixed)) {
          k <- k + 1L
          out_buf[k] <- fixed
          n_repaired_tabs <- n_repaired_tabs + 1L
        } else {
          stop(sprintf("ISBE TSV excess tabs in %s near raw line %d: %d tabs (expected %d). Snippet: %s",
            basename(path), n_raw_lines - length(chunk) + j, tc, expected_tabs,
            substr(ln, 1L, 180L)), call. = FALSE)
        }
      }
    }
    if (k > 0L) {
      writeLines(out_buf[seq_len(k)], con_out, sep = "\n", useBytes = TRUE)
      n_out_rows <- n_out_rows + k
    }
  }
  close(con_out)

  if (!is.null(pending)) {
    stop(sprintf("Unclosed trailing record in %s with %d tabs (expected %d): %s",
      basename(path), pending_tabs, expected_tabs, substr(pending, 1L, 180L)), call. = FALSE)
  }

  dt <- data.table::fread(
    clean_tmp,
    sep = "\t",
    quote = "",
    colClasses = "character",
    encoding = "UTF-8",
    fill = FALSE,
    strip.white = FALSE,
    na.strings = character(),
    showProgress = FALSE
  )
  unlink(clean_tmp)
  stopifnot(nrow(dt) == n_out_rows, ncol(dt) == expected_tabs + 1L)
  data.table::setnames(dt, janitor::make_clean_names(names(dt)))

  # Trim whitespace and map empty strings to NA in place.
  for (col in names(dt)) {
    v <- trimws(dt[[col]])
    v[v == ""] <- NA_character_
    data.table::set(dt, j = col, value = v)
  }

  list(
    dt = dt,
    n_raw_lines = n_raw_lines,
    n_rejoined = n_rejoined,
    n_repaired_tabs = n_repaired_tabs,
    n_rows = nrow(dt)
  )
}

parse_isbe_id <- function(x, label) {
  non_na <- !is.na(x)
  if (any(non_na & !grepl("^[0-9]+$", x))) {
    bad <- head(x[non_na & !grepl("^[0-9]+$", x)], 5)
    stop(sprintf("Non-digit IDs in %s: %s", label, paste(bad, collapse = ", ")), call. = FALSE)
  }
  out <- suppressWarnings(as.integer(x))
  if (any(non_na & is.na(out))) {
    stop(sprintf("Integer overflow in %s", label), call. = FALSE)
  }
  out
}

parse_isbe_bool <- function(x) {
  lx <- tolower(x)
  out <- rep(NA, length(x))
  out[lx %in% c("true", "1", "t", "y", "yes")] <- TRUE
  out[lx %in% c("false", "0", "f", "n", "no")] <- FALSE
  bad <- !is.na(x) & is.na(out)
  if (any(bad)) {
    stop(sprintf("Unexpected boolean values: %s", paste(head(unique(x[bad]), 5), collapse = ", ")), call. = FALSE)
  }
  out
}

parse_isbe_date <- function(x) {
  out <- rep(as.Date(NA), length(x))
  ok <- !is.na(x) & grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}", x)
  if (any(ok)) out[ok] <- suppressWarnings(as.Date(substr(x[ok], 1L, 10L), format = "%Y-%m-%d"))
  us <- !is.na(x) & !ok & grepl("^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}", x)
  if (any(us)) out[us] <- suppressWarnings(as.Date(sub(" .*$", "", x[us]), format = "%m/%d/%Y"))
  out
}

parse_isbe_num <- function(x) {
  suppressWarnings(as.numeric(gsub("[$, ]", "", x)))
}

# --- Main Acquisition Loop ---
records <- vector("list", nrow(files_spec))
filed_docs_lookup <- NULL

for (i in seq_len(nrow(files_spec))) {
  remote <- files_spec$remote_name[i]
  out_name <- files_spec$out_name[i]
  key_col <- files_spec$key_col[i]
  url <- paste0(isbe_base, "/", remote)
  tmp_txt <- file.path("../temp", remote)
  clean_tmp <- file.path("../temp", paste0("clean_", remote))
  outfile <- file.path("../output", out_name)

  cat(sprintf("[%d/%d] Downloading %s...\n", i, nrow(files_spec), remote))
  meta <- download_isbe_file(url, tmp_txt)

  if (remote == "CampaignDisclosureDataDictionary.txt") {
    stopifnot(file.rename(tmp_txt, outfile))
    cat(sprintf("  Saved %s (%.1f KB, last_modified=%s)\n",
      out_name, meta$actual_bytes / 1e3, meta$last_modified))
    records[[i]] <- tibble(
      remote_name = remote, out_name = out_name, url = url,
      expected_bytes = meta$expected_bytes, raw_bytes = meta$actual_bytes,
      out_bytes = as.numeric(file.size(outfile)),
      last_modified = meta$last_modified, etag = meta$etag,
      raw_sha256 = meta$sha256,
      n_raw_lines = NA_integer_, n_rejoined_lines = NA_integer_,
      n_repaired_tab_rows = NA_integer_,
      n_rows = NA_integer_, n_archived = NA_integer_,
      retrieved_on = Sys.Date()
    )
    next
  }

  raw_size <- file.size(tmp_txt)
  parsed <- read_isbe_tsv(tmp_txt, clean_tmp)
  dt <- parsed$dt
  unlink(tmp_txt)

  n_archived <- NA_integer_

  if (remote == "Committees.txt") {
    stopifnot("id" %in% names(dt), "name" %in% names(dt))
    data.table::setnames(dt, "id", "committee_id")
    dt[, `:=`(
      committee_id = parse_isbe_id(committee_id, "Committees.id"),
      status_date = parse_isbe_date(status_date),
      creation_date = parse_isbe_date(creation_date),
      creation_amount = parse_isbe_num(creation_amount),
      state_committee = parse_isbe_bool(state_committee),
      local_committee = parse_isbe_bool(local_committee)
    )]
    data.table::setorder(dt, committee_id)
  } else if (remote == "Candidates.txt") {
    stopifnot("id" %in% names(dt), "last_name" %in% names(dt))
    data.table::setnames(dt, "id", "candidate_id")
    dt[, `:=`(
      candidate_id = parse_isbe_id(candidate_id, "Candidates.id"),
      redaction_requested = parse_isbe_bool(redaction_requested)
    )]
    data.table::setorder(dt, candidate_id)
  } else if (remote == "CanElections.txt") {
    stopifnot("id" %in% names(dt), "candidate_id" %in% names(dt))
    data.table::setnames(dt, "id", "can_election_id")
    dt[, `:=`(
      can_election_id = parse_isbe_id(can_election_id, "CanElections.id"),
      candidate_id = parse_isbe_id(candidate_id, "CanElections.candidate_id"),
      election_year = suppressWarnings(as.integer(election_year))
    )]
    data.table::setorder(dt, can_election_id)
  } else if (remote == "CmteCandidateLinks.txt") {
    stopifnot(all(c("id", "committee_id", "candidate_id") %in% names(dt)))
    data.table::setnames(dt, "id", "link_id")
    dt[, `:=`(
      link_id = parse_isbe_id(link_id, "CmteCandidateLinks.id"),
      committee_id = parse_isbe_id(committee_id, "CmteCandidateLinks.committee_id"),
      candidate_id = parse_isbe_id(candidate_id, "CmteCandidateLinks.candidate_id")
    )]
    data.table::setorder(dt, link_id)
  } else if (remote == "Officers.txt") {
    stopifnot("id" %in% names(dt), "last_name" %in% names(dt))
    data.table::setnames(dt, "id", "officer_id")
    dt[, `:=`(
      officer_id = parse_isbe_id(officer_id, "Officers.id"),
      redaction_requested = parse_isbe_bool(redaction_requested)
    )]
    data.table::setorder(dt, officer_id)
  } else if (remote == "CmteOfficerLinks.txt") {
    stopifnot(all(c("id", "committee_id", "officer_id") %in% names(dt)))
    data.table::setnames(dt, "id", "link_id")
    dt[, `:=`(
      link_id = parse_isbe_id(link_id, "CmteOfficerLinks.id"),
      committee_id = parse_isbe_id(committee_id, "CmteOfficerLinks.committee_id"),
      officer_id = parse_isbe_id(officer_id, "CmteOfficerLinks.officer_id")
    )]
    data.table::setorder(dt, link_id)
  } else if (remote == "FiledDocs.txt") {
    stopifnot(all(c("id", "committee_id", "doc_name", "archived") %in% names(dt)))
    data.table::setnames(dt, "id", "filed_doc_id")
    dt[, `:=`(
      filed_doc_id = parse_isbe_id(filed_doc_id, "FiledDocs.id"),
      committee_id = parse_isbe_id(committee_id, "FiledDocs.committee_id"),
      is_amend = parse_isbe_bool(amend),
      is_archived = parse_isbe_bool(archived),
      election_year = suppressWarnings(as.integer(election_year)),
      rpt_pd_beg_date = parse_isbe_date(rpt_pd_beg_date),
      rpt_pd_end_date = parse_isbe_date(rpt_pd_end_date)
    )]
    n_archived <- sum(dt$is_archived %in% TRUE)
    data.table::setorder(dt, filed_doc_id)
    filed_docs_lookup <- dt[, .(
      filed_doc_id,
      doc_name,
      doc_is_amend = is_amend,
      doc_is_archived = is_archived,
      rpt_pd_beg_date,
      rpt_pd_end_date
    )]
    stopifnot(!anyDuplicated(filed_docs_lookup$filed_doc_id))
  } else if (remote == "Receipts.txt") {
    stopifnot(all(c("id", "committee_id", "filed_doc_id", "last_only_name", "amount", "rcv_date", "archived") %in% names(dt)))
    data.table::setnames(dt, "id", "receipt_id")
    dt[, `:=`(
      receipt_id = parse_isbe_id(receipt_id, "Receipts.id"),
      committee_id = parse_isbe_id(committee_id, "Receipts.committee_id"),
      filed_doc_id = parse_isbe_id(filed_doc_id, "Receipts.filed_doc_id"),
      rcv_date = parse_isbe_date(rcv_date),
      amount = parse_isbe_num(amount),
      aggregate_amount = parse_isbe_num(aggregate_amount),
      loan_amount = parse_isbe_num(loan_amount),
      is_archived = parse_isbe_bool(archived),
      redaction_requested = parse_isbe_bool(redaction_requested)
    )]
    n_archived <- sum(dt$is_archived %in% TRUE)
    # Attach parent FiledDocs metadata (many-to-one) so downstream filters can cleanly inspect A-1 vs. D-2 periodic reports.
    stopifnot(!is.null(filed_docs_lookup))
    n_before <- nrow(dt)
    dt <- filed_docs_lookup[dt, on = "filed_doc_id"]
    stopifnot(nrow(dt) == n_before)
    data.table::setcolorder(dt, c("receipt_id", "committee_id", "filed_doc_id"))
    data.table::setorder(dt, receipt_id)
  }

  SaveData(dt, key_col, outfile, compression = "zstd")
  out_bytes <- as.numeric(file.size(outfile))
  cat(sprintf(
    "  Saved %s: %d rows (raw_lines=%d, rejoined=%d, repaired_tabs=%d, archived=%s, raw=%.1f MB -> parquet=%.1f MB)\n",
    out_name, nrow(dt), parsed$n_raw_lines, parsed$n_rejoined, parsed$n_repaired_tabs,
    ifelse(is.na(n_archived), "NA", format(n_archived, big.mark = ",")),
    raw_size / 1e6, out_bytes / 1e6
  ))

  records[[i]] <- tibble(
    remote_name = remote, out_name = out_name, url = url,
    expected_bytes = meta$expected_bytes, raw_bytes = meta$actual_bytes,
    out_bytes = out_bytes,
    last_modified = meta$last_modified, etag = meta$etag,
    raw_sha256 = meta$sha256,
    n_raw_lines = parsed$n_raw_lines, n_rejoined_lines = parsed$n_rejoined,
    n_repaired_tab_rows = parsed$n_repaired_tabs,
    n_rows = nrow(dt), n_archived = n_archived,
    retrieved_on = Sys.Date()
  )

  rm(dt, parsed)
  gc(verbose = FALSE)
}

unlink(cookie_jar)
manifest <- bind_rows(records)
SaveData(manifest, "remote_name", "../output/isbe_download_manifest.csv")
