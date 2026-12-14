# setwd("tasks/parse_council_journals_tif/code")
# Parses cached 1984-2010 Chicago City Council Journal TIF pages (../output/journal_tif_pages.parquet)
# into discrete pre-2010 TIF legislative actions (../output/journal_tif_ordinances.parquet):
#   - Committee report passages (Committee on Finance, plus TIF actions in Housing/Economic Dev)
#   - Mayoral introductions / referrals (COMMUNICATIONS, ETC.)
# Uses the same spending-channel taxonomy (private_rda, public_iga, sbif, tif_admin_or_plan)
# and three-way amendment distinction (in-flight substitutes vs. post-passage RDA amendments vs.
# TIF district/plan amendments) as the post-2010 eLMS tables, links passages back to prior
# introductions to measure pre-2010 legislative delays, and links pre-2010 Journal passages to
# pre-2010 Portal projects and post-2010 eLMS amendments.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")
source("../../shared/code/normalize_chicago_address.R")
source("../../shared/code/extract_rda_timelines.R")

# Read via DuckDB to avoid Arrow's 100 MB Thrift footer string-statistics limit on 45k full-page texts
con <- DBI::dbConnect(duckdb::duckdb())
pages_df <- as_tibble(DBI::dbGetQuery(
  con,
  "SELECT * FROM read_parquet('../output/journal_tif_pages.parquet') ORDER BY meeting_date, journal_id, pdf_page"
))
DBI::dbDisconnect(con, shutdown = TRUE)

# --- Shared parsing helpers (aligned with parse_rda_amendments.R) ---
parse_us_date <- function(x) {
  if (is.na(x) || !nzchar(trimws(x))) return(as.Date(NA))
  s <- str_squish(gsub("[.,]", " ", x))
  d <- suppressWarnings(as.Date(s, format = "%B %d %Y"))
  if (is.na(d)) d <- suppressWarnings(as.Date(s, format = "%b %d %Y"))
  if (is.na(d)) d <- suppressWarnings(as.Date(s, format = "%m/%d/%Y"))
  if (!is.na(d) && (d < as.Date("1980-01-01") || d > as.Date("2050-12-31"))) return(as.Date(NA))
  d
}

parse_dollar_amount <- function(num_str, mult_str = NA_character_) {
  if (is.na(num_str) || !nzchar(num_str)) return(NA_real_)
  val <- suppressWarnings(as.numeric(gsub(",", "", num_str)))
  if (!is.finite(val)) return(NA_real_)
  mult <- tolower(coalesce(mult_str, ""))
  if (grepl("million", mult)) val <- val * 1e6
  if (grepl("thousand", mult)) val <- val * 1e3
  if (val < 5000 || val > 2e9) return(NA_real_)
  val
}

date_re <- "(?:January|February|March|April|May|June|July|August|September|October|November|December)\\s+[0-9]{1,2},?\\s+(?:19|20)[0-9]{2}"
dollar_re <- "\\$\\s*([0-9]{1,3}(?:,[0-9]{3})+(?:\\.[0-9]{1,2})?|[0-9]+(?:\\.[0-9]{1,2})?)(?:\\s*(million|thousand))?"
pin_re <- "\\b[0-3][0-9]-[0-3][0-9]-[1-5][0-9]{2}-[0-9]{3}(?:-[0-9]{4})?\\b"
addr_re <- paste0(
  "\\b([0-9]{1,5}(?:\\s*(?:-|AND|,)\\s*[0-9]{1,5}){0,3}\\s+",
  "(?:North|South|East|West|[NSEW]\\.?\\s+)\\s*",
  "[A-Z0-9][A-Za-z0-9'. -]{1,30}?\\s+",
  "(?:Avenue|Ave\\.?|Street|St\\.?|Road|Rd\\.?|Boulevard|Blvd\\.?|Drive|Dr\\.?|",
  "Place|Pl\\.?|Court|Ct\\.?|Parkway|Pkwy\\.?|Terrace|Ter\\.?|Highway|Hwy\\.?|Lane|Ln\\.?|Way|Broadway))\\b"
)

# Remove Journal running headers, OCR variants ("JOURNAL-CHY COUNCIL-CfflCAGO",
# "REPORTS OF C O M M I T T E E S", "(Continued from page ...)"), and standalone dates/page numbers.
strip_journal_headers <- function(txt) {
  txt <- gsub("<<<PAGE_BREAK>>>", "\n", txt, fixed = TRUE)
  lines <- str_split(txt, "\r?\n")[[1]]
  header_re <- paste0(
    "^\\s*(?:",
    "[0-9]{1,6}\\s*|",
    "(?:[0-9]{1,6}\\s+)?J\\s*O\\s*U\\s*R\\s*N\\s*A\\s*L[-— .]+.*|",
    "(?:[0-9]{1,6}\\s+)?R\\s*E\\s*P\\s*O\\s*R\\s*T\\s*S\\s+O\\s*F\\s+C\\s*O\\s*M.*|",
    "(?:[0-9]{1,6}\\s+)?C\\s*O\\s*M\\s*M\\s*U\\s*N\\s*I\\s*C\\s*A\\s*T\\s*I\\s*O\\s*N\\s*S.*|",
    "(?:[0-9]{1,6}\\s+)?(?:REGULAR|SPECIAL|RECONVENED)\\s+MEETING.*|",
    "\\(\\s*Continued\\s+(?:from|on)\\s+page\\s+[0-9, ]+\\s*\\).*|",
    "CHICAGO,\\s+[A-Z][a-z]+\\s+[0-9]{1,2},?\\s*(?:19|20)[0-9]{2}[.,]?\\s*|",
    "To\\s+the\\s+President\\s+and\\s+Members\\s+of\\s*the\\s+City\\s+Council:?\\s*|",
    "COMMITTEE\\s+ON\\s+(?:FINANCE|HOUSING|BUDGET|ECONOMIC|ZONING|TRANSPORTATION)[A-Z ,&.-]{0,40}\\.?\\s*|",
    "[0-9]{1,2}/[0-9]{1,2}/[0-9]{2,4}\\s*(?:[0-9]{1,6})?\\s*|",
    "(?:January|February|March|April|May|June|July|August|September|October|November|December)\\s+[0-9]{1,2},?\\s+(?:19|20)[0-9]{2}\\s*",
    ")$"
  )
  keep <- !grepl(header_re, lines, ignore.case = TRUE, perl = TRUE)
  paste(lines[keep], collapse = "\n")
}

# Locate the start offset (in pre_txt) and clean string of the ALL-CAPS (1987-2010) or
# Title-Case "Authority Granted..." (1984-1986) headline immediately preceding a committee report.
# Returns list(title = <chr or NA>, start_offset = <int offset inside pre_txt, or nchar(pre_txt)+1L>).
find_preceding_headline <- function(pre_txt) {
  n_ch <- nchar(pre_txt)
  if (n_ch == 0L) return(list(title = NA_character_, start_offset = 1L))

  # Split pre_txt into lines while tracking each line's exact character start offset in pre_txt
  raw_lines <- str_split(pre_txt, "\n")[[1]]
  line_starts <- integer(length(raw_lines))
  acc <- 1L
  for (k in seq_along(raw_lines)) {
    line_starts[k] <- acc
    acc <- acc + nchar(raw_lines[k]) + 1L
  }

  is_noise_line <- function(s) {
    s <- trimws(s)
    if (!nzchar(s)) return(TRUE)
    grepl(
      paste0(
        "^(?:<<<PAGE_BREAK>>>|[0-9]{1,6}|",
        "J\\s*O\\s*U\\s*R\\s*N\\s*A\\s*L[-— .]+.*|",
        "R\\s*E\\s*P\\s*O\\s*R\\s*T\\s*S\\s+O\\s*F\\s+C\\s*O\\s*M.*|",
        "\\(\\s*Continued\\s+(?:from|on)\\s+page.*|",
        "CHICAGO,\\s+[A-Z][a-z]+\\s+[0-9]{1,2}.*|",
        "To\\s+the\\s+President\\s+and\\s+Members.*|",
        "COMMITTEE\\s+ON\\s+(?:FINANCE|HOUSING|BUDGET|ECONOMIC|ZONING|TRANSPORTATION)[A-Z ,&.-]{0,40}\\.?|",
        "TIF/RPA|",
        "[0-9]{1,2}/[0-9]{1,2}/[0-9]{2,4})$"
      ),
      s, ignore.case = TRUE, perl = TRUE
    )
  }

  # 1. Check 1984-1986 Title-Case summary heading right before "submitted a report recommending"
  non_noise_idx <- which(!vapply(raw_lines, is_noise_line, logical(1)))
  if (length(non_noise_idx) == 0L) return(list(title = NA_character_, start_offset = n_ch + 1L))
  tail_idx <- tail(non_noise_idx, 4L)
  tail_str <- str_squish(paste(trimws(raw_lines[tail_idx]), collapse = " "))
  m_84 <- str_match(tail_str, "((?:Authority\\s+Granted|Approval\\s+Granted|Execution\\s+of|Authorization\\s+for|Designation\\s+of|Amendment\\s+of)[^.]{8,260}\\.)$")
  if (!is.na(m_84[1, 2])) {
    hd <- str_squish(m_84[1, 2])
    # Find earliest line in tail_idx containing the opening word of the heading
    first_word <- str_extract(hd, "^[A-Za-z]+")
    hit_ln <- tail_idx[grepl(first_word, raw_lines[tail_idx], fixed = TRUE)][1]
    off <- if (!is.na(hit_ln)) line_starts[hit_ln] else line_starts[tail_idx[1]]
    return(list(title = substr(hd, 1L, 450L), start_offset = off))
  }

  # 2. Walk backward over non-noise lines collecting the ALL-CAPS headline block
  n_nn <- length(non_noise_idx)
  start_pos <- n_nn + 1L
  for (p in seq(n_nn, max(1L, n_nn - 18L), by = -1L)) {
    ln <- trimws(raw_lines[non_noise_idx[p]])
    if (grepl("^\\[S?P?[O0R][0-9]{4}-[0-9]+", ln)) {
      start_pos <- p
      next
    }
    letters_only <- gsub("[^A-Za-z]", "", ln)
    if (nchar(letters_only) == 0L) {
      if (start_pos <= n_nn) break else next
    }
    upper_share <- nchar(gsub("[^A-Z]", "", letters_only)) / nchar(letters_only)
    if (upper_share >= 0.72 && !grepl("^(WHEREAS|SECTION\\s+[0-9]|EXHIBIT\\s+[A-Z]|CHICAGO,|OFFICE\\s+OF\\s+THE\\s+MAYOR|TO\\s+THE\\s+HONORABLE|RESPECTFULLY\\s+SUBMITTED|EDWARD\\s+M\\.|RICHARD\\s+M\\.|LEGEND|SITE\\s+P|SCALE:|TIF\\s+BOUNDARY|BOUNDARY\\s+LINE)", ln)) {
      start_pos <- p
    } else if (start_pos <= n_nn) {
      break
    } else if (p <= n_nn - 2L) {
      break
    }
  }
  if (start_pos > n_nn) return(list(title = NA_character_, start_offset = n_ch + 1L))
  kept_lines <- trimws(raw_lines[non_noise_idx[start_pos:n_nn]])
  hd <- str_squish(paste(kept_lines, collapse = " "))
  hd <- str_squish(gsub("\\[[A-Za-z0-9, -]+\\]$", "", hd))
  if (grepl("^(?:LEGEND|SITE\\s+P|SCALE:|\\.L\\.\\.X|TIF\\s+BOUNDARY|BOUNDARY\\s+)", hd, ignore.case = TRUE)) {
    hd <- sub("^.*?(?=(?:DESIGNATION\\s+OF|AUTHORIZATION\\s+FOR|EXECUTION\\s+OF|AMENDMENT\\s+OF|APPROVAL\\s+FOR|INTERGOVERNMENTAL\\s+AGREEMENT))", "", hd, perl = TRUE)
    hd <- str_squish(hd)
  }
  if (nchar(hd) < 10L) return(list(title = NA_character_, start_offset = n_ch + 1L))
  list(title = substr(hd, 1L, 450L), start_offset = line_starts[non_noise_idx[start_pos]])
}

# Fallback subject title from the Committee on Finance report sentence when the printed headline
# is missing (e.g., mid-1990s Journals where long ordinances were continued out of order).
extract_committee_report_subject <- function(body_txt) {
  win <- str_squish(gsub("<<<PAGE_BREAK>>>", " ", substr(body_txt, 1L, min(2000L, nchar(body_txt))), fixed = TRUE))
  m <- str_match(
    win,
    "(?i)having\\s+had\\s+under\\s+consideration\\s+((?:an?\\s+(?:proposed\\s+)?(?:substitute\\s+)?(?:ordinance|communication|order|resolution)|several\\s+ordinances)[^.;]{10,360}?)(?=,?\\s+(?:having\\s+had\\s+the\\s+same|begs\\s+leave|recommends))"
  )
  if (!is.na(m[1, 2])) return(substr(str_squish(m[1, 2]), 1L, 380L))
  m2 <- str_match(win, "(?i)recommend(?:ing|s)?\\s+that\\s+(?:the\\s+City\\s+Council|Your\\s+Honorable\\s+Body)\\s+(?:pass|adopt|approve)\\s+([^.;]{12,300})")
  if (!is.na(m2[1, 2])) return(substr(str_squish(m2[1, 2]), 1L, 380L))
  NA_character_
}

# Strict TIF substance regex (same legal authority standards as post-2010 build_elms_tif_tables.R)
tif_substance_re <- paste0(
  "(?i)(tax\\s+increment\\s+allocation\\s+redevelopment\\s+act|",
  "11-74\\.4|special\\s+tax\\s+allocation\\s+fund|incremental\\s+taxes|",
  "tax\\s+increment\\s+financing|tax\\s+increment\\s+(?:note|bond|revenue|redevelopment|allocation|district|area|funds|assistance)|",
  "redevelopment\\s+project\\s+area|small\\s+business\\s+improvement|\\bsbif\\b|tifworks|tif-?nip|",
  "\\bT\\.?I\\.?F\\.?\\s+(?:fund|funds|assistance|district|area|note|dollars|ordinance|program|financing))"
)
tif_statute_strict_re <- "(?i)tax\\s+increment\\s+allocation\\s+redevelopment\\s+act|11-74\\.4|special\\s+tax\\s+allocation\\s+fund|incremental\\s+taxes|tax\\s+increment\\s+financing"
non_tif_headline_re <- "(?i)settlement\\s+agreement|report\\s+of\\s+settlements|class\\s+6\\(b\\)|class\\s+7\\(?[abc]?\\)?|class\\s+l\\b|payroll|check\\s+cashing|damage\\s+to\\s+vehicle|workers'?\\s+compensation|personal\\s+injury|special\\s+service\\s+area|honorary\\s+street|condominium\\s+refuse|senior\\s+citizen\\s+sewer"

# --- 1. Extract Committee Report Passages AND Introductions per Journal ---
# OCR-tolerant committee anchor catches "foUowing", "followdng", "follovring", "Conimittee", "Finemce", "subinitted"
comm_anchor_re <- paste0(
  "(?i)(?:The\\s+(C[a-z]{1,2}(?:mm|ni|nu|nm|rr?u|in)itt[ec]e\\s+on\\s+[A-Za-z ,&.-]{3,55}?)\\s+",
  "sub[a-z]{2,6}ed\\s+(?:the\\s+fo[a-zA-Z]{2,8}ng\\s+report\\s*:?|a\\s+report\\s+recommending)|",
  "Your\\s+(C[a-z]{1,2}(?:mm|ni|nu|nm|rr?u|in)itt[ec]e\\s+on\\s+Fin[a-z]{2,5})\\s*,?\\s+having\\s+had\\s+under\\s+consideration)"
)
# OCR-tolerant referral anchor catches Re/erred, Refened, Refemed, Refen-ed, fle/erred, ije/erred, be/erred, /deferred
ref_anchor_re <- paste0(
  "(?m)^\\s*(?:(?:[Rr][ec]|[Ff][lf]?[ec]|[Ii][Jj][eg]|[BbHhSs][ec]|/?[Dd][ec])?[f/]?e[rnmuv/-]{1,4}e(?:d|ci|cz|cf)|",
  "re-?referred|/?referred)\\s*[-–—~]+\\s*([A-Z][A-Z0-9,./'&()\\s-]{10,})"
)

normalize_committee_name <- function(x) {
  s <- str_squish(coalesce(x, "Committee on Finance"))
  s <- gsub("(?i)C[a-z]{1,2}(?:mm|ni|nu|nm|rr?u|in)itt[ec]e", "Committee", s, perl = TRUE)
  s <- gsub("(?i)Fin[ae][nm]c?e", "Finance", s, perl = TRUE)
  s <- gsub("(?i)Reed\\s+Estate", "Real Estate", s, perl = TRUE)
  s <- gsub("(?i)emd\\s+Real", "and Real", s, perl = TRUE)
  s <- gsub("(?i)Govemment", "Government", s, perl = TRUE)
  sub("[.,;:]+$", "", s)
}

journal_ids <- unique(pages_df$journal_id)
pages_by_journal <- split(pages_df, pages_df$journal_id)

extract_one_journal <- function(jid) {
  jdf <- pages_by_journal[[jid]]
  jdf <- jdf[order(jdf$pdf_page), ]
  n_pg <- nrow(jdf)
  if (n_pg == 0L) return(list())

  # Group cached pages into contiguous page runs (gap <= 2 PDF pages stays in one run)
  gaps <- c(999L, diff(jdf$pdf_page))
  run_id <- cumsum(gaps > 2L)
  runs <- split(seq_len(n_pg), run_id)

  items <- list()
  item_k <- 0L

  for (r_idx in seq_along(runs)) {
    idxs <- runs[[r_idx]]
    sub_df <- jdf[idxs, ]
    pg_texts <- vapply(sub_df$page_text, strip_journal_headers, character(1))
    # Track character offsets for each page in the stitched run
    sep <- "\n<<<PAGE_BREAK>>>\n"
    stitched <- paste(pg_texts, collapse = sep)
    pg_starts <- integer(nrow(sub_df))
    pos_acc <- 1L
    for (p in seq_len(nrow(sub_df))) {
      pg_starts[p] <- pos_acc
      pos_acc <- pos_acc + nchar(pg_texts[p]) + nchar(sep)
    }

    char_to_pg_row <- function(ch_pos) {
      w <- which(pg_starts <= ch_pos)
      if (length(w) == 0L) 1L else max(w)
    }

    # --- A. Committee report anchors ---
    comm_locs <- str_locate_all(stitched, comm_anchor_re)[[1]]
    if (nrow(comm_locs) > 0L) {
      # Deduplicate paired "Committee on Finance submitted..." + "Your Committee on Finance, having had..."
      # that belong to the same committee report (within 550 chars)
      keep_c <- rep(TRUE, nrow(comm_locs))
      if (nrow(comm_locs) > 1L) {
        for (m in 2:nrow(comm_locs)) {
          if (comm_locs[m, 1] - comm_locs[m - 1L, 1] < 550L) keep_c[m] <- FALSE
        }
      }
      comm_locs <- comm_locs[keep_c, , drop = FALSE]
      n_comm <- nrow(comm_locs)

      # Pre-compute EVERY item's headline AND exact headline start offset in stitched BEFORE slicing bodies.
      # Cutting item m strictly BEFORE item (m+1)'s headline prevents non-TIF items (settlements,
      # Class 6(b), payroll orders) from absorbing the next item's TIF headline.
      pre_headlines <- vector("character", n_comm)
      hd_starts_in_stitched <- integer(n_comm)
      pre_txts <- vector("character", n_comm)

      for (m in seq_len(n_comm)) {
        st <- comm_locs[m, 1]
        pre_start <- max(1L, st - 1500L)
        if (m > 1L) pre_start <- max(pre_start, comm_locs[m - 1L, 2] + 1L)
        pt <- substr(stitched, pre_start, st - 1L)
        pre_txts[m] <- pt
        res_hd <- find_preceding_headline(pt)
        pre_headlines[m] <- res_hd$title
        hd_starts_in_stitched[m] <- min(st, pre_start + res_hd$start_offset - 1L)
      }

      for (m in seq_len(n_comm)) {
        st <- comm_locs[m, 1]
        # Strictly cut BEFORE the next item's headline (not its committee report line!)
        en <- if (m < n_comm) max(st, hd_starts_in_stitched[m + 1L] - 1L) else nchar(stitched)
        # Cap body scan at ~45,000 chars (~15 pages) so massive 100p TIF plans don't bloat memory
        body_end <- min(en, st + 45000L)
        pre_txt <- pre_txts[m]
        body_txt <- substr(stitched, st, body_end)
        anchor_txt <- substr(stitched, comm_locs[m, 1], comm_locs[m, 2])

        comm_raw <- str_match(anchor_txt, "(?i)(C[a-z]{1,2}(?:mm|ni|nu|nm|rr?u|in)itt[ec]e\\s+on\\s+[A-Za-z ,&.-]{3,55}?)(?:\\s+sub|,?\\s+having)")[1, 2]
        comm_clean <- normalize_committee_name(comm_raw)

        headline <- pre_headlines[m]
        if (is.na(headline)) headline <- extract_committee_report_subject(body_txt)
        clean_body_check <- gsub("<<<PAGE_BREAK>>>", " ", substr(body_txt, 1L, min(14000L, nchar(body_txt))), fixed = TRUE)

        # Guard against non-TIF items (lawsuit settlements, Cook County Class 6(b)/7 incentives, payroll, SSA):
        # check ONLY the headline and opening committee report paragraph (first 1,200 chars), never downstream
        # text that could belong to an adjacent unanchored ordinance.
        if (!is.na(headline) && grepl(non_tif_headline_re, headline, perl = TRUE)) {
          comm_para <- substr(clean_body_check, 1L, min(1200L, nchar(clean_body_check)))
          if (!grepl(tif_statute_strict_re, paste(headline, comm_para), perl = TRUE)) next
        }

        check_blob <- paste(coalesce(headline, ""), clean_body_check)
        if (!grepl(tif_substance_re, check_blob, perl = TRUE)) next

        # Exclude routine non-TIF Housing/Real Estate land sales that merely state a lot is "in the X TIF"
        # without authorizing TIF funds, a TIF RDA, TIF IGA, SBIF, or TIF plan/designation.
        is_finance <- grepl("finance", comm_clean, ignore.case = TRUE)
        if (!is_finance) {
          has_real_tif_action <- grepl(
            "(?i)redevelopment\\s+agreement|tax\\s+increment\\s+(?:financing|allocation|note|bond|funds|assistance)|incremental\\s+taxes|special\\s+tax\\s+allocation|small\\s+business\\s+improvement|redevelopment\\s+plan|redevelopment\\s+project\\s+area\\s+designation",
            check_blob, perl = TRUE
          )
          if (!has_real_tif_action) next
        }

        pg_r1 <- char_to_pg_row(st)
        pg_r2 <- char_to_pg_row(min(en, st + 20000L))
        # Also pull bracketed record number if present near headline (2008-2010 Journals)
        rec_tag <- str_extract(paste(substr(pre_txt, max(1L, nchar(pre_txt) - 250L), nchar(pre_txt)), substr(body_txt, 1L, 300L)), "\\bS?P?[O0](?:19|20)[0-9]{2}-[0-9]{1,6}\\b")
        if (!is.na(rec_tag)) rec_tag <- sub("^(S?P?)0((?:19|20)[0-9]{2}-)", "\\1O\\2", rec_tag, perl = TRUE)

        final_title <- if (!is.na(headline)) {
          headline
        } else {
          # Last-resort clean snippet (never raw running headers or PAGE_BREAK)
          substr(str_squish(gsub("<<<PAGE_BREAK>>>", " ", body_txt, fixed = TRUE)), 1L, 260L)
        }

        item_k <- item_k + 1L
        items[[item_k]] <- tibble(
          journal_id = jid,
          year = as.integer(sub_df$year[pg_r1]),
          meeting_date = sub_df$meeting_date[pg_r1],
          meeting_type = sub_df$meeting_type[pg_r1],
          legislative_stage = "committee_passage",
          committee_name = comm_clean,
          journal_record_number = rec_tag,
          pdf_page_start = as.integer(sub_df$pdf_page[pg_r1]),
          pdf_page_end = as.integer(sub_df$pdf_page[pg_r2]),
          printed_page_start = as.integer(sub_df$printed_page[pg_r1]),
          printed_page_end = as.integer(sub_df$printed_page[pg_r2]),
          title = final_title,
          item_text = substr(gsub("<<<PAGE_BREAK>>>", " ", body_txt, fixed = TRUE), 1L, 36000L)
        )
      }
    }

    # --- B. Mayoral / Aldermanic Introductions (Referred - ...) ---
    ref_locs <- str_locate_all(stitched, ref_anchor_re)[[1]]
    if (nrow(ref_locs) > 0L) {
      for (m in seq_len(nrow(ref_locs))) {
        st <- ref_locs[m, 1]
        en <- if (m < nrow(ref_locs)) ref_locs[m + 1L, 1] - 1L else nchar(stitched)
        # Introductions are short (~1-2 paragraphs, max 3,500 chars)
        body_end <- min(en, st + 3500L)
        chunk <- gsub("<<<PAGE_BREAK>>>", " ", substr(stitched, st, body_end), fixed = TRUE)

        # Must actually be a referral communication (mentions Mayor / Alderman / Referred to the Committee)
        if (!grepl("(?i)referred\\s+to\\s+the\\s+c|submitted\\s+the\\s+following\\s+communication|transmit\\s+herewith", chunk, perl = TRUE)) next
        if (!grepl(tif_substance_re, chunk, perl = TRUE) && !grepl("(?i)redevelopment\\s+agreement|redevelopment\\s+plan|redevelopment\\s+(?:project\\s+)?area", chunk, perl = TRUE)) next

        # Extract ALL-CAPS headline after "Referred - " (and OCR variants) up to "[PO...]" or "(The )Honorable" / "Alderman"
        hd_m <- str_match(
          chunk,
          "(?s)^\\s*(?:(?:[Rr][ec]|[Ff][lf]?[ec]|[Ii][Jj][eg]|[BbHhSs][ec]|/?[Dd][ec])?[f/]?e[rnmuv/-]{1,4}e(?:d|ci|cz|cf)|re-?referred|/?referred)\\s*[-–—~]+\\s*(.+?)(?=\\s*(?:\\[S?P?[O0]|(?:The\\s+)?Honorable\\s+[A-Z]|Alderman\\s+[A-Z]|OFFICE\\s+OF\\s+THE\\s+MAYOR|To\\s+the\\s+Honorable))"
        )
        title_ref <- if (!is.na(hd_m[1, 2])) str_squish(hd_m[1, 2]) else substr(str_squish(chunk), 1L, 260L)
        title_ref <- substr(title_ref, 1L, 450L)

        # Exclude obvious non-TIF referrals (Class 6(b)/7, settlements, SSA, payroll)
        if (grepl(non_tif_headline_re, title_ref, perl = TRUE) && !grepl(tif_statute_strict_re, chunk, perl = TRUE)) next

        ref_comm_m <- str_match(chunk, "(?i)Referred\\s+to\\s+the\\.?\\s+(C[a-z]{1,2}(?:mm|ni|nu|rr?u|in)itt[ec]e\\s+on\\s+[A-Za-z ,&.-]{3,55}?)(?:[:.;]|\\n)")
        ref_comm <- if (!is.na(ref_comm_m[1, 2])) normalize_committee_name(ref_comm_m[1, 2]) else NA_character_
        # Skip referrals to non-Finance committees unless clearly TIF spending/RDA/plan
        if (!is.na(ref_comm) && !grepl("finance|housing|economic|budget", ref_comm, ignore.case = TRUE)) {
          if (!grepl("(?i)tax\\s+increment|redevelopment\\s+agreement|small\\s+business\\s+improvement", chunk, perl = TRUE)) next
        }

        rec_tag <- str_extract(substr(chunk, 1L, 600L), "\\bS?P?[O0](?:19|20)[0-9]{2}-[0-9]{1,6}\\b")
        if (!is.na(rec_tag)) rec_tag <- sub("^(S?P?)0((?:19|20)[0-9]{2}-)", "\\1O\\2", rec_tag, perl = TRUE)

        pg_r1 <- char_to_pg_row(st)
        item_k <- item_k + 1L
        items[[item_k]] <- tibble(
          journal_id = jid,
          year = as.integer(sub_df$year[pg_r1]),
          meeting_date = sub_df$meeting_date[pg_r1],
          meeting_type = sub_df$meeting_type[pg_r1],
          legislative_stage = "introduction_referral",
          committee_name = ref_comm,
          journal_record_number = rec_tag,
          pdf_page_start = as.integer(sub_df$pdf_page[pg_r1]),
          pdf_page_end = as.integer(sub_df$pdf_page[pg_r1]),
          printed_page_start = as.integer(sub_df$printed_page[pg_r1]),
          printed_page_end = as.integer(sub_df$printed_page[pg_r1]),
          title = title_ref,
          item_text = substr(chunk, 1L, 3500L)
        )
      }
    }
  }

  items
}

n_workers <- min(6L, max(1L, parallel::detectCores(logical = FALSE) - 1L))
cat(sprintf("Extracting pre-2010 TIF ordinances & referrals across %d meetings using %d workers...\n",
  length(journal_ids), n_workers))
raw_nested <- parallel::mclapply(journal_ids, extract_one_journal, mc.cores = n_workers)
raw_items <- bind_rows(unlist(raw_nested, recursive = FALSE)) |>
  arrange(meeting_date, journal_id, pdf_page_start, legislative_stage) |>
  mutate(journal_item_id = sprintf("%s:%04d", journal_id, row_number()), .by = journal_id)

cat(sprintf("Extracted %d raw pre-2010 Journal TIF items (%d committee passages, %d introductions/referrals).\n",
  nrow(raw_items),
  sum(raw_items$legislative_stage == "committee_passage"),
  sum(raw_items$legislative_stage == "introduction_referral")))

# --- 2. Classify spending channel, substitutes, amendments, votes, caps, addresses, PINs ---
classify_one_item <- function(i) {
  row <- raw_items[i, ]
  title_txt <- coalesce(row$title, "")
  clean_txt <- str_squish(coalesce(row$item_text, ""))
  both <- paste(title_txt, substr(clean_txt, 1L, min(3500L, nchar(clean_txt))))
  # Normalize OCR-spaced uppercase title words and stray OCR punctuation
  # (e.g. "DESIGNATION O F ... AS P R O J E C T D E V E L O P E R", "DE'VELOPER", "REDE-^ELOPMENT")
  tl <- tolower(title_txt)
  tl <- gsub("\\bo\\s+f\\b", "of", tl, perl = TRUE)
  tl <- gsub("\\bp\\s+r\\s+o\\s+j\\s+e\\s+c\\s+t\\b", "project", tl, perl = TRUE)
  tl <- gsub("\\bd\\s+e\\s+v\\s+e\\s+l\\s+o\\s+p\\s+e\\s+r\\b", "developer", tl, perl = TRUE)
  tl <- gsub("\\br\\s+e\\s+d\\s+e\\s+v\\s+e\\s+l\\s+o\\s+p\\s+m\\s+e\\s+n\\s+t\\b", "redevelopment", tl, perl = TRUE)
  tl <- gsub("\\ba\\s+g\\s+r\\s+e\\s+e\\s+m\\s+e\\s+n\\s+t\\b", "agreement", tl, perl = TRUE)
  tl <- gsub("\\bde['^`~-]veloper\\b", "developer", tl, perl = TRUE)
  tl <- gsub("\\brede[-^`~']{1,3}[ve]?lopment\\b", "redevelopment", tl, perl = TRUE)
  bl <- tolower(both)

  # Pre-Exhibit ordinance recitals window
  ex_pos <- regexpr("(?i)\\bEXHIBIT\\s+[\"']?A[\"']?\\b", clean_txt, perl = TRUE)[1]
  ord_recitals <- if (!is.na(ex_pos) && ex_pos > 400L) substr(clean_txt, 1L, ex_pos - 1L) else substr(clean_txt, 1L, min(14000L, nchar(clean_txt)))

  # Spending channel (exact 4-way taxonomy from Phase 1 brief)
  # Separate Committee on Housing & Real Estate city-owned land conveyances (which execute a
  # non-subsidy land-sale RDA without TIF dollars/notes) from TIF-funded private RDAs.
  has_sbif <- grepl("small\\s+business\\s+improvement|\\bsbif\\b|somercor", bl)
  is_prog <- grepl("neighborhood\\s+housing\\s+services|tif-?nip|neighborhood\\s+improvement\\s+program|tif\\s*works|retail\\s+thrive", bl)
  has_iga <- grepl("intergovernmental|board\\s+of\\s+education|chicago\\s+park\\s+district|chicago\\s+transit\\s+authority|public\\s+building\\s+commission|chicago\\s+housing\\s+authority|chicago\\s+public\\s+schools|chicago\\s+public\\s+library|city\\s+colleges|metropolitan\\s+water", tl) |
    grepl("intergovernmental\\s+agreement", substr(tolower(clean_txt), 1L, 1200L))
  is_housing_comm <- grepl("housing", coalesce(row$committee_name, ""), ignore.case = TRUE)
  has_tif_funding_in_body <- grepl(
    "(?i)tax\\s+increment\\s+(?:note|bond|funds|assistance|allocation\\s+revenue)|special\\s+tax\\s+allocation\\s+fund|incremental\\s+taxes|city\\s+funds\\s+not\\s+to\\s+exceed|redevelopment\\s+tax\\s+increment",
    substr(clean_txt, 1L, min(20000L, nchar(clean_txt))), perl = TRUE
  )
  has_project_dev_title <- grepl("designation\\s+of\\s+[^.;]{3,220}?\\s+as\\s+(?:project\\s+|master\\s+)?developer", tl)
  is_city_land_sale <- (is_housing_comm || grepl("negotiated\\s+sale\\s+of|sale\\s+of\\s+(?:various\\s+)?city-?owned|conveyance\\s+of\\s+(?:various\\s+)?city-?owned", tl)) &&
    !has_tif_funding_in_body &&
    !(has_project_dev_title && grepl("redevelopment\\s+agreement|loan\\s+agreement", tl))
  has_rda <- !is_city_land_sale && (
    grepl("redevelopment\\s+agreement|redevelopment\\s+and\\s+financing", tl) |
      has_project_dev_title |
      (grepl("loan\\s+agreement\\s+with", tl) && has_tif_funding_in_body) |
      grepl("execution\\s+of\\s+(?:a\\s+|an\\s+|the\\s+)?(?:amended\\s+and\\s+restated\\s+|first\\s+|second\\s+|third\\s+)?(?:amendment\\s+to\\s+)?redevelopment\\s+agreement|redevelopment\\s+tax\\s+increment\\s+note", substr(tolower(clean_txt), 1L, 1800L))
  )

  channel <- case_when(
    has_sbif ~ "sbif",
    is_prog ~ "tif_admin_or_plan",
    has_iga & grepl("intergovernmental", tl) ~ "public_iga",
    is_city_land_sale ~ "tif_admin_or_plan",
    has_iga & !(has_rda & !grepl("intergovernmental", tl)) ~ "public_iga",
    has_rda & !grepl("redevelopment\\s+project\\s+and\\s+plan|redevelopment\\s+plan\\s+and\\s+project|designation\\s+of\\s+(?:the\\s+)?[^.;]{2,60}?\\s+redevelopment\\s+project\\s+area\\s+as\\s+(?:a\\s+)?tax\\s+increment|annual\\s+report|\\baudit\\b|municipal\\s+code", tl) ~ "private_rda",
    TRUE ~ "tif_admin_or_plan"
  )

  # In-flight substitute flag (from committee report or ordinance header)
  sub_head <- substr(clean_txt, 1L, min(2200L, nchar(clean_txt)))
  is_sub <- grepl("(?i)substitute\\s+ordinance|passed\\s+as\\s+substitute|\\bSO(?:19|20)[0-9]{2}-", paste(title_txt, sub_head), perl = TRUE)

  # Vote & passage status (committee passages only):
  # Require an actual City Council floor action (never count a committee recommendation alone as passed).
  # Scan both the report opening AND trailing 4,000 chars (1984-1986 Journals print votes after ordinance text).
  passed_flag <- NA
  council_action_status <- NA_character_
  yeas_n <- NA_integer_
  nays_n <- NA_integer_
  has_rule14 <- FALSE
  if (row$legislative_stage == "committee_passage") {
    n_cl <- nchar(clean_txt)
    head_win <- substr(clean_txt, 1L, min(5500L, n_cl))
    tail_win <- if (n_cl > 5500L) substr(clean_txt, max(1L, n_cl - 4000L), n_cl) else ""
    vote_win <- paste(head_win, tail_win)

    # Extract recorded roll-call vote (allow smudged trailing period after count)
    m_yea <- str_match(vote_win, "(?i)Yeas\\s*[-–—:]+[^;]{5,1800}?[-–—]\\s*([0-9]{1,2})\\s*(?:\\.|\\bNays\\b|$)")
    if (!is.na(m_yea[1, 2])) {
      yv <- suppressWarnings(as.integer(m_yea[1, 2]))
      if (!is.na(yv) && yv >= 1L && yv <= 50L) yeas_n <- yv
    }
    if (grepl("(?i)Nays\\s*[-–—:]+\\s*None", vote_win, perl = TRUE)) {
      nays_n <- 0L
    } else {
      m_nay <- str_match(vote_win, "(?i)Nays\\s*[-–—:]+[^;]{2,600}?[-–—]\\s*([0-9]{1,2})\\s*(?:\\.|\\bAlderman\\b|$)")
      if (!is.na(m_nay[1, 2])) {
        nv <- suppressWarnings(as.integer(m_nay[1, 2]))
        if (!is.na(nv) && nv >= 0L && nv <= 50L) nays_n <- nv
      }
    }
    has_rule14 <- grepl("(?i)Rule\\s+14", vote_win, perl = TRUE)

    # Check actual City Council floor action (not committee recommendation text)
    floor_action_head <- substr(head_win, 1L, min(2600L, nchar(head_win)))
    has_floor_pass_phrase <- grepl(
      "(?i)(?:was|were)\\s+(?:passed|adopted|approved)\\s+by\\s+yeas\\s+and\\s+nays|was\\s+passed\\b|concurred\\s+in\\s+and[^.;]{0,100}(?:passed|adopted|approved)|by\\s+omnibus\\s+vote",
      vote_win, perl = TRUE
    )
    has_recorded_vote <- (!is.na(yeas_n) || !is.na(nays_n)) && (is.na(yeas_n) || is.na(nays_n) || yeas_n > nays_n)
    is_placed_on_file <- grepl("(?i)was\\s+placed\\s+on\\s+file|ordered\\s+placed\\s+on\\s+file|recommendation\\s+was\\s+concurred\\s+in[^.;]{0,80}placed\\s+on\\s+file", floor_action_head, perl = TRUE) && !has_recorded_vote
    is_deferred <- grepl("(?i)deferred\\s+and\\s+(?:ordered\\s+)?published|ordered\\s+deferred\\s+and\\s+published", floor_action_head, perl = TRUE) && !has_recorded_vote
    is_failed <- grepl("(?i)failed\\s+to\\s+pass|do\\s+not\\s+pass|motion\\s+to\\s+re-?refer[^.;]{0,60}prevailed|was\\s+re-?referred", floor_action_head, perl = TRUE) && !has_recorded_vote

    council_action_status <- case_when(
      has_recorded_vote ~ "passed_recorded_vote",
      is_failed ~ "failed_or_rereferred",
      is_deferred ~ "deferred_and_published",
      is_placed_on_file ~ "placed_on_file",
      has_floor_pass_phrase ~ "passed_voice_or_omnibus",
      TRUE ~ "committee_rec_only"
    )
    passed_flag <- council_action_status %in% c("passed_recorded_vote", "passed_voice_or_omnibus")
  }

  # Three-way amendment distinction: post-passage RDA amendments vs TIF district plan extensions
  t_no_plan <- gsub("(?i)and\\s+associated\\s+amendment\\s+to\\s+[^;]+?(?:plan|area|district)", "", title_txt, perl = TRUE)
  am_scope <- paste(t_no_plan, substr(clean_txt, 1L, min(900L, nchar(clean_txt))))
  amend_seq <- "Original"
  if (channel == "private_rda") {
    if (grepl("(?i)second\\s+amended\\s+and\\s+restated", am_scope, perl = TRUE)) {
      amend_seq <- "Restated_2nd"
    } else if (grepl("(?i)amended\\s+and\\s+restated\\s+(?:[A-Za-z0-9 -]{0,40})?redevelopment\\s+agreement", am_scope, perl = TRUE)) {
      amend_seq <- "Restated"
    } else if (grepl("(?i)\\b(?:first|1st)\\s+amendment|amendment\\s+(?:no\\.?|number)\\s*1\\b", am_scope, perl = TRUE)) {
      amend_seq <- "1st"
    } else if (grepl("(?i)\\b(?:second|2nd)\\s+amendment|amendment\\s+(?:no\\.?|number)\\s*2\\b", am_scope, perl = TRUE)) {
      amend_seq <- "2nd"
    } else if (grepl("(?i)\\b(?:third|3rd)\\s+amendment|amendment\\s+(?:no\\.?|number)\\s*3\\b", am_scope, perl = TRUE)) {
      amend_seq <- "3rd"
    } else if (grepl("(?i)\\b(?:fourth|4th|fifth|5th|sixth|6th)\\s+amendment|amendment\\s+(?:no\\.?|number)\\s*[4-9]\\b", am_scope, perl = TRUE)) {
      amend_seq <- "4th+"
    } else if (grepl("(?i)amend(?:ed|ment|ing)\\s+(?:of|to)\\s+(?:a\\s+|the\\s+|previously\\s+executed\\s+|an\\s+amended\\s+and\\s+restated\\s+)?[^.;]{0,60}?redevelopment\\s+agreement|amended\\s+redevelopment\\s+agreement|revised\\s+redevelopment\\s+agreement|modification\\s+of\\s+[^.;]{0,40}?redevelopment\\s+agreement|extension\\s+of\\s+[^.;]{0,40}?redevelopment\\s+agreement|assignment\\s+of\\s+[^.;]{0,40}?redevelopment\\s+agreement|termination\\s+of\\s+[^.;]{0,40}?redevelopment\\s+agreement", am_scope, perl = TRUE)) {
      amend_seq <- "Amendment_Unspecified"
    }
  }
  is_rda_amend <- (channel == "private_rda" && amend_seq != "Original")
  is_tif_plan_ext <- (channel == "tif_admin_or_plan") &&
    !grepl("(?i)annual\\s+report", title_txt, perl = TRUE) &&
    grepl("(?i)plan\\s+amendment|amendment\\s+(?:no\\.?|number)\\s*[0-9]|amendment\\s+to\\s+[^.;]{0,60}?redevelopment\\s+plan|(?:23|35)[- ]+year|(?:twenty[- ]three|thirty[- ]five)[- ]+year|35th\\s+year|23rd\\s+year|exten(?:d|ding|sion)\\s+(?:of\\s+)?(?:the\\s+)?(?:estimated\\s+dates?|term|life|termination|expiration|redevelopment)|redevelopment\\s+plan\\s+and\\s+project|redevelopment\\s+project\\s+and\\s+plan|designation\\s+of\\s+[^.;]{2,60}?redevelopment\\s+project\\s+area|repeal|terminat", title_txt, perl = TRUE)

  # Parent ordinance citation for pre-2010 RDA amendments
  parent_ord_dt <- as.Date(NA)
  parent_j_pages <- NA_character_
  if (is_rda_amend) {
    clauses <- str_split(ord_recitals, "(?i)(?=\\bWHEREAS\\b)")[[1]]
    rda_cl <- clauses[grepl("(?i)redevelopment\\s+agreement", clauses, perl = TRUE) &
      grepl("(?i)adopted|passed|authorized|entered\\s+into|dated\\s+as\\s+of", clauses, perl = TRUE)]
    if (length(rda_cl) > 0L) {
      ord_cl <- rda_cl[grepl("(?i)ordinance\\s+(?:adopted|passed)", rda_cl, perl = TRUE)]
      tgt <- if (length(ord_cl) > 0L) ord_cl[1] else rda_cl[1]
      dm <- str_extract(tgt, date_re)
      if (!is.na(dm)) {
        cand_dt <- parse_us_date(dm)
        if (!is.na(cand_dt) && cand_dt < row$meeting_date) parent_ord_dt <- cand_dt
      }
      jpm <- str_match(tgt, "(?i)pages?\\s+([0-9]{3,6}\\s*(?:[-–]|through|to)\\s*[0-9]{3,6}|[0-9]{3,6})")
      if (!is.na(jpm[1, 2])) parent_j_pages <- str_squish(jpm[1, 2])
    }
  }

  # Normalize garbled OCR ordinal superscripts ("W. 79™ ST." / "79'^ Street" / "W. 63^^° ST.")
  fix_ocr_ordinals <- function(s) {
    s <- gsub("([0-9]*1)[^A-Za-z0-9\\s.,;/()-]{1,4}(?=\\s+(?:St|Ave|Pl|Rd|Blvd|Dr|Street|Avenue|Hwy|Highway))", "\\1st", s, ignore.case = TRUE, perl = TRUE)
    s <- gsub("([0-9]*2)[^A-Za-z0-9\\s.,;/()-]{1,4}(?=\\s+(?:St|Ave|Pl|Rd|Blvd|Dr|Street|Avenue|Hwy|Highway))", "\\1nd", s, ignore.case = TRUE, perl = TRUE)
    s <- gsub("([0-9]*3)[^A-Za-z0-9\\s.,;/()-]{1,4}(?=\\s+(?:St|Ave|Pl|Rd|Blvd|Dr|Street|Avenue|Hwy|Highway))", "\\1rd", s, ignore.case = TRUE, perl = TRUE)
    gsub("([0-9]+)[^A-Za-z0-9\\s.,;/()-]{1,4}(?=\\s+(?:St|Ave|Pl|Rd|Blvd|Dr|Street|Avenue|Hwy|Highway))", "\\1th", s, ignore.case = TRUE, perl = TRUE)
  }
  clean_ord_txt <- fix_ocr_ordinals(clean_txt)
  title_ord_txt <- fix_ocr_ordinals(title_txt)

  # TIF district name
  tif_dist <- NA_character_
  m_d1 <- str_match(clean_ord_txt, "(?i)(?:for|within|in)\\s+the\\s+([A-Z0-9][A-Za-z0-9/&'. -]{2,65}?)\\s+(?:Tax\\s+Increment\\s+Financing\\s+)?Redevelopment\\s+Project\\s+Area")
  if (!is.na(m_d1[1, 2])) {
    cand <- str_squish(gsub("(?i)^(Expanded\\s+|Amended\\s+)", "", m_d1[1, 2], perl = TRUE))
    if (nchar(cand) >= 3L && !grepl("(?i)^(city|area|project|district|certain|proposed)$", cand)) tif_dist <- cand
  }
  if (is.na(tif_dist)) {
    m_d2 <- str_match(title_ord_txt, "(?i)([A-Z0-9][A-Za-z0-9/&'. -]{2,55}?)\\s+(?:REDEVELOPMENT\\s+PROJECT\\s+AREA|TAX\\s+INCREMENT\\s+FINANCING|T\\.?I\\.?F\\.?)")
    if (!is.na(m_d2[1, 2])) {
      cand <- str_squish(gsub("(?i)^.*\\b(?:FOR|IN|WITHIN|OF)\\s+(?:THE\\s+)?", "", m_d2[1, 2], perl = TRUE))
      if (nchar(cand) >= 3L && !grepl("(?i)^(city|area|project|district|certain|proposed)$", cand)) tif_dist <- cand
    }
  }

  # Developer / counterparty entity
  dev_ent <- NA_character_
  m_dev1 <- str_match(title_txt, "(?i)(?:DESIGNATION\\s+OF|REDEVELOPMENT\\s+AGREEMENT[^.;]{0,40}?WITH|AGREEMENT\\s+WITH|LOAN\\s+AGREEMENT\\s+WITH)\\s+([^.;]{3,120}?)(?:\\s+(?:AS\\s+(?:PROJECT\\s+|MASTER\\s+)?DEVELOPER|FOR\\s+|AT\\s+[0-9]|REGARDING|TO\\s+(?:CONSTRUCT|DEVELOP|REHABILITATE|PROVIDE|FUND|EXTEND|AMEND|MODIFY))|$)")
  if (!is.na(m_dev1[1, 2])) {
    cand <- str_squish(gsub("[.,;:]+$", "", m_dev1[1, 2]))
    if (nchar(cand) >= 3L) dev_ent <- cand
  }
  if (is.na(dev_ent)) {
    m_dev2 <- str_match(ord_recitals, "(?:WHEREAS,\\s*)?([A-Z][A-Za-z0-9,&'. /-]{2,100}?(?:LLC|L\\.L\\.C\\.|LP|L\\.P\\.|Inc\\.?|Incorporated|Corp\\.?|Corporation|NFP|Partnership|Company|Association|Foundation))(?:,\\s+an?\\s+(?:Illinois|Delaware)[A-Za-z -]{2,40})?\\s*\\(\\s*(?:the\\s+)?[\"'](?:Developer|Borrower|Owner|Grantee)[\"']")
    if (!is.na(m_dev2[1, 2])) dev_ent <- str_squish(gsub("(?i)^WHEREAS,\\s*", "", m_dev2[1, 2], perl = TRUE))
  }

  # Addresses & PINs: collapse OCR-spaced street numbers ("3 4 3 SOUTH DEARBORN") and expand compound
  # multi-number lists ("2815 AND 2751 - 2757 W. 79th ST." -> "2815 W. 79th ST.", "2751-2757 W. 79th ST.")
  expand_compound_addrs <- function(addrs) {
    out <- character()
    for (a in addrs) {
      m <- str_match(a, "^([0-9]{1,5}(?:\\s*(?:-|AND|,)\\s*[0-9]{1,5})+)\\s+((?:North|South|East|West|[NSEW]\\.?)\\s+.*)$")
      if (!is.na(m[1, 1]) && grepl("(?i)\\bAND\\b|,", m[1, 2])) {
        parts <- trimws(str_split(m[1, 2], "(?i)\\s*(?:\\bAND\\b|,)\\s*")[[1]])
        parts <- parts[nzchar(parts)]
        out <- c(out, paste(parts, m[1, 3]))
      } else {
        out <- c(out, a)
      }
    }
    unique(out)
  }
  title_addr_clean <- fix_ocr_ordinals(collapse_ocr_spaced_street_nums(title_txt))
  body_addr_clean <- fix_ocr_ordinals(collapse_ocr_spaced_street_nums(substr(clean_txt, 1L, min(24000L, nchar(clean_txt)))))
  addr_raw <- expand_compound_addrs(unique(c(str_extract_all(title_addr_clean, addr_re)[[1]], str_extract_all(body_addr_clean, addr_re)[[1]])))
  addr_norm <- unique(na.omit(normalize_address(addr_raw)))
  addr_norm <- head(addr_norm[!grepl("^121 N LA ?SALLE ST", addr_norm)], 25L)
  pins_found <- head(unique(str_extract_all(clean_txt, pin_re)[[1]]), 60L)

  # For ALL pre-2010 private_rda committee passages (both original RDAs and amendments), read up to 85
  # contiguous PDF pages from the Journal PDF so full Exhibit A text (Section 3.01 schedules, Section 4.03 caps,
  # budgets, and covenants) is captured even for long multi-document housing RDAs (e.g., +55 pages).
  # Anchor strictly on THIS item's own opening before cutting at the NEXT committee report (>= 3,000 chars
  # downstream) so paired "submitted the following report" + "Your Committee on Finance, having had..."
  # headers on the same item never self-truncate the ordinance.
  amend_full_txt <- clean_txt
  if (channel == "private_rda" && row$legislative_stage == "committee_passage") {
    jpdf <- file.path("../input/journal_pdfs", paste0(row$journal_id, ".pdf"))
    if (file.exists(jpdf)) {
      p1 <- as.integer(row$pdf_page_start)
      raw_ex <- suppressWarnings(system2(
        "pdftotext", c("-f", as.character(p1), "-l", as.character(p1 + 85L), jpdf, "-"),
        stdout = TRUE, stderr = FALSE
      ))
      ex_str <- str_squish(strip_journal_headers(paste(raw_ex, collapse = "\n")))
      # Align ex_str to start at THIS item's opening (skipping any prior item's tail printed on page p1)
      if (nchar(clean_txt) >= 35L && nchar(ex_str) > 100L) {
        self_key <- substr(clean_txt, 1L, 45L)
        self_pos <- regexpr(self_key, substr(ex_str, 1L, min(8000L, nchar(ex_str))), fixed = TRUE)[1]
        if (!is.na(self_pos) && self_pos > 1L) {
          ex_str <- substr(ex_str, self_pos, nchar(ex_str))
        }
      }
      if (nchar(ex_str) > 3000L) {
        tail_str <- substr(ex_str, 3001L, nchar(ex_str))
        m_nxt <- regexpr(comm_anchor_re, tail_str, perl = TRUE)[1]
        if (!is.na(m_nxt) && m_nxt > 0L) ex_str <- substr(ex_str, 1L, 3000L + m_nxt - 1L)
      }
      if (nchar(ex_str) > nchar(amend_full_txt)) amend_full_txt <- ex_str
    }
  }

  sched <- if (channel == "private_rda" && row$legislative_stage == "committee_passage") {
    extract_rda_schedule_and_terms(amend_full_txt, ref_date = row$meeting_date)
  } else {
    list(
      scheduled_commencement_date = as.Date(NA),
      scheduled_commencement_months = NA_integer_,
      scheduled_completion_date = as.Date(NA),
      scheduled_completion_date_precision = NA_character_,
      scheduled_completion_months = NA_integer_,
      scheduled_completion_anchor = NA_character_,
      is_multiphase_schedule = FALSE,
      phase1_already_completed = FALSE,
      scheduled_completion_snippet = NA_character_,
      sec403_city_funds_cap = NA_real_,
      total_project_budget = NA_real_,
      jobs_covenant_fte = NA_integer_,
      affordable_units_covenant = NA_integer_
    )
  }

  # Stated TIF cap & old/new caps (handles spelled-out amounts before ($X) and redline delete/insert)
  words_before_dollar <- "(?:[A-Za-z0-9 ,/'\"-]{0,90}\\(?\\s*)?"
  stated_cap <- NA_real_
  old_cap <- NA_real_
  new_cap <- NA_real_
  if (is_rda_amend) {
    m_pair <- str_match(
      amend_full_txt,
      paste0(
        "(?i)(?:city\\s+funds|tif\\s+(?:funds|assistance|incentive|subsidy)|maximum\\s+(?:city\\s+)?(?:funds|assistance|amount|reimbursement)|city\\s+note|principal\\s+amount)[^.;]{0,180}?",
        "from\\s+(?:up\\s+to\\s+)?", words_before_dollar, dollar_re,
        "[^.;]{0,40}?\\s+to\\s+(?:up\\s+to\\s+)?", words_before_dollar, dollar_re
      )
    )
    if (is.na(m_pair[1, 1])) {
      m_red <- str_match(
        amend_full_txt,
        paste0(
          "(?i)(?:delet(?:e|ing)\\s+(?:the\\s+)?(?:figure|amount|sum|number)|replac(?:e|ing)\\s+(?:the\\s+)?(?:figure|amount|sum)?|(?:city\\s+funds|tif\\s+(?:funds|assistance)|city\\s+note|principal\\s+amount|4\\.03)[^.;]{0,160}?(?:delet(?:e|ing)|replac(?:e|ing)))[^.;]{0,100}?",
          dollar_re, "[^.;]{0,100}?(?:insert(?:ing)?|with|substitut(?:e|ing))[^.;]{0,100}?", dollar_re
        )
      )
      if (!is.na(m_red[1, 1]) && !grepl("(?i)change\\s+order|total\\s+project\\s+cost", m_red[1, 1])) {
        m_pair <- m_red
      }
    }
    if (!is.na(m_pair[1, 1])) {
      old_cap <- parse_dollar_amount(m_pair[1, 2], m_pair[1, 3])
      new_cap <- parse_dollar_amount(m_pair[1, 4], m_pair[1, 5])
    }
  }
  cap_patterns <- c(
    paste0("(?i)amo[uv]i?nt\\s+of\\s+notes?\\s+not\\s+to\\s+exceed\\s*:?\\s*", words_before_dollar, dollar_re),
    paste0("(?i)(?:increment|tif\\s+(?:funds|assistance|grant|note|incentive|subsidy)|city\\s+funds|redevelopment\\s+tax\\s+increment\\s+note|tax\\s+increment\\s+allocation\\s+revenue\\s+(?:note|bond|obligation))[^.;]{0,160}?(?:not\\s+to\\s+exceed|up\\s+to|maximum\\s+(?:principal\\s+)?(?:amount\\s+)?(?:of\\s+)?|aggregate\\s+(?:principal\\s+)?amount\\s+(?:not\\s+to\\s+exceed|of))\\s*", words_before_dollar, dollar_re),
    paste0("(?i)(?:not\\s+to\\s+exceed|up\\s+to|maximum\\s+(?:principal\\s+)?(?:amount\\s+)?of)\\s+", words_before_dollar, dollar_re, "\\s*\\)?\\s*(?:\\(\\s*[\"']?(?:tif\\s+funds|city\\s+funds|city\\s+note)[\"']?\\s*\\)|(?:in\\s+|of\\s+)?(?:tif|tax\\s+increment|city\\s+funds|incremental\\s+taxes))"),
    paste0("(?i)lesser\\s+of\\s*(?:\\([a-z0-9i]+\\)\\s*)?", words_before_dollar, dollar_re, "\\s*\\)?\\s*(?:or|,)\\s*(?:\\([a-z0-9i]+\\)\\s*)?[0-9.]+%")
  )
  for (pat in cap_patterns) {
    mc <- str_match(amend_full_txt, pat)
    if (!is.na(mc[1, 1])) {
      v <- parse_dollar_amount(mc[1, 2], mc[1, 3])
      if (!is.na(v)) {
        stated_cap <- v
        break
      }
    }
  }
  if (is.na(stated_cap) && !is.na(sched$sec403_city_funds_cap)) {
    stated_cap <- sched$sec403_city_funds_cap
  }
  if (is.na(stated_cap) && !is.na(new_cap)) {
    stated_cap <- new_cap
  }

  # Change types & completion dates for pre-2010 RDA amendments (guard against TIF district expiration dates
  # and boilerplate compliance-penalty reduction clauses)
  old_comp_dt <- as.Date(NA)
  new_comp_dt <- as.Date(NA)
  ctypes <- character()
  if (is_rda_amend) {
    amend_norm <- normalize_sec301_ocr(amend_full_txt)
    dt_pair <- str_match(
      amend_norm,
      paste0("(?i)(?:project\\s+)?(?:completion|commencement|closing|construction)\\s+(?:date|deadline)[^.;]{0,140}?from\\s+[\"'“]?(", date_re, ")[\"'”]?\\s+to\\s+[\"'“]?(", date_re, ")[\"'”]?")
    )
    if (is.na(dt_pair[1, 1])) {
      dt_pair <- str_match(
        amend_norm,
        paste0("(?i)(?:completion|commencement|closing|construction|section\\s+3\\.01)[^.;]{0,180}?(?:delet(?:e|ing)|replac(?:e|ing))[^.;]{0,80}?[\"'“]?(", date_re, ")[\"'”]?[^.;]{0,80}?(?:insert(?:ing)?|with|substitut(?:e|ing))[^.;]{0,80}?[\"'“]?(", date_re, ")[\"'”]?")
      )
    }
    if (!is.na(dt_pair[1, 1])) {
      old_comp_dt <- parse_us_date(dt_pair[1, 2])
      new_comp_dt <- parse_us_date(dt_pair[1, 3])
    } else {
      dt_ext <- str_match(
        amend_norm,
        paste0("(?i)(?:(?:project\\s+)?(?:completion|commencement|construction)\\s+(?:date|deadline)[^.;]{0,90}?(?:extended|modified|changed)\\s+(?:to|through|until)|completed\\s+(?:by\\s+the\\s+developer(?:\\s+parties)?\\s+)?(?:no\\s+later\\s+than|on\\s+or\\s+before|prior\\s+to)|commencement\\s+of\\s+construction[^.;]{0,80}?(?:no\\s+later\\s+than|on\\s+or\\s+before))\\s+[\"'“]?(", date_re, ")[\"'”]?")
      )
      if (!is.na(dt_ext[1, 1])) {
        cand_dt <- parse_us_date(dt_ext[1, 2])
        # Guard against capturing recited historical deadlines from years before the amendment
        if (!is.na(cand_dt) && cand_dt >= (row$meeting_date - 365L)) new_comp_dt <- cand_dt
      }
      if (is.na(new_comp_dt) && !is.na(sched$scheduled_completion_date) &&
        sched$scheduled_completion_date >= (row$meeting_date - 365L)) {
        new_comp_dt <- sched$scheduled_completion_date
      }
    }
    sc <- paste(title_txt, ord_recitals, substr(amend_full_txt, 1L, min(18000L, nchar(amend_full_txt))))
    sc_no_penalty <- gsub("(?i)(?:city\\s+funds|tif\\s+funds)[^.;]{0,40}?reduced\\s+by\\s+\\$(?:1\\b|250,000)[^.;]{0,120}", " ", sc, perl = TRUE)
    if (!is.na(new_comp_dt) || grepl("(?i)(?:exten|postpon|delay)[^.;]{0,90}?(?:completion|commencement|construction|schedule|deadline|closing)", sc, perl = TRUE)) ctypes <- c(ctypes, "deadline_extension")
    if ((!is.na(old_cap) && !is.na(new_cap) && new_cap > old_cap) || grepl("(?i)(?:increas|additional|supplemental)[^.;]{0,90}?(?:tif|city\\s+funds|maximum|principal\\s+amount)", sc, perl = TRUE)) ctypes <- c(ctypes, "subsidy_cap_increase")
    if ((!is.na(old_cap) && !is.na(new_cap) && new_cap < old_cap) || grepl("(?i)(?:decreas|reduc)[^.;]{0,90}?(?:tif|city\\s+funds|maximum|principal\\s+amount)", sc_no_penalty, perl = TRUE)) ctypes <- c(ctypes, "subsidy_cap_decrease")
    if (grepl("(?i)(?:modif|chang|revis|amend)[^.;]{0,90}?(?:project\\s+scope|affordable|residential\\s+units?|square\\s+feet|budget|jobs?\\s+requirement)", sc, perl = TRUE)) ctypes <- c(ctypes, "scope_or_unit_change")
    if (grepl("(?i)(?:assign|transfer|assumption|substitut)[^.;]{0,60}?(?:redevelopment\\s+agreement|rda|developer|city\\s+note|ownership)", sc, perl = TRUE)) ctypes <- c(ctypes, "transfer_or_assignment")
    if (grepl("(?i)(?:default|terminat|reconveyance|rescind)", sc, perl = TRUE)) ctypes <- c(ctypes, "default_or_termination")
    ctypes <- unique(ctypes)
  }

  tibble(
    journal_item_id = row$journal_item_id,
    journal_id = row$journal_id,
    year = row$year,
    meeting_date = row$meeting_date,
    overlaps_elms_window = row$meeting_date >= as.Date("2010-12-01"),
    meeting_type = row$meeting_type,
    legislative_stage = row$legislative_stage,
    committee_name = row$committee_name,
    journal_record_number = row$journal_record_number,
    pdf_page_start = row$pdf_page_start,
    pdf_page_end = row$pdf_page_end,
    printed_page_start = row$printed_page_start,
    printed_page_end = row$printed_page_end,
    title = title_txt,
    spending_channel = channel,
    passed_flag = passed_flag,
    council_action_status = council_action_status,
    yeas_count = yeas_n,
    nays_count = nays_n,
    has_rule14_recusal = has_rule14,
    is_substitute = is_sub,
    is_city_land_sale = is_city_land_sale,
    is_rda_amendment = is_rda_amend,
    amendment_sequence = amend_seq,
    is_tif_district_plan_extension = is_tif_plan_ext,
    parent_ordinance_date = parent_ord_dt,
    parent_journal_pages = parent_j_pages,
    tif_district_name = tif_dist,
    developer_entity = dev_ent,
    property_addresses = list(addr_norm),
    pins = list(pins_found),
    change_types = list(ctypes),
    scheduled_commencement_date = sched$scheduled_commencement_date,
    scheduled_commencement_months = sched$scheduled_commencement_months,
    scheduled_completion_date = sched$scheduled_completion_date,
    scheduled_completion_date_precision = sched$scheduled_completion_date_precision,
    scheduled_completion_months = sched$scheduled_completion_months,
    scheduled_completion_anchor = sched$scheduled_completion_anchor,
    is_multiphase_schedule = sched$is_multiphase_schedule,
    phase1_already_completed = sched$phase1_already_completed,
    scheduled_completion_snippet = sched$scheduled_completion_snippet,
    total_project_budget = sched$total_project_budget,
    jobs_covenant_fte = sched$jobs_covenant_fte,
    affordable_units_covenant = sched$affordable_units_covenant,
    stated_tif_cap = stated_cap,
    old_tif_cap = old_cap,
    new_tif_cap = new_cap,
    old_completion_date = old_comp_dt,
    new_completion_date = new_comp_dt,
    snippet = substr(clean_txt, 1L, 360L)
  )
}

cat(sprintf("Classifying and extracting fields for %d Journal items...\n", nrow(raw_items)))
parsed_list <- parallel::mclapply(seq_len(nrow(raw_items)), classify_one_item, mc.cores = n_workers)
j_ord <- bind_rows(parsed_list)

# --- 3. Match pre-2010 committee passages back to prior introductions to measure delays ---
stop_toks <- c("chicago", "redevelopment", "development", "agreement", "project", "phase", "partners",
  "partnership", "limited", "company", "corp", "corporation", "incorporated", "associates", "ventures",
  "properties", "holdings", "group", "center", "housing", "community", "apartments", "homes", "north",
  "south", "east", "west", "street", "avenue", "road", "boulevard", "illinois", "fund", "funds",
  "grant", "loan", "assistance", "increment", "financing", "area", "plan", "district", "authorization",
  "execution", "approval", "designation", "adoption", "amendment", "first", "second", "third", "fourth",
  "with", "from", "that", "this", "public", "building", "commission", "board", "education", "authority",
  "city", "property", "proposed", "ordinance", "ordinances", "series", "note", "notes", "construction",
  "rehabilitation", "acquisition", "developer", "within", "certain", "parcels", "allocation", "small",
  "business", "improvement", "program", "intergovernmental")

tok_set <- function(x) {
  toks <- unique(str_extract_all(tolower(gsub("[-/]", " ", coalesce(x, ""))), "[a-z0-9]{4,}")[[1]])
  setdiff(toks, stop_toks)
}

intros <- j_ord |> filter(legislative_stage == "introduction_referral")
passages <- j_ord |> filter(legislative_stage == "committee_passage")

intro_toks <- lapply(paste(intros$title, intros$tif_district_name, intros$developer_entity), tok_set)
pass_toks <- lapply(paste(passages$title, passages$tif_district_name, passages$developer_entity), tok_set)

matched_intro_id <- rep(NA_character_, nrow(passages))
matched_intro_date <- rep(as.Date(NA), nrow(passages))

for (i in seq_len(nrow(passages))) {
  p_dt <- passages$meeting_date[i]
  p_rec <- passages$journal_record_number[i]
  p_ch <- passages$spending_channel[i]
  # Candidate introductions in the preceding 0 to 365 days
  cands <- which(intros$meeting_date <= p_dt & intros$meeting_date >= (p_dt - 365L))
  if (length(cands) == 0L) next

  # Tier 1: exact bracketed record number match (2008-2010)
  if (!is.na(p_rec)) {
    p_rec_core <- sub("^S?P?", "", p_rec)
    i_rec_core <- sub("^S?P?", "", coalesce(intros$journal_record_number[cands], ""))
    hit_r <- cands[i_rec_core == p_rec_core]
    if (length(hit_r) > 0L) {
      best <- hit_r[which.min(abs(as.integer(p_dt - intros$meeting_date[hit_r])))]
      matched_intro_id[i] <- intros$journal_item_id[best]
      matched_intro_date[i] <- intros$meeting_date[best]
      next
    }
  }

  # Tier 2: same spending channel + >= 2 distinctive tokens overlap
  pt <- pass_toks[[i]]
  if (length(pt) == 0L) next
  cands_ch <- cands[intros$spending_channel[cands] == p_ch]
  if (length(cands_ch) == 0L) next
  ov <- vapply(cands_ch, function(j) length(intersect(pt, intro_toks[[j]])), integer(1))
  best_ov <- max(ov)
  if (best_ov >= 2L) {
    hits <- cands_ch[ov == best_ov]
    # Prefer the closest introduction in time (typically 1-2 Council cycles prior)
    best <- hits[which.min(as.integer(p_dt - intros$meeting_date[hits]))]
    matched_intro_id[i] <- intros$journal_item_id[best]
    matched_intro_date[i] <- intros$meeting_date[best]
  }
}

intro_links <- tibble(
  journal_item_id = passages$journal_item_id,
  matched_intro_item_id = matched_intro_id,
  matched_intro_date = matched_intro_date,
  days_intro_to_passage = as.integer(passages$meeting_date - matched_intro_date)
)

j_ord <- j_ord |>
  left_join(intro_links, by = "journal_item_id", relationship = "one-to-one")

cat("\n=== PRE-2010 COUNCIL JOURNAL TIF EXTRACTION SUMMARY ===\n")
print(count(j_ord, legislative_stage, spending_channel, sort = TRUE))
cat(sprintf("Pre-2010 committee passages matched to prior introduction: %d / %d (%.1f%%); median lag = %s days\n",
  sum(!is.na(j_ord$days_intro_to_passage)),
  sum(j_ord$legislative_stage == "committee_passage"),
  100 * mean(!is.na(j_ord$days_intro_to_passage[j_ord$legislative_stage == "committee_passage"])),
  as.character(median(j_ord$days_intro_to_passage, na.rm = TRUE))))
cat(sprintf("Pre-2010 in-flight substitutes (committee passages): %d / %d (private_rda: %d / %d)\n",
  sum(j_ord$is_substitute[j_ord$legislative_stage == "committee_passage"]),
  sum(j_ord$legislative_stage == "committee_passage"),
  sum(j_ord$is_substitute[j_ord$legislative_stage == "committee_passage" & j_ord$spending_channel == "private_rda"]),
  sum(j_ord$legislative_stage == "committee_passage" & j_ord$spending_channel == "private_rda")))
cat(sprintf("Pre-2010 post-passage RDA amendments: %d (stated cap on %d/%d private_rda; old+new cap: %d; new comp date: %d)\n",
  sum(j_ord$is_rda_amendment & j_ord$legislative_stage == "committee_passage"),
  sum(!is.na(j_ord$stated_tif_cap) & j_ord$legislative_stage == "committee_passage" & j_ord$spending_channel == "private_rda"),
  sum(j_ord$legislative_stage == "committee_passage" & j_ord$spending_channel == "private_rda"),
  sum(!is.na(j_ord$old_tif_cap) & !is.na(j_ord$new_tif_cap) & j_ord$legislative_stage == "committee_passage"),
  sum(!is.na(j_ord$new_completion_date) & j_ord$legislative_stage == "committee_passage")))

SaveData(j_ord, "journal_item_id", "../output/journal_tif_ordinances.parquet")
