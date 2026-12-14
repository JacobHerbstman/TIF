# setwd("tasks/parse_rda_amendments/code")
# Parses cached ordinance PDF text (../output/elms_rda_pdf_text.parquet) and eLMS metadata
# (../input/elms_tif_matters.parquet) into ../output/elms_tif_amendment_parsed.parquet.
#
# Key institutional safeguards:
#   - Amendment detection inspects the title, the ordinance caption (between ORDINANCE and the first
#     WHEREAS), and explicit RDA-amendment recitals -- never matching boilerplate statutory phrasing
#     ("Tax Increment Allocation Redevelopment Act, as amended from time to time").
#   - An original RDA accompanied by a TIF *plan* amendment ("and associated amendment to X TIF Plan")
#     is kept as Original, not an RDA amendment.
#   - Change-type classification scans only the title, caption, and pre-Exhibit ordinance recitals/sections.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")
source("../../shared/code/normalize_chicago_address.R")
source("../../shared/code/address_segments.R")
source("../../shared/code/extract_rda_timelines.R")

matters <- arrow::read_parquet("../input/elms_tif_matters.parquet")
pdf_text <- arrow::read_parquet("../output/elms_rda_pdf_text.parquet")

rda_df <- pdf_text |>
  inner_join(
    select(matters, matter_id, original_record_number, file_year, introduction_date,
      final_action_date, passed_date, passed_flag, is_substitute, title, spending_channel, tif_verified_source),
    by = "matter_id", relationship = "one-to-one"
  )

# Drop provisionally retained scanned-PDF ordinances ("redev_category_pdf_unreadable") whose full
# OCR text contains zero statutory TIF authority (e.g., non-TIF land sales or reconveyance deeds).
tif_ocr_verify_re <- "(?i)tax\\s+increment|11-74\\.4|special\\s+tax\\s+allocation|\\btif\\s+(?:fund|funds|assistance|district|note|dollars|money|financing|redevelopment)|incremental\\s+taxes"
n_before_ocr_verify <- nrow(rda_df)
rda_df <- rda_df |>
  filter(
    tif_verified_source != "redev_category_pdf_unreadable" |
      extracted_chars < 400L |
      grepl(tif_ocr_verify_re, coalesce(text_full, ""), perl = TRUE)
  )
if (nrow(rda_df) < n_before_ocr_verify) {
  cat(sprintf("Excluded %d scanned-PDF non-TIF ordinance(s) verified lacking TIF authority after full OCR.\n",
    n_before_ocr_verify - nrow(rda_df)))
}

parse_us_date <- function(x) {
  if (is.na(x) || !nzchar(trimws(x))) return(as.Date(NA))
  s <- str_squish(gsub("[.,]", " ", x))
  d <- suppressWarnings(as.Date(s, format = "%B %d %Y"))
  if (is.na(d)) d <- suppressWarnings(as.Date(s, format = "%b %d %Y"))
  if (is.na(d)) d <- suppressWarnings(as.Date(s, format = "%m/%d/%Y"))
  if (!is.na(d) && (d < as.Date("1984-01-01") || d > as.Date("2050-12-31"))) return(as.Date(NA))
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
addr_re <- paste0(
  "\\b([0-9]{1,5}(?:\\s*-\\s*[0-9]{1,5})?\\s+",
  "(?:North|South|East|West|[NSEW]\\.?\\s+)\\s*",
  "[A-Z0-9][A-Za-z0-9'. -]{1,30}?\\s+",
  "(?:Avenue|Ave\\.?|Street|St\\.?|Road|Rd\\.?|Boulevard|Blvd\\.?|Drive|Dr\\.?|",
  "Place|Pl\\.?|Court|Ct\\.?|Parkway|Pkwy\\.?|Terrace|Ter\\.?|Highway|Hwy\\.?|Lane|Ln\\.?|Way|Broadway))\\b"
)

# Extract only the ordinance caption (between ORDINANCE header and first WHEREAS), excluding boilerplate recitals
extract_ord_caption <- function(text_clean) {
  m <- str_match(text_clean, "(?i)((?:SUBSTITUTE\\s+)?(?:AN\\s+)?ORDINANCE[^W]{0,350}?)(?=\\bWHEREAS\\b)")
  if (!is.na(m[1, 2])) return(str_squish(m[1, 2]))
  ""
}

extract_amendment_sequence <- function(title_txt, ord_caption, ord_recitals) {
  # Remove TIF *district plan* amendment clauses (either leading "Amendment No. 2 to X TIF Plan ..." or
  # trailing "and associated amendment to X TIF Plan") so original RDAs paired with a TIF plan amendment
  # (e.g. SO2019-3236 Ickes Southbridge) are not misclassified as RDA amendments.
  strip_plan_amend <- function(x) {
    s <- gsub("(?i)and\\s+associated\\s+amendment\\s+to\\s+[^;]+?(?:plan|area|district)", "", coalesce(x, ""), perl = TRUE)
    s <- gsub("(?i)amendment\\s+(?:no\\.?|number)\\s*[0-9]+\\s+to\\s+[^;]{3,160}?(?:redevelopment\\s+(?:project\\s+and\\s+)?plan|plan\\s+and\\s+project|redevelopment\\s+(?:project\\s+)?area|district)", "", s, perl = TRUE)
    s
  }
  both <- paste(strip_plan_amend(title_txt), strip_plan_amend(ord_caption))

  if (grepl("(?i)second\\s+amended\\s+and\\s+restated", both, perl = TRUE)) return("Restated_2nd")
  if (grepl("(?i)third\\s+amended\\s+and\\s+restated", both, perl = TRUE)) return("Restated_3rd")
  if (grepl("(?i)amended\\s+and\\s+restated\\s+(?:[A-Za-z0-9 -]{0,40})?redevelopment\\s+agreement", both, perl = TRUE)) return("Restated")
  if (grepl("(?i)\\b(?:first|1st)\\s+amendment|amendment\\s+(?:no\\.?|number)\\s*1\\b", both, perl = TRUE)) return("1st")
  if (grepl("(?i)\\b(?:second|2nd)\\s+amendment|amendment\\s+(?:no\\.?|number)\\s*2\\b", both, perl = TRUE)) return("2nd")
  if (grepl("(?i)\\b(?:third|3rd)\\s+amendment|amendment\\s+(?:no\\.?|number)\\s*3\\b", both, perl = TRUE)) return("3rd")
  if (grepl("(?i)\\b(?:fourth|4th|fifth|5th|sixth|6th|seventh|7th|eighth|8th)\\s+amendment|amendment\\s+(?:no\\.?|number)\\s*[4-9]\\b", both, perl = TRUE)) return("4th+")

  # Explicit RDA amendment phrasing in title or caption (excluding "as amended from time to time" and
  # excluding multi-family HOME/loan restructurings paired with a brand-new TIF redevelopment agreement)
  if (grepl("(?i)amend(?:ed|ment|ing)\\s+(?:of|to)\\s+(?:a\\s+|the\\s+|previously\\s+executed\\s+|an\\s+amended\\s+and\\s+restated\\s+)?[^.;]{0,60}?redevelopment\\s+agreement|amended\\s+redevelopment\\s+agreement|revised\\s+redevelopment\\s+agreement|authorizing\\s+an?\\s+amendment\\s+to|modification\\s+of\\s+[^.;]{0,40}?redevelopment\\s+agreement|extension\\s+of\\s+[^.;]{0,40}?redevelopment\\s+agreement|assignment\\s+of\\s+[^.;]{0,40}?redevelopment\\s+agreement|termination\\s+of\\s+[^.;]{0,40}?redevelopment\\s+agreement|reconveyance|restructuring\\s+(?:of\\s+)?(?:the\\s+)?[^.;]{0,40}?redevelopment\\s+agreement", both, perl = TRUE)) {
    return("Amendment_Unspecified")
  }
  # Also check pre-Exhibit recitals for explicit amendment of a prior RDA or substitution of an Original Ordinance
  if (grepl("(?i)desires\\s+to\\s+(?:amend|modify|restate|terminate)\\s+(?:the\\s+)?(?:original\\s+)?redevelopment\\s+agreement|substitute\\s+the\\s+text\\s+hereof\\s+for\\s+the\\s+entirety\\s+of\\s+the\\s+original\\s+ordinance|execute\\s+(?:a|the)\\s+(?:first|second|third|fourth|fifth)?\\s*amendment\\s+to\\s+(?:the\\s+)?redevelopment\\s+agreement", ord_recitals, perl = TRUE)) {
    if (grepl("(?i)(?:first|1st)\\s+amendment\\s+to\\s+(?:the\\s+)?redevelopment", ord_recitals, perl = TRUE)) return("1st")
    if (grepl("(?i)(?:second|2nd)\\s+amendment\\s+to\\s+(?:the\\s+)?redevelopment", ord_recitals, perl = TRUE)) return("2nd")
    if (grepl("(?i)(?:third|3rd)\\s+amendment\\s+to\\s+(?:the\\s+)?redevelopment", ord_recitals, perl = TRUE)) return("3rd")
    return("Amendment_Unspecified")
  }
  "Original"
}

extract_tif_district <- function(text_clean, title_txt) {
  bad_tif_re <- "(?i)^(?:city|area|project|district|certain|proposed)$|\\b(?:journal|ordinance|such\\s+date|council|adopted|designated\\s+as|hereby)\\b"
  ms <- str_match_all(text_clean, "(?i)(?:for|within|in|of)\\s+the\\s+([A-Z][A-Za-z0-9/&'. -]{2,65}?)\\s+(?:Tax\\s+Increment\\s+Financing\\s+)?Redevelopment\\s+Project\\s+Area")[[1]]
  if (nrow(ms) > 0L) {
    for (r in seq_len(nrow(ms))) {
      cand <- str_squish(gsub("(?i)^(Expanded\\s+|Amended\\s+)", "", ms[r, 2], perl = TRUE))
      cand <- sub("^[A-Z](?=[A-Z][a-z])", "", cand, perl = TRUE)
      if (nchar(cand) >= 3L && !grepl(bad_tif_re, cand, perl = TRUE)) return(cand)
    }
  }
  m_fund <- str_match(text_clean, "(?i)\\b([A-Z0-9][A-Za-z0-9/&'. -]{2,55}?)\\s+Redevelopment\\s+Project\\s+Area\\s+Special\\s+Tax\\s+Allocation\\s+Fund")
  if (!is.na(m_fund[1, 2])) {
    cand <- str_squish(gsub("(?i)^.*\\b(?:the|of|for)\\s+", "", m_fund[1, 2], perl = TRUE))
    if (nchar(cand) >= 3L && !grepl(bad_tif_re, cand, perl = TRUE)) return(cand)
  }
  m2 <- str_match(coalesce(title_txt, ""), "(?i)([A-Z][A-Za-z0-9/&'. -]{2,55}?)\\s+(?:Tax\\s+Increment\\s+Financing|T\\.?I\\.?F\\.?)\\s+(?:Redevelopment\\s+Project\\s+Area|District|Area)")
  if (!is.na(m2[1, 2])) return(str_squish(m2[1, 2]))
  NA_character_
}

clean_developer_name <- function(ent) {
  if (is.na(ent) || !nzchar(ent)) return(NA_character_)
  s <- str_squish(ent)
  # Strip leading recital/OCR prefixes ("WHEREAS,", "REAS, DPD has preliminarily ... loan to", "developers ")
  s <- gsub(
    "(?i)^(?:(?:WHE)?REAS,?\\s*|S,\\s*|H\\s+)?(?:(?:DPD|DOH|HED|City|H)\\s+has\\s+preliminarily\\s+reviewed\\s+and\\s+approved\\s+the\\s+making\\s+of\\s+a\\s+loan\\s+to\\s+|(?:(?:Multi-?)?Family\\s+)?Housing\\s+Financing\\s+and\\s+certain\\s+other\\s+funding,?\\s+as\\s+provided\\s+herein,?\\s+to\\s+|Exhibit\\s+A\\s+attached\\s+hereto\\s+and\\s+made\\s+a\\s+part\\s+hereof\\s+to\\s+|City\\s+to\\s+provide\\s+financing\\s+to\\s+|LaSalle\\s+Street,\\s+Chicago,\\s+Illinois\\s+60602,\\s+and\\s+|developers?\\s+|WHEREAS,?\\s*)+",
    "", s, perl = TRUE
  )
  # Strip trailing financing/scope clauses attached to title entities
  s <- gsub(
    "(?i)(?:,?\\s+financed\\s+with\\b.*|\\s+(?:and\\s+(?:provision|issuance|allocation|utilization|associated)\\s+of\\b.*|revising\\s+commencement.*|utilizing\\s+tax\\s+increment.*|on\\s+vacant\\s+land.*|authorizing\\s+payment.*|involving\\s+sales.*|by\\s+excluding\\s+property.*))$",
    "", s, perl = TRUE
  )
  s <- str_squish(gsub("[.,;:]+$", "", s))
  if (nchar(s) < 3L || grepl("(?i)^(?:and\\s+|tax\\s+increment|tif\\b|additional\\s+city\\s+funds|(?:perform|construct|rehabilitate|develop|acquire|renovate|provide|fund|build|complete|install|replace|improve|establish|assist|support|finance|reimburse|pay|issue|execute|authorize)\\s+)", s, perl = TRUE)) {
    return(NA_character_)
  }
  s
}

extract_developer <- function(title_txt, text_clean) {
  t_s <- coalesce(title_txt, "")
  # 1. Standard "redevelopment agreement with [Developer]" titles
  m_t <- str_match(
    t_s,
    "(?i)(?:redevelopment\\s+agreement|loan\\s+agreement|restructuring\\s+agreement|financial\\s+assistance|grant)\\s+(?:with\\s+and\\s+[^;]{3,60}?\\s+(?:for|to)|with|to)\\s+([^;]{3,140}?)(?:\\s+(?:for|to\\s+(?:provide|fund|rehabilitate|construct|develop|acquire|extend|modify|amend|increase|decrease|perform)|regarding|concerning|at\\s+[0-9]|in\\s+connection)|$)"
  )
  if (!is.na(m_t[1, 2])) {
    ent <- clean_developer_name(m_t[1, 2])
    if (!is.na(ent)) return(ent)
  }
  # 2. Titles phrased as "agreement with [TIF/financial assistance] to [Developer]"
  m_t_to <- str_match(
    t_s,
    "(?i)(?:tax\\s+increment(?:al)?\\s+financing\\s*(?:\\(TIF\\)\\s*)?(?:assistance|funds)|additional\\s+city\\s+funds|financial\\s+assistance|eligible\\s+cost\\s+reimbursement)\\s+(?:and\\s+[^;]{3,60}?\\s+)?to\\s+([^;]{3,140}?)(?:\\s+(?:for|to\\s+(?:provide|fund|rehabilitate|construct|develop|acquire|extend|modify|amend|perform)|regarding|concerning|at\\s+[0-9]|in\\s+connection)|$)"
  )
  if (!is.na(m_t_to[1, 2])) {
    ent <- clean_developer_name(m_t_to[1, 2])
    if (!is.na(ent)) return(ent)
  }
  # 3. Pre-Exhibit recital "(the 'Developer')" pattern
  m_r <- str_match(
    text_clean,
    "([A-Z][A-Za-z0-9,&'. /-]{2,100}?(?:LLC|L\\.L\\.C\\.|LP|L\\.P\\.|Inc\\.?|Corp\\.?|Corporation|NFP|Partnership|Company|Association|Foundation))(?:,\\s+an?\\s+(?:Illinois|Delaware)[A-Za-z -]{2,40})?\\s*\\(\\s*(?:the\\s+)?[\"'](?:Developer|Borrower|Owner|Grantee)[\"']"
  )
  if (!is.na(m_r[1, 2])) {
    ent <- clean_developer_name(m_r[1, 2])
    if (!is.na(ent)) return(ent)
  }
  NA_character_
}

n_rda <- nrow(rda_df)
parsed_rows <- vector("list", n_rda)

for (i in seq_len(n_rda)) {
  row_m <- rda_df[i, ]
  mid <- row_m$matter_id
  rec <- row_m$record_number
  orig_rec <- row_m$original_record_number
  title_txt <- coalesce(row_m$title, "")
  clean_txt <- str_squish(coalesce(row_m$text_full, ""))
  clean_txt_addr <- collapse_ocr_spaced_street_nums(clean_txt)

  # Split pre-Exhibit ordinance text vs attached Exhibit A opening
  ex_pos <- regexpr("(?i)\\bEXHIBIT\\s+A\\b|<<<SEPARATE_EXHIBIT_PDF>>>", clean_txt, perl = TRUE)[1]
  ord_recitals <- if (!is.na(ex_pos) && ex_pos > 600L) substr(clean_txt, 1L, ex_pos - 1L) else substr(clean_txt, 1L, min(14000L, nchar(clean_txt)))
  ord_plus_ex <- substr(clean_txt, 1L, min(35000L, nchar(clean_txt)))
  ord_caption <- extract_ord_caption(ord_recitals)

  seq_label <- extract_amendment_sequence(title_txt, ord_caption, ord_recitals)
  is_amend <- seq_label != "Original"
  # Detect amendments that explicitly replace an unexecuted prior amendment ordinance (e.g., O2025-0019917
  # replacing unexecuted 2018 amendment O2018-532) so carried-forward cap increases are not double-counted.
  supersedes_unexec <- is_amend &&
    grepl("(?i)(?:have\\s+not\\s+executed|was\\s+not\\s+executed|never\\s+executed)[^.;]{0,80}?amendment", ord_recitals, perl = TRUE) &&
    grepl("(?i)replac(?:e|ing)\\s+the\\s+(?:revised\\s+|prior\\s+|original\\s+)?amendment", ord_recitals, perl = TRUE)

  # Parent ordinance citation (amendments only)
  parent_ord_num <- NA_character_
  parent_ord_date <- as.Date(NA)
  parent_journal_pages <- NA_character_

  if (is_amend) {
    raw_recs <- unique(str_extract_all(ord_recitals, "\\bS?[O0](?:19|20)[0-9]{2}-[0-9]{1,7}\\b")[[1]])
    found_recs <- unique(sub("^(S?)0((?:19|20)[0-9]{2}-)", "\\1O\\2", raw_recs, perl = TRUE))
    exclude_recs <- unique(na.omit(c(rec, orig_rec, sub("^S", "", rec))))
    found_recs <- setdiff(found_recs, exclude_recs)
    if (length(found_recs) > 0L) parent_ord_num <- found_recs[1]

    clauses <- str_split(ord_recitals, "(?i)(?=\\bWHEREAS\\b)")[[1]]
    wh_clauses <- clauses[grepl("(?i)^WHEREAS\\b", clauses, perl = TRUE)]
    if (length(wh_clauses) > 0L) clauses <- wh_clauses
    rda_clauses <- clauses[grepl("(?i)redevelopment\\s+agreement", clauses, perl = TRUE) &
      grepl("(?i)adopted|passed|authorized|entered\\s+into|dated\\s+as\\s+of", clauses, perl = TRUE)]
    if (length(rda_clauses) > 0L) {
      ord_clause <- rda_clauses[grepl("(?i)ordinance\\s+(?:adopted|passed)", rda_clauses, perl = TRUE)]
      target_clause <- if (length(ord_clause) > 0L) ord_clause[1] else rda_clauses[1]
      dt_match <- str_extract(target_clause, date_re)
      if (!is.na(dt_match)) parent_ord_date <- parse_us_date(dt_match)
      jp_match <- str_match(target_clause, "(?i)pages?\\s+([0-9]{3,6}\\s*(?:[-–]|through|to)\\s*[0-9]{3,6}|[0-9]{3,6})")
      if (!is.na(jp_match[1, 2])) parent_journal_pages <- str_squish(jp_match[1, 2])
    }
  }

  tif_dist <- extract_tif_district(ord_plus_ex, title_txt)
  if (is.na(tif_dist) && nchar(clean_txt) > 35000L) {
    tif_dist <- extract_tif_district(substr(clean_txt, 1L, min(200000L, nchar(clean_txt))), title_txt)
  }
  dev_ent <- extract_developer(title_txt, ord_plus_ex)

  addr_raw <- unique(c(
    str_extract_all(title_txt, addr_re)[[1]],
    str_extract_all(substr(clean_txt_addr, 1L, min(60000L, nchar(clean_txt_addr))), addr_re)[[1]]
  ))
  addr_norm <- unique(na.omit(normalize_address(addr_raw)))
  addr_norm <- addr_norm[!grepl("^121 N LA ?SALLE ST", addr_norm)]
  if (length(addr_norm) == 0L && nchar(clean_txt_addr) > 60000L) {
    addr_extra <- unique(str_extract_all(substr(clean_txt_addr, 60001L, min(250000L, nchar(clean_txt_addr))), addr_re)[[1]])
    addr_norm <- unique(na.omit(normalize_address(addr_extra)))
    addr_norm <- addr_norm[!grepl("^121 N LA ?SALLE ST", addr_norm)]
  }
  addr_norm <- head(addr_norm, 25L)

  # --- Extract full-agreement schedule (Section 3.01), Section 4.03 cap, budget, jobs & affordable covenants ---
  ref_dt <- coalesce(row_m$passed_date, row_m$final_action_date, row_m$introduction_date)
  sched <- extract_rda_schedule_and_terms(clean_txt, ref_date = ref_dt)

  # --- Dollar caps: check Finance Committee report, ordinance recitals, and cached first 25 pages ---
  old_cap <- NA_real_
  new_cap <- NA_real_
  stated_cap <- NA_real_

  # 1. Explicit old -> new TIF/City Funds/Note cap (handles spelled-out amounts before ($X) and legal redline delete/insert)
  words_before_dollar <- "(?:[A-Za-z0-9 ,/'\"-]{0,90}\\(?\\s*)?"
  if (is_amend) {
    m_pair <- str_match(
      clean_txt,
      paste0(
        "(?i)(?:city\\s+funds|tif\\s+(?:funds|assistance|incentive|subsidy)|maximum\\s+(?:city\\s+)?(?:funds|assistance|amount|reimbursement)|city\\s+note|principal\\s+amount)[^.;]{0,180}?",
        "from\\s+(?:up\\s+to\\s+|an?\\s+(?:original\\s+|maximum\\s+)?(?:amount\\s+of\\s+)?)?", words_before_dollar, dollar_re,
        "[^.;]{0,40}?\\s+to\\s+(?:up\\s+to\\s+|an?\\s+(?:new\\s+|revised\\s+|maximum\\s+)?(?:amount\\s+of\\s+)?)?", words_before_dollar, dollar_re
      )
    )
    if (is.na(m_pair[1, 1])) {
      m_pair <- str_match(
        ord_recitals,
        paste0("(?i)(?:increas|decreas|reduc)[a-z]{0,5}[^.;]{0,140}?from\\s+(?:up\\s+to\\s+)?", words_before_dollar, dollar_re, "[^.;]{0,40}?\\s+to\\s+(?:up\\s+to\\s+)?", words_before_dollar, dollar_re)
      )
    }
    if (is.na(m_pair[1, 1])) {
      # Legal redline: deleting "$X" and inserting "$Y" / replacing "$X" with "$Y" (guard against Change Orders / total Project costs)
      m_red <- str_match(
        clean_txt,
        paste0(
          "(?i)(?:city\\s+funds|tif\\s+(?:funds|assistance|incentive|subsidy)|maximum\\s+(?:city\\s+)?(?:funds|assistance|amount|reimbursement)|city\\s+note|principal\\s+amount|4\\.03)[^.;]{0,220}?",
          "(?:delet(?:e|ing)|replac(?:e|ing))[^.;]{0,100}?", dollar_re,
          "[^.;]{0,90}?(?:insert(?:ing)?|with|substitut(?:e|ing))[^.;]{0,100}?", dollar_re
        )
      )
      if (!is.na(m_red[1, 1]) && !grepl("(?i)change\\s+order|total\\s+project\\s+cost", m_red[1, 1])) {
        m_pair <- m_red
      }
    }
    if (!is.na(m_pair[1, 1]) && !supersedes_unexec) {
      old_cap <- parse_dollar_amount(m_pair[1, 2], m_pair[1, 3])
      new_cap <- parse_dollar_amount(m_pair[1, 4], m_pair[1, 5])
    } else if (is.na(m_pair[1, 1]) && !supersedes_unexec) {
      # "reduced amount of ... ($Y), as opposed to the original amount of $X"
      m_rev <- str_match(
        clean_txt,
        paste0("(?i)reduced\\s+(?:principal\\s+)?amount\\s+of[^.;]{0,90}?", dollar_re, "[^.;]{0,60}?(?:as\\s+opposed\\s+to|instead\\s+of|down\\s+from)[^.;]{0,40}?", dollar_re)
      )
      if (!is.na(m_rev[1, 1])) {
        new_cap <- parse_dollar_amount(m_rev[1, 2], m_rev[1, 3])
        old_cap <- parse_dollar_amount(m_rev[1, 4], m_rev[1, 5])
      } else {
        # "increase [City/TIF Funds] by $D to $Y" OR "additional grant/TIF/City Funds of $D ... for a total ... of $Y"
        # Require explicit TIF/City-Funds/grant wording and guard against Change Order thresholds ($25k/$100k)
        # and split-tranche payout descriptions ("$4M upon COC and an additional $1.8M for a total payment of $5.8M").
        m_inc <- str_match(
          clean_txt,
          paste0("(?i)(?:increas(?:e|ed|ing)[^.;]{0,100}?(?:city\\s+funds|tif\\s+(?:funds|assistance|incentive|subsidy|grant|note)|maximum\\s+(?:city\\s+)?(?:funds|assistance|amount|reimbursement)|city\\s+note|principal\\s+amount)[^.;]{0,60}?by\\s+(?:up\\s+to\\s+)?|additional\\s+(?:grant[-\\s]+of\\s+funds|tif\\s+(?:funds|assistance|grant|note)|city\\s+funds|funding|assistance|reimbursement)[^.;]{0,60}?)", words_before_dollar, dollar_re, "[^.;]{0,80}?(?:to\\s+(?:a\\s+(?:new\\s+)?(?:maximum|total|aggregate)\\s+(?:amount\\s+)?of\\s+)?|for\\s+a\\s+total\\s+(?:payment|amount|city\\s+funds|tif\\s+assistance)?\\s*(?:not\\s+to\\s+exceed\\s+|of\\s+)?)", words_before_dollar, dollar_re)
        )
        if (!is.na(m_inc[1, 1]) && !grepl("(?i)change\\s+order|total\\s+project\\s+cost", m_inc[1, 1])) {
          delta <- parse_dollar_amount(m_inc[1, 2], m_inc[1, 3])
          new_c <- parse_dollar_amount(m_inc[1, 4], m_inc[1, 5])
          if (!is.na(delta) && !is.na(new_c) && new_c > delta) {
            old_cap <- new_c - delta
            new_cap <- new_c
          }
        }
      }
    }
  }

  # 2. Single stated TIF cap (original RDAs or single-cap amendments)
  cap_patterns <- c(
    paste0("(?i)amo[uv]i?nt\\s+of\\s+notes?\\s+not\\s+to\\s+exceed\\s*:?\\s*", words_before_dollar, dollar_re),
    paste0("(?i)(?:increment|tif\\s+(?:funds|assistance|grant|note|incentive|subsidy|proceeds)|tax\\s+increment\\s+financing\\s+amount|maximum\\s+(?:amount\\s+of\\s+)?city\\s+funds|city\\s+funds|tax\\s+increment\\s+allocation\\s+revenue\\s+obligation)[^.;]{0,160}?(?:not\\s+to\\s+exceed|up\\s+to|equal\\s+to|maximum\\s+(?:principal\\s+)?(?:amount\\s+)?of|aggregate\\s+(?:principal\\s+)?amount\\s+(?:not\\s+to\\s+exceed|of)|lesser\\s+of\\s*(?:\\([a-z0-9i]+\\))?)\\s*", words_before_dollar, dollar_re),
    paste0("(?i)(?:not\\s+to\\s+exceed|up\\s+to|maximum\\s+(?:principal\\s+)?(?:amount\\s+)?of)\\s+", words_before_dollar, dollar_re, "\\s*\\)?\\s*(?:\\(\\s*[\"']?(?:tif\\s+funds|city\\s+funds|maximum\\s+city\\s+funds|city\\s+note)[\"']?\\s*\\)|(?:in\\s+|of\\s+)?(?:tif|tax\\s+increment|city\\s+funds|incremental\\s+taxes))"),
    paste0("(?i)lesser\\s+of\\s*(?:\\([a-z0-9i]+\\)\\s*)?", words_before_dollar, dollar_re, "\\s*\\)?\\s*(?:or|,)\\s*(?:\\([a-z0-9i]+\\)\\s*)?[0-9.]+%")
  )
  for (pat in cap_patterns) {
    m_c <- str_match(clean_txt, pat)
    if (!is.na(m_c[1, 1])) {
      cand_cap <- parse_dollar_amount(m_c[1, 2], m_c[1, 3])
      if (!is.na(cand_cap)) {
        stated_cap <- cand_cap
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

  # --- Completion dates (amendments; guard against TIF district termination/expiration dates) ---
  old_comp_dt <- as.Date(NA)
  new_comp_dt <- as.Date(NA)
  if (is_amend) {
    clean_norm <- normalize_sec301_ocr(clean_txt)
    dt_pair <- str_match(
      clean_norm,
      paste0("(?i)(?:project\\s+)?(?:completion|commencement|closing|certificate\\s+of\\s+completion|construction)\\s+(?:date|deadline)[^.;]{0,140}?from\\s+[\"'“]?(", date_re, ")[\"'”]?\\s+to\\s+[\"'“]?(", date_re, ")[\"'”]?")
    )
    if (is.na(dt_pair[1, 1])) {
      dt_pair <- str_match(
        clean_norm,
        paste0("(?i)(?:completion|commencement|closing|construction|section\\s+3\\.01)[^.;]{0,180}?(?:delet(?:e|ing)|replac(?:e|ing))[^.;]{0,80}?[\"'“]?(", date_re, ")[\"'”]?[^.;]{0,80}?(?:insert(?:ing)?|with|substitut(?:e|ing))[^.;]{0,80}?[\"'“]?(", date_re, ")[\"'”]?")
      )
    }
    if (!is.na(dt_pair[1, 1])) {
      old_comp_dt <- parse_us_date(dt_pair[1, 2])
      new_comp_dt <- parse_us_date(dt_pair[1, 3])
    } else {
      dt_ext <- str_match(
        clean_norm,
        paste0("(?i)(?:completion|commencement|construction|closing)\\s+(?:date|deadline)[^.;]{0,90}?(?:extended|modified|changed)\\s+(?:to|through|until)\\s+(", date_re, ")")
      )
      if (is.na(dt_ext[1, 1])) {
        dt_ext <- str_match(
          clean_norm,
          paste0("(?i)exten(?:d|ding|ded|sion\\s+of)[^.;]{0,100}?(?:project\\s+)?(?:completion|commencement|construction|certificate\\s+of\\s+completion|closing)\\s+(?:date|deadline)[^.;]{0,80}?(?:to|through|until)\\s+(", date_re, ")")
        )
      }
      if (is.na(dt_ext[1, 1])) {
        dt_ext <- str_match(
          clean_norm,
          paste0("(?i)(?:completed\\s+(?:by\\s+the\\s+developer(?:\\s+parties)?\\s+)?(?:no\\s+later\\s+than|on\\s+or\\s+before|prior\\s+to)|completion\\s+(?:date|deadline)[\"'”]?\\s+shall\\s+mean)\\s+(", date_re, ")")
        )
      }
      if (!is.na(dt_ext[1, 1])) {
        cand_ext <- parse_us_date(dt_ext[1, 2])
        if (!is.na(cand_ext) && (is.na(ref_dt) || cand_ext >= (ref_dt - 365L))) new_comp_dt <- cand_ext
      }
      if (is.na(new_comp_dt) && !is.na(sched$scheduled_completion_date) &&
        (is.na(ref_dt) || sched$scheduled_completion_date >= (ref_dt - 365L))) {
        new_comp_dt <- sched$scheduled_completion_date
      }
    }
  }

  # --- Change types (amendments ONLY; strictly scoped to title + caption + ordinance + opening of Exhibit A) ---
  # Strip boilerplate compliance-penalty reduction clauses ("reduced by $250,000 if Developer does not comply
  # with the Chicago Sustainable Development Policy", "reduced by $1" cost-underrun clawback) before checking
  # for genuine subsidy_cap_decrease.
  ctypes <- character()
  if (is_amend) {
    scope_txt <- paste(title_txt, ord_caption, ord_recitals, substr(clean_txt, 1L, min(30000L, nchar(clean_txt))))
    scope_no_penalty <- gsub(
      "(?i)(?:city\\s+funds|tif\\s+funds)[^.;]{0,45}?(?:will\\s+be\\s+|shall\\s+be\\s+)?reduced\\s+by\\s+\\$(?:1\\b|250,000)[^.;]{0,140}|reduce\\s+the\\s+total\\s+amount\\s+of\\s+the\\s+city\\s+funds\\s+by\\s+\\$250,000[^.;]{0,120}",
      " ", scope_txt, perl = TRUE
    )
    if (!is.na(new_comp_dt) || grepl("(?i)(?:exten(?:d|ded|ding|sion)|postpon|delay|revised\\s+completion|new\\s+completion)[^.;]{0,100}?(?:completion|commencement|construction|schedule|deadline|closing|certificate|occupancy|time)|(?:completion|commencement|construction|closing)\\s+date[^.;]{0,60}?(?:exten|modif|chang)", scope_txt, perl = TRUE)) {
      ctypes <- c(ctypes, "deadline_extension")
    }
    scope_no_orig_tranche <- gsub(
      "(?i)currently\\s+structured\\s+to\\s+provide[^.;]{0,280}|(?:an\\s+approved\\s+)?change\\s+order\\s+shall\\s+not[^.;]{0,280}|(?:shall\\s+not|not\\s+be\\s+deemed\\s+to|no\\s+obligation[^.;]{0,40}?)\\s+increas(?:e|ing)\\s+the\\s+(?:amount\\s+of\\s+)?(?:city|tif)\\s+funds",
      " ", scope_txt, perl = TRUE
    )
    if ((!is.na(old_cap) && !is.na(new_cap) && new_cap > old_cap) ||
      grepl("(?i)(?:increas(?:e|ed|ing)|additional|supplemental|add(?:ing)?)[^.;]{0,90}?(?:tif\\s+(?:funds|assistance|subsidy|note|grant)|city\\s+funds|maximum\\s+city|reimbursement\\s+amount|principal\\s+amount|interest\\s+rate)", scope_no_orig_tranche, perl = TRUE)) {
      ctypes <- c(ctypes, "subsidy_cap_increase")
    }
    if ((!is.na(old_cap) && !is.na(new_cap) && new_cap < old_cap) ||
      grepl("(?i)(?:decreas(?:e|ed|ing)|reduc(?:e|ed|ing|tion)|waiv(?:e|ing)\\s+[^.;]{0,40}?remaining|forego)[^.;]{0,90}?(?:tif\\s+(?:funds|assistance|subsidy|note)|city\\s+funds|maximum\\s+city|reimbursement\\s+amount|principal\\s+amount)", scope_no_penalty, perl = TRUE)) {
      ctypes <- c(ctypes, "subsidy_cap_decrease")
    }
    if (grepl("(?i)(?:modif|chang|revis|reduc|increas|amend)[^.;]{0,90}?(?:project\\s+scope|scope\\s+of\\s+(?:the\\s+)?project|affordable\\s+(?:housing\\s+)?units?|residential\\s+units?|dwelling\\s+units?|square\\s+feet|minimum\\s+assessed|project\\s+budget|jobs?\\s+requirement|occupancy\\s+covenant|payout\\s+terms?)", scope_txt, perl = TRUE)) {
      ctypes <- c(ctypes, "scope_or_unit_change")
    }
    if (grepl("(?i)(?:assign(?:ment|ing|ed)?|transfer(?:ring|red)?|assumption|substitut(?:e|ion))\\s+(?:of\\s+)?(?:the\\s+)?(?:redevelopment\\s+agreement|rda|developer|city\\s+note|interest|ownership)|change\\s+(?:in|of)\\s+(?:ownership|control)|new\\s+developer|restructuring\\s+agreement", scope_txt, perl = TRUE)) {
      ctypes <- c(ctypes, "transfer_or_assignment")
    }
    if (grepl("(?i)(?:event\\s+of\\s+default|waiv(?:e|er)\\s+of\\s+default|cure\\s+(?:of\\s+)?default|terminat(?:e|ion)\\s+of\\s+(?:the\\s+)?(?:redevelopment\\s+agreement|rda)|reconveyance|rescind|rescission)", scope_txt, perl = TRUE)) {
      ctypes <- c(ctypes, "default_or_termination")
    }
    ctypes <- unique(ctypes)
  }

  defers_to_exhibit <- is_amend &&
    is.na(old_cap) && is.na(new_cap) && is.na(old_comp_dt) && is.na(new_comp_dt) &&
    grepl("(?i)attached\\s+(?:hereto\\s+)?(?:and\\s+made\\s+a\\s+part\\s+hereof\\s+)?as\\s+exhibit", substr(clean_txt, 1L, min(18000L, nchar(clean_txt))), perl = TRUE)

  snippet <- NA_character_
  if (nchar(ord_recitals) > 0L) {
    m_sn <- str_match(ord_recitals, "(?i)(WHEREAS,[^;]{40,360}?(?:redevelopment\\s+agreement|not\\s+to\\s+exceed|completion|extend|amend)[^;]{0,180})")
    snippet <- if (!is.na(m_sn[1, 2])) substr(str_squish(m_sn[1, 2]), 1L, 380L) else substr(ord_recitals, 1L, 300L)
  }

  parsed_rows[[i]] <- tibble(
    matter_id = mid,
    record_number = rec,
    file_year = row_m$file_year,
    introduction_date = row_m$introduction_date,
    final_action_date = row_m$final_action_date,
    passed_flag = row_m$passed_flag,
    is_substitute = row_m$is_substitute,
    pdf_file = row_m$pdf_file,
    pdf_pages = row_m$pdf_pages,
    text_method = row_m$text_method,
    exhibit_file = row_m$exhibit_file,
    exhibit_pages = row_m$exhibit_pages,
    exhibit_text_method = row_m$exhibit_text_method,
    extracted_chars = row_m$extracted_chars,
    is_rda_amendment = is_amend,
    amendment_sequence = seq_label,
    supersedes_unexecuted_prior_amendment = supersedes_unexec,
    parent_ordinance_number = parent_ord_num,
    parent_ordinance_date = parent_ord_date,
    parent_journal_pages = parent_journal_pages,
    tif_district_name = tif_dist,
    developer_entity = dev_ent,
    property_addresses = list(addr_norm),
    pins = row_m$pins,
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
    defers_terms_to_exhibit = defers_to_exhibit,
    recital_snippet = snippet
  )
}

parsed <- bind_rows(parsed_rows)

# --- Resolve parent_matter_id back to elms_tif_matters.parquet ---
lookup_rec <- matters |>
  select(parent_mid = matter_id, record_number, original_record_number, parent_intro = introduction_date,
    parent_passed = passed_date, parent_final = final_action_date, parent_title = title) |>
  mutate(base_rec = sub("^S", "", coalesce(record_number, "")))

rec_map <- bind_rows(
  transmute(lookup_rec, match_rec = record_number, parent_mid),
  transmute(lookup_rec, match_rec = original_record_number, parent_mid),
  transmute(lookup_rec, match_rec = base_rec, parent_mid)
) |>
  filter(!is.na(match_rec), nzchar(match_rec)) |>
  distinct(match_rec, .keep_all = TRUE)

dev_tokens <- function(x) {
  toks <- unique(str_extract_all(tolower(gsub("[-/]", " ", coalesce(x, ""))), "[a-z0-9]{4,}")[[1]])
  toks <- toks[!grepl("^[0-9]{4}$", toks)]
  setdiff(toks, c(
    "chicago", "development", "redevelopment", "partners", "partnership", "limited",
    "company", "corp", "corporation", "associates", "ventures", "properties", "holdings", "group",
    "center", "housing", "community", "project", "north", "south", "east", "west", "street", "avenue",
    "illinois", "with", "agreement", "amendment", "first", "second", "third", "fourth", "fifth",
    "city", "owned", "lots", "sale", "property", "additional", "phase", "senior", "affordable",
    "building", "construction", "rehabilitation", "funds", "grant", "loan", "increment", "financing",
    "assistance", "section", "restructuring", "revised", "payout", "terms", "adjusting", "regarding",
    "related", "provision", "execution", "issuance", "various", "financial", "eligible", "area",
    "district", "plan", "families", "working", "program", "under", "from", "that", "this", "provide",
    "tax", "note", "notes", "bond", "bonds", "revenue", "multi", "family", "mixed", "income",
    "negotiated", "parcel", "parcels", "relief", "requirements", "certain", "concerning", "ordinance",
    "amended", "restated", "avenue", "street", "road", "boulevard", "drive", "north", "south", "east", "west"
  ))
}

norm_dev_core <- function(x) {
  s <- tolower(coalesce(as.character(x), ""))
  s <- gsub("\\b(?:l\\.?l\\.?c\\.?|l\\.?l\\.?p\\.?|l\\.?p\\.?|inc\\.?|incorporated|corp\\.?|corporation|nfp|limited|partnership|company|the)\\b", " ", s, perl = TRUE)
  s <- str_squish(gsub("[^a-z0-9]+", " ", s))
  na_if(s, "")
}

fine_tokens <- function(x) {
  toks <- unique(str_extract_all(tolower(coalesce(x, "")), "[a-z0-9]+")[[1]])
  setdiff(toks, c("the", "and", "for", "with", "from", "that", "this", "city", "chicago", "redevelopment", "agreement", "ordinance", "amendment", "llc", "inc", "corp", "nfp", "of", "to", "in", "at", "by", "on", "a", "an"))
}

# Precompute title + address segments on parsed RDAs for high-precision parent resolution
parsed_with_title <- parsed |>
  left_join(select(matters, matter_id, matter_title = title), by = "matter_id", relationship = "one-to-one") |>
  mutate(
    addr_str = vapply(property_addresses, function(a) if (length(a) == 0L) NA_character_ else paste(a, collapse = "; "), character(1)),
    ent_blob = paste(coalesce(developer_entity, ""), coalesce(matter_title, "")),
    dev_core = norm_dev_core(developer_entity),
    tif_norm = str_squish(gsub("[^a-z0-9]+", " ", tolower(coalesce(tif_district_name, ""))))
  )

orig_pool <- parsed_with_title |> filter(!is_rda_amendment)
amend_segs <- address_segments(parsed_with_title$matter_id[parsed_with_title$is_rda_amendment],
  parsed_with_title$addr_str[parsed_with_title$is_rda_amendment])
orig_segs <- address_segments(orig_pool$matter_id, orig_pool$addr_str)
amend_orig_addr_pairs <- if (nrow(amend_segs) > 0L && nrow(orig_segs) > 0L) {
  overlapping_segments(amend_segs, orig_segs, same_type = FALSE) |>
    rename(amend_mid = id, orig_mid = right_id)
} else {
  tibble(amend_mid = character(), orig_mid = character())
}

parsed_parent_id <- rep(NA_character_, nrow(parsed))
parsed_parent_method <- rep(NA_character_, nrow(parsed))

# Process amendments in chronological order so later amendments citing an earlier amendment
# (e.g., 2nd Amendment citing 1st Amendment's passage date) can trace back to the original RDA parent.
amend_order <- order(parsed$introduction_date, parsed$record_number)
for (i in amend_order) {
  if (!isTRUE(parsed$is_rda_amendment[i])) next
  p_rec <- parsed$parent_ordinance_number[i]
  p_dt <- parsed$parent_ordinance_date[i]
  cur_mid <- parsed$matter_id[i]
  cur_intro <- parsed$introduction_date[i]
  my_toks <- dev_tokens(parsed_with_title$ent_blob[i])
  my_dev_toks <- dev_tokens(parsed$developer_entity[i])
  my_dev_core <- parsed_with_title$dev_core[i]
  my_tif <- parsed_with_title$tif_norm[i]
  addr_hits <- amend_orig_addr_pairs$orig_mid[amend_orig_addr_pairs$amend_mid == cur_mid]

  # Tier 1: exact cited ordinance record number
  if (!is.na(p_rec)) {
    hit <- rec_map$parent_mid[match(p_rec, rec_map$match_rec)]
    if (!is.na(hit) && hit != cur_mid) {
      parsed_parent_id[i] <- hit
      parsed_parent_method[i] <- "ordinance_number_exact"
      next
    }
  }

  # Pre-2010 parent citations resolve downstream in build_portal_tif_crosswalk against 1984-2010 Journals
  if (!is.na(p_dt) && p_dt < as.Date("2010-12-01")) {
    parsed_parent_method[i] <- "predates_elms_2010"
    next
  }

  earlier_origs <- orig_pool |>
    filter(matter_id != cur_mid, !is.na(introduction_date), introduction_date < cur_intro)
  if (nrow(earlier_origs) == 0L) next

  # Helper: exact developer core match (works even for short or unspaced names like "NP Avenue O LLC" or "1525HP LLC")
  dev_core_match <- function(cands_df) {
    if (is.na(my_dev_core) || nchar(my_dev_core) < 4L) return(rep(FALSE, nrow(cands_df)))
    my_compact <- gsub(" ", "", my_dev_core, fixed = TRUE)
    cand_compact <- gsub(" ", "", coalesce(cands_df$dev_core, ""), fixed = TRUE)
    (!is.na(cands_df$dev_core) & (cands_df$dev_core == my_dev_core | cand_compact == my_compact)) |
      grepl(my_dev_core, tolower(cands_df$ent_blob), fixed = TRUE)
  }

  # Tier 2a: exact adoption date (+-3d) with mandatory compatibility check (prevents cross-project collisions
  # when a 2nd amendment cites the passage date of an earlier amendment rather than the original RDA)
  if (!is.na(p_dt)) {
    cands <- earlier_origs |>
      filter(abs(as.integer(coalesce(final_action_date, introduction_date) - p_dt)) <= 3L)
    if (nrow(cands) >= 1L) {
      dc_hit <- dev_core_match(cands)
      scores <- vapply(seq_len(nrow(cands)), function(k) {
        length(intersect(my_toks, dev_tokens(cands$ent_blob[k])))
      }, integer(1))
      if (sum(dc_hit) == 1L) {
        parsed_parent_id[i] <- cands$matter_id[which(dc_hit)[1]]
        parsed_parent_method[i] <- "adoption_date_and_entity"
        next
      } else if (max(scores) >= 1L && sum(scores == max(scores)) == 1L) {
        best_k <- which.max(scores)
        dev_ov_k <- length(intersect(my_dev_toks, dev_tokens(cands$ent_blob[best_k])))
        same_addr_k <- cands$matter_id[best_k] %in% addr_hits
        same_tif_k <- nzchar(my_tif) && nchar(my_tif) >= 4L && nzchar(cands$tif_norm[best_k]) &&
          (cands$tif_norm[best_k] == my_tif || grepl(substr(my_tif, 1L, min(nchar(my_tif), 8L)), cands$tif_norm[best_k], fixed = TRUE))
        # Guard against generic title-word collisions (e.g., "full service grocery store") when a recital cites
        # the wrong date: when developer_entity is known, require developer-name, address, or TIF corroboration.
        entity_ok_k <- if (length(my_dev_toks) >= 1L) {
          dev_ov_k >= 1L || same_addr_k || same_tif_k
        } else {
          max(scores) >= 2L || same_addr_k || same_tif_k
        }
        if (entity_ok_k) {
          parsed_parent_id[i] <- cands$matter_id[best_k]
          parsed_parent_method[i] <- if (nrow(cands) == 1L) "adoption_date_unique" else "adoption_date_and_entity"
          next
        }
      } else if (nrow(cands) == 1L) {
        # Only accept lone same-day candidate if address or TIF district confirms it is the same project
        same_addr <- cands$matter_id[1] %in% addr_hits
        same_tif <- nzchar(my_tif) && nchar(my_tif) >= 4L && nzchar(cands$tif_norm[1]) &&
          (cands$tif_norm[1] == my_tif || grepl(substr(my_tif, 1L, min(nchar(my_tif), 8L)), cands$tif_norm[1], fixed = TRUE))
        if (same_addr || same_tif) {
          parsed_parent_id[i] <- cands$matter_id[1]
          parsed_parent_method[i] <- "adoption_date_unique"
          next
        }
      }
    }

    # Tier 2a-bis: amendment cites the adoption date of an earlier resolved amendment (e.g., 2nd/3rd Amendment)
    prior_amends <- which(
      parsed$is_rda_amendment &
        !is.na(parsed_parent_id) &
        parsed$matter_id != cur_mid &
        !is.na(parsed$introduction_date) & parsed$introduction_date < cur_intro &
        abs(as.integer(coalesce(parsed$final_action_date, parsed$introduction_date) - p_dt)) <= 3L
    )
    if (length(prior_amends) > 0L) {
      pa_df <- parsed_with_title[prior_amends, , drop = FALSE]
      pa_dc <- dev_core_match(pa_df)
      pa_sc <- vapply(seq_len(nrow(pa_df)), function(k) {
        length(intersect(my_toks, dev_tokens(pa_df$ent_blob[k])))
      }, integer(1))
      if (sum(pa_dc) == 1L) {
        parsed_parent_id[i] <- parsed_parent_id[prior_amends[which(pa_dc)[1]]]
        parsed_parent_method[i] <- "via_prior_amendment_parent"
        next
      } else if (max(pa_sc) >= 2L && sum(pa_sc == max(pa_sc)) == 1L) {
        parsed_parent_id[i] <- parsed_parent_id[prior_amends[which.max(pa_sc)]]
        parsed_parent_method[i] <- "via_prior_amendment_parent"
        next
      }
    }

    # Tier 2b: execution-date lag (amendment cites RDA closing date 1-180d after Council passage) + >= 2 entity tokens
    cands_exec <- earlier_origs |>
      mutate(dd = as.integer(p_dt - coalesce(final_action_date, introduction_date))) |>
      filter(!is.na(dd), dd >= -30L, dd <= 180L)
    if (nrow(cands_exec) > 0L && (length(my_toks) >= 2L || !is.na(my_dev_core))) {
      dc_exec <- dev_core_match(cands_exec)
      scores <- vapply(seq_len(nrow(cands_exec)), function(k) {
        length(intersect(my_toks, dev_tokens(cands_exec$ent_blob[k])))
      }, integer(1))
      if (sum(dc_exec) == 1L) {
        parsed_parent_id[i] <- cands_exec$matter_id[which(dc_exec)[1]]
        parsed_parent_method[i] <- "execution_date_window_and_entity"
        next
      } else if (max(scores) >= 2L && sum(scores == max(scores)) == 1L) {
        parsed_parent_id[i] <- cands_exec$matter_id[which.max(scores)]
        parsed_parent_method[i] <- "execution_date_window_and_entity"
        next
      }
    }
  }

  # Tier 3: overlapping property address + >= 2 entity tokens OR developer-name match (tie-broken on fine phase/project words)
  cands_addr <- earlier_origs |> filter(matter_id %in% addr_hits)
  if (nrow(cands_addr) > 0L) {
    dc_addr <- dev_core_match(cands_addr)
    scores <- vapply(seq_len(nrow(cands_addr)), function(k) {
      length(intersect(my_toks, dev_tokens(cands_addr$ent_blob[k])))
    }, integer(1))
    dev_scores <- vapply(seq_len(nrow(cands_addr)), function(k) {
      length(intersect(my_dev_toks, dev_tokens(cands_addr$ent_blob[k])))
    }, integer(1))
    if (sum(dc_addr) == 1L) {
      parsed_parent_id[i] <- cands_addr$matter_id[which(dc_addr)[1]]
      parsed_parent_method[i] <- "address_and_entity_overlap"
      next
    }
    valid_addr <- which(scores >= 2L | dev_scores >= 1L)
    if (length(valid_addr) == 1L) {
      parsed_parent_id[i] <- cands_addr$matter_id[valid_addr[1]]
      parsed_parent_method[i] <- "address_and_entity_overlap"
      next
    } else if (length(valid_addr) > 1L) {
      top_a <- valid_addr[scores[valid_addr] == max(scores[valid_addr])]
      if (length(top_a) == 1L) {
        parsed_parent_id[i] <- cands_addr$matter_id[top_a[1]]
        parsed_parent_method[i] <- "address_and_entity_overlap"
        next
      }
      # Break same-campus address ties using fine-grained project/phase words (e.g., "Senior", "Phase", "1")
      my_fine <- fine_tokens(parsed_with_title$ent_blob[i])
      fine_sc <- vapply(top_a, function(k) length(intersect(my_fine, fine_tokens(cands_addr$ent_blob[k]))), integer(1))
      if (max(fine_sc) >= 2L && sum(fine_sc == max(fine_sc)) == 1L) {
        parsed_parent_id[i] <- cands_addr$matter_id[top_a[which.max(fine_sc)]]
        parsed_parent_method[i] <- "address_and_entity_overlap"
        next
      }
    }
  }

  # Tier 4: high-confidence entity token match (>= 2 distinctive non-stop tokens, unambiguous top match, compatible TIF)
  if (length(my_toks) >= 2L) {
    tif_ok <- if (nzchar(my_tif) && nchar(my_tif) >= 4L) {
      !nzchar(earlier_origs$tif_norm) | earlier_origs$tif_norm == my_tif |
        mapply(function(x) grepl(substr(my_tif, 1L, min(nchar(my_tif), 8L)), x, fixed = TRUE), earlier_origs$tif_norm)
    } else {
      rep(TRUE, nrow(earlier_origs))
    }
    cands_ent <- earlier_origs[tif_ok, , drop = FALSE]
    if (nrow(cands_ent) > 0L) {
      dc_ent <- dev_core_match(cands_ent)
      if (sum(dc_ent) == 1L) {
        parsed_parent_id[i] <- cands_ent$matter_id[which(dc_ent)[1]]
        parsed_parent_method[i] <- "entity_core_unique"
        next
      }
      scores <- vapply(seq_len(nrow(cands_ent)), function(k) {
        length(intersect(my_toks, dev_tokens(cands_ent$ent_blob[k])))
      }, integer(1))
      best_sc <- max(scores)
      if (best_sc >= 2L && sum(scores == best_sc) == 1L) {
        best_idx <- which.max(scores)
        dev_ov <- length(intersect(my_dev_toks, dev_tokens(cands_ent$ent_blob[best_idx])))
        if (dev_ov >= 1L || best_sc >= 3L) {
          parsed_parent_id[i] <- cands_ent$matter_id[best_idx]
          parsed_parent_method[i] <- "entity_tokens_unique"
        }
      }
    }
  }
}

# Attach parent-ordinance cap & deadline baselines for clean quantitative comparison
parent_baselines <- parsed |>
  select(
    parent_matter_id = matter_id,
    parent_stated_tif_cap = stated_tif_cap,
    parent_scheduled_completion_date = scheduled_completion_date
  )

parsed <- parsed |>
  mutate(
    parent_matter_id = parsed_parent_id,
    parent_match_method = parsed_parent_method
  ) |>
  left_join(parent_baselines, by = "parent_matter_id", relationship = "many-to-one") |>
  mutate(
    # Compute cap_change_vs_parent strictly from explicit amendment cap-modification clauses (new_tif_cap),
    # never from generic recital/sub-note stated_tif_cap amounts.
    cap_change_vs_parent = if_else(
      is_rda_amendment & !is.na(new_tif_cap) & !is.na(coalesce(old_tif_cap, parent_stated_tif_cap)),
      new_tif_cap - coalesce(old_tif_cap, parent_stated_tif_cap),
      NA_real_
    ),
    ext_days_vs_parent = if_else(
      is_rda_amendment & !is.na(new_completion_date) & !is.na(coalesce(old_completion_date, parent_scheduled_completion_date)),
      as.integer(new_completion_date - coalesce(old_completion_date, parent_scheduled_completion_date)),
      NA_integer_
    )
  ) |>
  relocate(parent_matter_id, parent_match_method, .after = parent_journal_pages) |>
  relocate(parent_stated_tif_cap, cap_change_vs_parent, parent_scheduled_completion_date, ext_days_vs_parent, .after = new_completion_date) |>
  arrange(introduction_date, record_number)

stopifnot(!anyDuplicated(parsed$matter_id))
cat(sprintf(
  "Parsed %d RDA ordinances: %d original, %d amendments (%d resolved to eLMS parent_matter_id, %d pre-2010 parents).\n",
  nrow(parsed),
  sum(!parsed$is_rda_amendment),
  sum(parsed$is_rda_amendment),
  sum(!is.na(parsed$parent_matter_id)),
  sum(parsed$parent_match_method %in% "predates_elms_2010")
))
print(count(parsed, amendment_sequence, sort = TRUE))
cat(sprintf(
  "Stated TIF cap: %d/%d; scheduled completion date: %d/%d (originals: %d/%d); relative months: %d; old+new cap: %d; new amend comp date: %d.\n",
  sum(!is.na(parsed$stated_tif_cap)), nrow(parsed),
  sum(!is.na(parsed$scheduled_completion_date)), nrow(parsed),
  sum(!is.na(parsed$scheduled_completion_date) & !parsed$is_rda_amendment), sum(!parsed$is_rda_amendment),
  sum(!is.na(parsed$scheduled_completion_months)),
  sum(!is.na(parsed$old_tif_cap) & !is.na(parsed$new_tif_cap)),
  sum(!is.na(parsed$new_completion_date))
))

SaveData(parsed, "matter_id", "../output/elms_tif_amendment_parsed.parquet")
