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
source("../../shared/code/extract_rda_timelines.R")

matters <- arrow::read_parquet("../input/elms_tif_matters.parquet")
pdf_text <- arrow::read_parquet("../output/elms_rda_pdf_text.parquet")

rda_df <- pdf_text |>
  inner_join(
    select(matters, matter_id, original_record_number, file_year, introduction_date,
      final_action_date, passed_date, passed_flag, is_substitute, title, spending_channel),
    by = "matter_id", relationship = "one-to-one"
  )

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
  m <- str_match(text_clean, "(?i)(?:for|within|in|of)\\s+the\\s+([A-Z][A-Za-z0-9/&'. -]{2,65}?)\\s+(?:Tax\\s+Increment\\s+Financing\\s+)?Redevelopment\\s+Project\\s+Area")
  if (!is.na(m[1, 2])) {
    cand <- str_squish(gsub("(?i)^(Expanded\\s+|Amended\\s+)", "", m[1, 2], perl = TRUE))
    if (nchar(cand) >= 3L && !grepl("(?i)^(city|area|project|district|certain|proposed)$", cand)) return(cand)
  }
  m_fund <- str_match(text_clean, "(?i)\\b([A-Z0-9][A-Za-z0-9/&'. -]{2,55}?)\\s+Redevelopment\\s+Project\\s+Area\\s+Special\\s+Tax\\s+Allocation\\s+Fund")
  if (!is.na(m_fund[1, 2])) {
    cand <- str_squish(gsub("(?i)^.*\\b(?:the|of|for)\\s+", "", m_fund[1, 2], perl = TRUE))
    if (nchar(cand) >= 3L && !grepl("(?i)^(city|area|project|district|certain|proposed)$", cand)) return(cand)
  }
  m2 <- str_match(coalesce(title_txt, ""), "(?i)([A-Z][A-Za-z0-9/&'. -]{2,55}?)\\s+(?:Tax\\s+Increment\\s+Financing|T\\.?I\\.?F\\.?)\\s+(?:Redevelopment\\s+Project\\s+Area|District|Area)")
  if (!is.na(m2[1, 2])) return(str_squish(m2[1, 2]))
  NA_character_
}

extract_developer <- function(title_txt, text_clean) {
  m_t <- str_match(
    coalesce(title_txt, ""),
    "(?i)(?:redevelopment\\s+agreement|loan\\s+agreement|restructuring\\s+agreement|financial\\s+assistance|grant)\\s+(?:with\\s+and\\s+[^;]{3,60}?\\s+(?:for|to)|with|to)\\s+([^;]{3,140}?)(?:\\s+(?:for|to\\s+(?:provide|fund|rehabilitate|construct|develop|acquire|extend|modify|amend|increase|decrease)|regarding|concerning|at\\s+[0-9]|in\\s+connection)|$)"
  )
  if (!is.na(m_t[1, 2])) {
    ent <- str_squish(gsub("[.,;:]+$", "", m_t[1, 2]))
    if (nchar(ent) >= 3L && !grepl("(?i)^and\\s+", ent)) return(ent)
  }
  m_r <- str_match(
    text_clean,
    "([A-Z][A-Za-z0-9,&'. /-]{2,100}?(?:LLC|L\\.L\\.C\\.|LP|L\\.P\\.|Inc\\.?|Corp\\.?|Corporation|NFP|Partnership|Company|Association|Foundation))(?:,\\s+an?\\s+(?:Illinois|Delaware)[A-Za-z -]{2,40})?\\s*\\(\\s*(?:the\\s+)?[\"'](?:Developer|Borrower|Owner|Grantee)[\"']"
  )
  if (!is.na(m_r[1, 2])) return(str_squish(m_r[1, 2]))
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
    if (!is.na(m_pair[1, 1])) {
      old_cap <- parse_dollar_amount(m_pair[1, 2], m_pair[1, 3])
      new_cap <- parse_dollar_amount(m_pair[1, 4], m_pair[1, 5])
    } else {
      # "reduced amount of ... ($Y), as opposed to the original amount of $X"
      m_rev <- str_match(
        clean_txt,
        paste0("(?i)reduced\\s+(?:principal\\s+)?amount\\s+of[^.;]{0,90}?", dollar_re, "[^.;]{0,60}?(?:as\\s+opposed\\s+to|instead\\s+of|down\\s+from)[^.;]{0,40}?", dollar_re)
      )
      if (!is.na(m_rev[1, 1])) {
        new_cap <- parse_dollar_amount(m_rev[1, 2], m_rev[1, 3])
        old_cap <- parse_dollar_amount(m_rev[1, 4], m_rev[1, 5])
      } else {
        # "increase ... by $D to $Y"
        m_inc <- str_match(
          clean_txt,
          paste0("(?i)increas(?:e|ed|ing)[^.;]{0,120}?by\\s+(?:up\\s+to\\s+)?", words_before_dollar, dollar_re, "[^.;]{0,80}?to\\s+(?:a\\s+(?:new\\s+)?(?:maximum|total|aggregate)\\s+(?:amount\\s+)?of\\s+)?", words_before_dollar, dollar_re)
        )
        if (!is.na(m_inc[1, 1])) {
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
    dt_pair <- str_match(
      clean_txt,
      paste0("(?i)(?:project\\s+)?(?:completion|commencement|closing|certificate\\s+of\\s+completion|construction)\\s+(?:date|deadline)[^.;]{0,120}?from\\s+[\"'“]?(", date_re, ")[\"'”]?\\s+to\\s+[\"'“]?(", date_re, ")[\"'”]?")
    )
    if (is.na(dt_pair[1, 1])) {
      dt_pair <- str_match(
        clean_txt,
        paste0("(?i)(?:completion|commencement|closing|construction|section\\s+3\\.01)[^.;]{0,140}?(?:delet(?:e|ing)|replac(?:e|ing))[^.;]{0,60}?[\"'“]?(", date_re, ")[\"'”]?[^.;]{0,60}?(?:insert(?:ing)?|with|substitut(?:e|ing))[^.;]{0,60}?[\"'“]?(", date_re, ")[\"'”]?")
      )
    }
    if (!is.na(dt_pair[1, 1])) {
      old_comp_dt <- parse_us_date(dt_pair[1, 2])
      new_comp_dt <- parse_us_date(dt_pair[1, 3])
    } else {
      dt_ext <- str_match(
        clean_txt,
        paste0("(?i)(?:completion|commencement|construction|closing)\\s+(?:date|deadline)[^.;]{0,80}?(?:extended|modified|changed)\\s+(?:to|through|until)\\s+(", date_re, ")")
      )
      if (is.na(dt_ext[1, 1])) {
        dt_ext <- str_match(
          clean_txt,
          paste0("(?i)exten(?:d|ding|ded|sion\\s+of)[^.;]{0,100}?(?:project\\s+)?(?:completion|commencement|construction|certificate\\s+of\\s+completion|closing)\\s+(?:date|deadline)[^.;]{0,80}?(?:to|through|until)\\s+(", date_re, ")")
        )
      }
      if (is.na(dt_ext[1, 1])) {
        dt_ext <- str_match(
          clean_txt,
          paste0("(?i)(?:completed\\s+(?:by\\s+the\\s+developer(?:\\s+parties)?\\s+)?(?:no\\s+later\\s+than|on\\s+or\\s+before)|completion\\s+(?:date|deadline)[\"'”]?\\s+shall\\s+mean)\\s+(", date_re, ")")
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
  ctypes <- character()
  if (is_amend) {
    scope_txt <- paste(title_txt, ord_caption, ord_recitals, substr(clean_txt, 1L, min(30000L, nchar(clean_txt))))
    if (!is.na(new_comp_dt) || grepl("(?i)(?:exten(?:d|ded|ding|sion)|postpon|delay|revised\\s+completion|new\\s+completion)[^.;]{0,100}?(?:completion|commencement|construction|schedule|deadline|closing|certificate|occupancy|time)|(?:completion|commencement|construction|closing)\\s+date[^.;]{0,60}?(?:exten|modif|chang)", scope_txt, perl = TRUE)) {
      ctypes <- c(ctypes, "deadline_extension")
    }
    if ((!is.na(old_cap) && !is.na(new_cap) && new_cap > old_cap) ||
      grepl("(?i)(?:increas(?:e|ed|ing)|additional|supplemental|add(?:ing)?)[^.;]{0,90}?(?:tif\\s+(?:funds|assistance|subsidy|note|grant)|city\\s+funds|maximum\\s+city|reimbursement\\s+amount|principal\\s+amount|interest\\s+rate)", scope_txt, perl = TRUE)) {
      ctypes <- c(ctypes, "subsidy_cap_increase")
    }
    if ((!is.na(old_cap) && !is.na(new_cap) && new_cap < old_cap) ||
      grepl("(?i)(?:decreas(?:e|ed|ing)|reduc(?:e|ed|ing|tion)|waiv(?:e|ing)\\s+[^.;]{0,40}?remaining|forego)[^.;]{0,90}?(?:tif\\s+(?:funds|assistance|subsidy|note)|city\\s+funds|maximum\\s+city|reimbursement\\s+amount|principal\\s+amount)", scope_txt, perl = TRUE)) {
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
  toks <- str_extract_all(tolower(coalesce(x, "")), "[a-z0-9]{4,}")[[1]]
  setdiff(toks, c("chicago", "development", "redevelopment", "partners", "partnership", "limited",
    "company", "corp", "corporation", "associates", "ventures", "properties", "holdings", "group",
    "center", "housing", "community", "project", "north", "south", "east", "west", "street", "avenue",
    "illinois", "with", "agreement", "amendment", "first", "second", "third", "fourth", "fifth"))
}

parsed_parent_id <- rep(NA_character_, nrow(parsed))
parsed_parent_method <- rep(NA_character_, nrow(parsed))

for (i in seq_len(nrow(parsed))) {
  if (!isTRUE(parsed$is_rda_amendment[i])) next
  p_rec <- parsed$parent_ordinance_number[i]
  p_dt <- parsed$parent_ordinance_date[i]
  cur_mid <- parsed$matter_id[i]
  cur_intro <- parsed$introduction_date[i]

  if (!is.na(p_rec)) {
    hit <- rec_map$parent_mid[match(p_rec, rec_map$match_rec)]
    if (!is.na(hit) && hit != cur_mid) {
      parsed_parent_id[i] <- hit
      parsed_parent_method[i] <- "ordinance_number_exact"
      next
    }
  }

  if (!is.na(p_dt)) {
    if (p_dt < as.Date("2010-12-01")) {
      parsed_parent_method[i] <- "predates_elms_2010"
      next
    }
    cands <- parsed |>
      filter(
        matter_id != cur_mid,
        !is.na(introduction_date),
        introduction_date < cur_intro,
        abs(as.integer(coalesce(final_action_date, introduction_date) - p_dt)) <= 3L
      )
    if (nrow(cands) == 1L) {
      parsed_parent_id[i] <- cands$matter_id[1]
      parsed_parent_method[i] <- "adoption_date_unique"
    } else if (nrow(cands) > 1L) {
      my_toks <- dev_tokens(paste(parsed$developer_entity[i], parsed$tif_district_name[i]))
      scores <- vapply(seq_len(nrow(cands)), function(k) {
        length(intersect(my_toks, dev_tokens(paste(cands$developer_entity[k], cands$tif_district_name[k]))))
      }, integer(1))
      if (max(scores) >= 1L && sum(scores == max(scores)) == 1L) {
        parsed_parent_id[i] <- cands$matter_id[which.max(scores)]
        parsed_parent_method[i] <- "adoption_date_and_entity"
      }
    }
  }
}

parsed <- parsed |>
  mutate(
    parent_matter_id = parsed_parent_id,
    parent_match_method = parsed_parent_method
  ) |>
  relocate(parent_matter_id, parent_match_method, .after = parent_journal_pages) |>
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
