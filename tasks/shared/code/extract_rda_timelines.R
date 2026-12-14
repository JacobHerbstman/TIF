# Shared parser for Redevelopment Agreement (RDA) schedules, project budgets, and covenants.
# Used by both parse_rda_amendments.R (post-2010 eLMS full PDFs + Exhibit A) and
# parse_journal_tif_ordinances.R (1984-2010 City Council Journal full Exhibit A text).

parse_us_date_safe <- function(x, min_date = as.Date("1984-01-01"), max_date = as.Date("2045-12-31")) {
  if (is.na(x) || !nzchar(trimws(x))) return(as.Date(NA))
  s <- str_squish(gsub("[\\[\\].,]", " ", x, perl = TRUE))
  d <- suppressWarnings(as.Date(s, format = "%B %d %Y"))
  if (is.na(d)) d <- suppressWarnings(as.Date(s, format = "%b %d %Y"))
  if (is.na(d)) d <- suppressWarnings(as.Date(s, format = "%m/%d/%Y"))
  if (!is.na(d) && (d < min_date || d > max_date)) return(as.Date(NA))
  d
}

parse_dollar_safe <- function(num_str, mult_str = NA_character_, min_val = 5000, max_val = 5e9) {
  if (is.na(num_str) || !nzchar(num_str)) return(NA_real_)
  val <- suppressWarnings(as.numeric(gsub(",", "", num_str)))
  if (!is.finite(val)) return(NA_real_)
  mult <- tolower(coalesce(mult_str, ""))
  if (grepl("million", mult)) val <- val * 1e6
  if (grepl("thousand", mult)) val <- val * 1e3
  if (val < min_val || val > max_val) return(NA_real_)
  val
}

parse_months_phrase <- function(x) {
  if (is.na(x) || !nzchar(trimws(x))) return(NA_integer_)
  xl <- tolower(str_squish(gsub("[\\[\\]]", " ", x, perl = TRUE)))
  # Ordinal anniversaries: "second anniversary" = 24m, "third anniversary" = 36m, etc.
  if (grepl("anniversary", xl)) {
    if (grepl("first|1st", xl)) return(12L)
    if (grepl("second|2nd", xl)) return(24L)
    if (grepl("third|3rd", xl)) return(36L)
    if (grepl("fourth|4th", xl)) return(48L)
    if (grepl("fifth|5th", xl)) return(60L)
    if (grepl("sixth|6th", xl)) return(72L)
  }
  # Handle "one (1) year and three (3) months", "thirty-six (36) months", "twenty-four months", "two (2) years"
  yrs <- 0L
  mos <- 0L
  m_y <- str_match(xl, "(?:\\(([0-9]{1,2})\\)|\\b([0-9]{1,2})\\b)\\s*years?")
  if (!is.na(m_y[1, 1])) {
    yrs <- suppressWarnings(as.integer(coalesce(m_y[1, 2], m_y[1, 3])))
  } else if (grepl("years?", xl)) {
    yrs <- dplyr::case_when(
      grepl("\\bone\\b", xl) ~ 1L,
      grepl("\\btwo\\b", xl) ~ 2L,
      grepl("\\bthree\\b", xl) ~ 3L,
      grepl("\\bfour\\b", xl) ~ 4L,
      grepl("\\bfive\\b", xl) ~ 5L,
      TRUE ~ 0L
    )
  }
  m_m <- str_match(xl, "(?:\\(([0-9]{1,3})\\)|\\b([0-9]{1,3})\\b)\\s*months?")
  if (!is.na(m_m[1, 1])) {
    mos <- suppressWarnings(as.integer(coalesce(m_m[1, 2], m_m[1, 3])))
  } else if (grepl("months?", xl)) {
    mos <- dplyr::case_when(
      grepl("thirty[- ]?six", xl) ~ 36L,
      grepl("thirty[- ]?four", xl) ~ 34L,
      grepl("thirty[- ]?two", xl) ~ 32L,
      grepl("\\bthirty\\b", xl) ~ 30L,
      grepl("twenty[- ]?eight", xl) ~ 28L,
      grepl("twenty[- ]?seven", xl) ~ 27L,
      grepl("twenty[- ]?four", xl) ~ 24L,
      grepl("twenty[- ]?two", xl) ~ 22L,
      grepl("twenty[- ]?one", xl) ~ 21L,
      grepl("\\btwenty\\b", xl) ~ 20L,
      grepl("\\beighteen\\b", xl) ~ 18L,
      grepl("\\bsixteen\\b", xl) ~ 16L,
      grepl("\\bfifteen\\b", xl) ~ 15L,
      grepl("\\bfourteen\\b", xl) ~ 14L,
      grepl("\\btwelve\\b", xl) ~ 12L,
      grepl("\\bnine\\b", xl) ~ 9L,
      grepl("\\bsix\\b", xl) ~ 6L,
      grepl("\\bforty[- ]?eight\\b", xl) ~ 48L,
      grepl("\\bforty[- ]?two\\b", xl) ~ 42L,
      grepl("\\bsixty\\b", xl) ~ 60L,
      TRUE ~ 0L
    )
  }
  tot <- coalesce(yrs, 0L) * 12L + coalesce(mos, 0L)
  if (tot >= 3L && tot <= 180L) return(as.integer(tot))
  NA_integer_
}

# Collapse OCR-spaced street numbers ("3 4 3 SOUTH DEARBORN" -> "343 SOUTH DEARBORN")
collapse_ocr_spaced_street_nums <- function(txt) {
  if (is.na(txt) || !nzchar(txt)) return("")
  out <- txt
  for (iter in seq_len(5L)) {
    nxt <- gsub(
      "(?<![0-9])([0-9])\\s+([0-9])(?=(?:\\s+[0-9]){0,4}\\s+(?:North|South|East|West|[NSEW]\\.?\\s+[A-Z]))",
      "\\1\\2",
      out,
      perl = TRUE
    )
    if (identical(nxt, out)) break
    out <- nxt
  }
  out
}

# Locate the body of Section 3.01 (The Project / Construction) skipping any Table of Contents entry
locate_section_301_window <- function(clean_txt) {
  locs <- str_locate_all(clean_txt, "(?i)(?:Section\\s+)?3\\.0[1ilI]\\.?\\s+(?:The\\s+(?:Project|Facility)|Construction\\s+of\\s+the\\s+Project|Project\\s+Schedule)\\b")[[1]]
  if (nrow(locs) > 0L) {
    for (k in seq_len(nrow(locs))) {
      st <- locs[k, 1]
      win <- substr(clean_txt, st, min(nchar(clean_txt), st + 4000L))
      # Skip Table of Contents ("3.01 The Project ... 3.02 Scope Drawings...")
      if (!grepl("(?i)^(?:Section\\s+)?3\\.0[1ilI]\\.?\\s+[A-Za-z ]{4,35}[.0-9 ]{0,35}3\\.02\\b", win, perl = TRUE)) {
        m_end <- regexpr("(?i)\\b3\\.02\\.?\\s+Scope\\b", win, perl = TRUE)[1]
        if (!is.na(m_end) && m_end > 80L) win <- substr(win, 1L, m_end - 1L)
        return(win)
      }
    }
  }
  # Fallback: search directly around "begin/commence/complete (redevelopment) construction ... no later"
  m_fb <- regexpr("(?i)(?:begin|commence|comp[li1]ete)\\s+(?:redevelopment\\s+)?const[a-z]{2,6}tion[^.;]{0,200}(?:no\\s+later|not\\s+later|on\\s+or\\s+before|within\\s+[a-z0-9 ()-]{2,30}(?:month|year)|anniversary)", clean_txt, perl = TRUE)[1]
  if (!is.na(m_fb) && m_fb > 0L) {
    return(substr(clean_txt, max(1L, m_fb - 400L), min(nchar(clean_txt), m_fb + 2800L)))
  }
  ""
}

# Locate Section 4.03 (City Funds) body skipping Table of Contents
locate_section_403_window <- function(clean_txt) {
  locs <- str_locate_all(clean_txt, "(?i)(?:Section\\s+)?4\\.03\\.?\\s+City\\s+Funds\\b")[[1]]
  if (nrow(locs) > 0L) {
    for (k in seq_len(nrow(locs))) {
      st <- locs[k, 1]
      win <- substr(clean_txt, st, min(nchar(clean_txt), st + 5500L))
      if (!grepl("(?i)^(?:Section\\s+)?4\\.03\\.?\\s+City\\s+Funds\\s*[.0-9 ]{0,30}4\\.04\\b", win, perl = TRUE)) {
        return(win)
      }
    }
  }
  ""
}

extract_rda_schedule_and_terms <- function(clean_txt, ref_date = as.Date(NA)) {
  # Allow optional bracketed dates and missing space after comma: "[December 31, 2012]", "[October 31,2011]"
  date_re <- "(?:January|February|March|April|May|June|July|August|September|October|November|December|Jan\\.?|Feb\\.?|Mar\\.?|Apr\\.?|Aug\\.?|Sept?\\.?|Oct\\.?|Nov\\.?|Dec\\.?)\\s+[0-9]{1,2},?\\s*(?:19|20)[0-9]{2}"
  dollar_re <- "\\$\\s*([0-9]{1,3}(?:,[0-9]{3})+(?:\\.[0-9]{1,2})?|[0-9]+(?:\\.[0-9]{1,2})?)(?:\\s*(million|thousand))?"
  words_before_dollar <- "(?:[A-Za-z0-9 ,/'\"-]{0,90}\\(?\\s*)?"

  sec301 <- locate_section_301_window(clean_txt)
  sec403 <- locate_section_403_window(clean_txt)

  valid_schedule_date <- function(d) {
    if (is.na(d)) return(as.Date(NA))
    if (!is.na(ref_date)) {
      if (d < (ref_date - 365L * 4L) || d > (ref_date + 365L * 15L)) return(as.Date(NA))
    }
    d
  }

  # --- 1. Scheduled Commencement Date ---
  comm_dt <- as.Date(NA)
  search_301 <- if (nzchar(sec301)) sec301 else clean_txt
  comm_pats <- c(
    paste0("(?i)(?:commence|begin)\\s+(?:redevelopment\\s+)?const[a-z]{2,6}tion[^.;]{0,220}?(?:on\\s+or\\s+before|no\\s+later(?:\\s+than)?|not\\s+later\\s+than|by)\\s+(?:the\\s+date\\s+of\\s+)?\\[?(", date_re, ")\\]?"),
    paste0("(?i)commencement\\s+of\\s+(?:redevelopment\\s+)?const[a-z]{2,6}tion[^.;]{0,120}?(?:on\\s+or\\s+before|no\\s+later(?:\\s+than)?|not\\s+later\\s+than|by)\\s+\\[?(", date_re, ")\\]?"),
    paste0("(?i)(?:commence|begin)(?:d)?\\s+(?:the\\s+)?(?:project|rehabilitation|renovation|work|redevelopment)[^.;]{0,140}?(?:on\\s+or\\s+before|no\\s+later(?:\\s+than)?|not\\s+later\\s+than|by)\\s+\\[?(", date_re, ")\\]?")
  )
  for (pat in comm_pats) {
    m <- str_match(search_301, pat)
    if (!is.na(m[1, 2])) {
      cand <- valid_schedule_date(parse_us_date_safe(m[1, 2]))
      if (!is.na(cand)) {
        comm_dt <- cand
        break
      }
    }
  }

  # --- 2. Scheduled Completion Date (explicit calendar date, bracket & OCR tolerant) ---
  comp_dt <- as.Date(NA)
  comp_pats <- c(
    paste0("(?i)(?:substantially\\s+)?comp[li1]ete\\s+(?:redevelopment\\s+)?const[a-z]{2,6}tion[^.;]{0,250}?(?:on\\s+or\\s+before|no\\s+later(?:\\s+than)?|not\\s+later\\s+than|by)\\s+\\[?(", date_re, ")\\]?"),
    paste0("(?i)(?:substantially\\s+)?comp[li1]ete\\s+(?:the\\s+)?(?:project|faci[li1u]ty|rehabilitation|renovation|improvements|building|phase\\s+[i1]\\b)[^.;]{0,240}?(?:on\\s+or\\s+before|no\\s+later(?:\\s+than)?|not\\s+later\\s+than|by)\\s+\\[?(", date_re, ")\\]?"),
    paste0("(?i)conduct\\s+business\\s+operations(?:\\s+therein)?[^.;]{0,80}?(?:on\\s+or\\s+before|no\\s+later(?:\\s+than)?|not\\s+later\\s+than|by)\\s+\\[?(", date_re, ")\\]?"),
    paste0("(?i)comp[li1]etion\\s+of\\s+(?:(?:redevelopment\\s+)?const[a-z]{2,6}tion\\s+of\\s+)?the\\s+(?:project|faci[li1u]ty)[^.;]{0,140}?(?:on\\s+or\\s+before|no\\s+later(?:\\s+than)?|not\\s+later\\s+than|by)\\s+\\[?(", date_re, ")\\]?"),
    paste0("(?i)(?:scheduled|project)\\s+comp[li1]etion\\s+date[\"'”]?\\s+(?:shall\\s+mean|means|is|of)\\s+\\[?(", date_re, ")\\]?")
  )
  for (haystack in unique(c(search_301, clean_txt))) {
    if (!is.na(comp_dt)) break
    for (pat in comp_pats) {
      m <- str_match(haystack, pat)
      if (!is.na(m[1, 2])) {
        cand <- valid_schedule_date(parse_us_date_safe(m[1, 2]))
        if (!is.na(cand)) {
          comp_dt <- cand
          break
        }
      }
    }
  }

  # --- 3. Relative Completion Horizon (e.g., "24 months of/after Closing/Commencement", "third anniversary of Closing Date") ---
  comp_months <- NA_integer_
  rel_pats <- c(
    "(?i)(?:substantially\\s+)?comp[li1]ete\\s+(?:(?:redevelopment\\s+)?const[a-z]{2,6}tion(?:\\s+of)?\\s+)?(?:the\\s+)?(?:project|faci[li1u]ty|improvements|rehabilitation|thereof)?[^.;]{0,180}?(?:no\\s+later(?:\\s+than)?|not\\s+later\\s+than|within)\\s+\\[?(?:the\\s+)?([A-Za-z0-9 ()-]{3,55}?(?:months?|years?|anniversary))\\]?\\s+(?:after|following|from|of)",
    "(?i)comp[li1]ete\\s+(?:redevelopment\\s+)?const[a-z]{2,6}tion[^.;]{0,180}?(?:no\\s+later(?:\\s+than)?|not\\s+later\\s+than|within)\\s+\\[?(?:the\\s+)?([A-Za-z0-9 ()-]{3,55}?(?:months?|years?|anniversary))\\]?\\s+(?:after|following|from|of)"
  )
  for (haystack in unique(c(search_301, clean_txt))) {
    if (!is.na(comp_months)) break
    for (pat in rel_pats) {
      m <- str_match(haystack, pat)
      if (!is.na(m[1, 2])) {
        val <- parse_months_phrase(m[1, 2])
        if (!is.na(val)) {
          comp_months <- val
          break
        }
      }
    }
  }

  # --- 4. Section 4.03 Maximum City Funds Cap (if ordinance caption omitted it) ---
  sec403_cap <- NA_real_
  if (nzchar(sec403)) {
    m_403 <- str_match(
      sec403,
      paste0("(?i)(?:lesser\\s+of\\s*(?:\\([a-z0-9i]+\\)\\s*)?|not\\s+to\\s+exceed\\s+|maximum\\s+(?:amount\\s+of\\s+)?city\\s+funds[^.;]{0,80}?(?:of|exceed)\\s+)", words_before_dollar, dollar_re)
    )
    if (!is.na(m_403[1, 2])) {
      sec403_cap <- parse_dollar_safe(m_403[1, 2], m_403[1, 3])
    }
  }

  # --- 5. Total Project Budget ---
  budget_val <- NA_real_
  m_bud <- str_match(
    clean_txt,
    paste0("(?i)(?:total\\s+project\\s+cost|project\\s+budget|total\\s+cost\\s+of\\s+the\\s+project)[^.;]{0,120}?(?:estimated\\s+to\\s+be\\s+|approximately\\s+|equal\\s+to\\s+|of\\s+|is\\s+)", words_before_dollar, dollar_re)
  )
  if (!is.na(m_bud[1, 2])) {
    budget_val <- parse_dollar_safe(m_bud[1, 2], m_bud[1, 3], min_val = 50000, max_val = 1e10)
  }

  # --- 6. Jobs & Affordable Units Covenants ---
  jobs_fte <- NA_integer_
  m_job <- str_match(
    clean_txt,
    "(?i)(?:minimum\\s+of|at\\s+least|create\\s+and\\s+retain|retain\\s+and\\s+create|employ\\s+at\\s+least)\\s+(?:[A-Za-z -]{0,35}\\(?\\s*)?([0-9]{1,5})\\s*\\)?\\s*(?:full[- ]time\\s+equivalent|fte\\b|permanent\\s+full[- ]time)"
  )
  if (!is.na(m_job[1, 2])) {
    jv <- suppressWarnings(as.integer(m_job[1, 2]))
    if (!is.na(jv) && jv >= 1L && jv <= 25000L) jobs_fte <- jv
  }

  aff_units <- NA_integer_
  m_aff <- str_match(
    clean_txt,
    "(?i)(?:at\\s+least|minimum\\s+of|contain|consist\\s+of|provide)\\s+(?:[A-Za-z -]{0,30}\\(?\\s*)?([0-9]{1,4})\\s*\\)?\\s*(?:affordable\\s+(?:housing\\s+|residential\\s+|rental\\s+|dwelling\\s+)?units?|units?\\s+(?:that\\s+are\\s+|shall\\s+be\\s+)?affordable)"
  )
  if (!is.na(m_aff[1, 2])) {
    av <- suppressWarnings(as.integer(m_aff[1, 2]))
    if (!is.na(av) && av >= 1L && av <= 5000L) aff_units <- av
  }

  list(
    scheduled_commencement_date = comm_dt,
    scheduled_completion_date = comp_dt,
    scheduled_completion_months = comp_months,
    sec403_city_funds_cap = sec403_cap,
    total_project_budget = budget_val,
    jobs_covenant_fte = jobs_fte,
    affordable_units_covenant = aff_units
  )
}
