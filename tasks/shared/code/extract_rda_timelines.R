# Shared parser for Redevelopment Agreement (RDA) schedules, project budgets, and covenants.
# Used by both parse_rda_amendments.R (post-2010 eLMS full PDFs + Exhibit A) and
# parse_journal_tif_ordinances.R (1984-2010 City Council Journal full Exhibit A text).
#
# Design principles:
#   - Never fall back to unbounded whole-document scanning for completion dates (prevents
#     capturing TIF expiration dates, bond maturities, or operating-covenant compliance periods).
#   - Locate Section 3.01 (The Project / Construction) directly or via Section 3.02 lookback,
#     skipping Table of Contents entries and Bond Indenture Section 3.01 ("Redemption of Bonds").
#   - Preserve exact precision (exact_day vs month_end vs relative_months), relative anchor
#     (closing_date vs commencement_of_construction), multi-phase / prior-completion flags, and
#     a verbatim 300-char Section 3.01 evidence snippet for every extracted schedule.

month_end_date <- function(yr, mo) {
  first_dt <- suppressWarnings(as.Date(sprintf("%04d-%02d-01", yr, mo)))
  if (is.na(first_dt)) return(as.Date(NA))
  seq(first_dt, by = "1 month", length.out = 2L)[2L] - 1L
}

# Clean common OCR defects inside a narrow Section 3.01 clause window before date/horizon matching
normalize_sec301_ocr <- function(s) {
  if (is.na(s) || !nzchar(s)) return("")
  out <- s
  # Strip inline Council Journal running headers broken mid-sentence across page turns
  # (e.g. "no later than 40670 JOURNAL-CITY COUNCIL-CHICAGO 1/11/2005 the fourth (4*) anniversary")
  out <- gsub("(?i)\\b[0-9]{3,6}\\s+J\\s*O\\s*U\\s*R\\s*N\\s*A\\s*L[-— .]+CITY\\s*COUNCIL[-— .]+CHICAGO\\s+[0-9/]{6,10}\\b", " ", out, perl = TRUE)
  out <- gsub("(?i)\\b[0-9/]{6,10}\\s+R\\s*E\\s*P\\s*O\\s*R\\s*T\\s*S\\s+O\\s*F\\s+C\\s*O\\s*M\\s*M\\s*I\\s*T\\s*T\\s*E\\s*E\\s*S\\s+[0-9]{3,6}\\b", " ", out, perl = TRUE)
  # Collapse bold-layer doubled words/tokens produced by layered PDF fonts
  # (e.g. "With With respect respect ... October 31, 31, 2021" in O2020-1543)
  out <- gsub("\\b([A-Za-z]{2,}|[0-9]{1,2})(?:,\\s*|\\s+)\\1\\b", "\\1", out, perl = TRUE)
  # Collapse OCR-spaced month names ("J u n e" -> "June", "J u l y" -> "July")
  out <- gsub("(?i)\\bJ\\s+u\\s+n\\s+e\\b", "June", out, perl = TRUE)
  out <- gsub("(?i)\\bJ\\s+u\\s+l\\s+y\\b", "July", out, perl = TRUE)
  out <- gsub("(?i)\\bM\\s+a\\s+y\\b", "May", out, perl = TRUE)
  out <- gsub("(?i)\\bA\\s+p\\s+r\\s+i\\s+l\\b", "April", out, perl = TRUE)
  out <- gsub("(?i)\\bM\\s+a\\s+r\\s+c\\s+h\\b", "March", out, perl = TRUE)
  out <- gsub("(?i)\\bMav\\b", "May", out, perl = TRUE)
  out <- gsub("(?i)\\bJulv\\b", "July", out, perl = TRUE)
  out <- gsub("(?i)\\bMeuch\\b", "March", out, perl = TRUE)
  # Normalize common OCR word defects inside construction/completion clauses
  out <- gsub("(?i)\\bcornplet", "complet", out, perl = TRUE)
  out <- gsub("(?i)\\brehabilit[a-z]{1,2}fion\\b|\\brehabilitaiion\\b|\\brehabilitatlon\\b", "rehabilitation", out, perl = TRUE)
  out <- gsub("(?i)\\bconstmction\\b|\\bconstraction\\b|\\bconstrucfion\\b|\\bcon\\.struclion\\b|\\bconstmcfion\\b", "construction", out, perl = TRUE)
  out <- gsub("(?i)\\bmontiis\\b|\\bmonthis\\b|\\bmonlhs\\b", "months", out, perl = TRUE)
  out <- gsub("(?i)\\bofthe\\b", "of the", out, perl = TRUE)
  out <- gsub("(?i)\\bthirtysix\\b", "thirty-six", out, perl = TRUE)
  out <- gsub("(?i)\\btwentyfour\\b", "twenty-four", out, perl = TRUE)
  out <- gsub("(?i)\\bsbc\\s*\\(\\s*6\\s*\\)", "six (6)", out, perl = TRUE)
  out <- gsub("(?i)\\(([1-6])[^0-9A-Za-z)]+\\)(\\s+anniversary)", "(\\1th)\\2", out, perl = TRUE)
  # Collapse OCR-spaced 4-digit years ("2 007" -> "2007", "1 999" -> "1999")
  out <- gsub("\\b(19|20)\\s+([0-9]{2})\\b", "\\1\\2", out, perl = TRUE)
  out <- gsub("\\b([12])\\s+(0[0-9]{2}|9[89][0-9])\\b", "\\1\\2", out, perl = TRUE)
  # Collapse OCR-spaced 2-digit day numbers ("December 3 1 , 1998" or "December 3 1 . 2012" -> "December 31, 1998")
  months_re <- "(?:January|February|March|April|May|June|July|August|September|October|November|December|Jan\\.?|Feb\\.?|Mar\\.?|Apr\\.?|Aug\\.?|Sept?\\.?|Oct\\.?|Nov\\.?|Dec\\.?)"
  out <- gsub(paste0("(?i)(", months_re, "\\s+)([0-3])\\s+([0-9])(\\s*\\]?\\s*[,.]?\\s*(?:19|20)[0-9]{2})"), "\\1\\2\\3\\4", out, perl = TRUE)
  # Fix OCR "]", "I", or "l" misread for day "1" ("July ], 2011", "September I, 2007", "June I, 2006")
  out <- gsub(paste0("(?i)(", months_re, "\\s+)[\\]Il](\\s*[,.]\\s*(?:19|20)[0-9]{2})"), "\\11\\2", out, perl = TRUE)
  # Normalize stray space before comma/period inside Month Day , Year ("December 31 , 2009" -> "December 31, 2009")
  out <- gsub(paste0("(?i)(", months_re, "\\s+[0-9]{1,2})\\s*[,.]\\s*((?:19|20)[0-9]{2})"), "\\1, \\2", out, perl = TRUE)
  # Fix OCR "[" misread as leading "1" in "118 months after the Closing Date]" (unmatched "]")
  out <- gsub("(?i)(?<!\\[)\\b1(1[2-9]|2[0-9]|3[0-9]|4[0-8])(\\s+months?\\s+(?:after|following|from|of)[^.;]{0,45}\\])", "[\\1\\2", out, perl = TRUE)
  # Normalize OCR "no {ater than" / "no later tfaan" / "no later tiian" / "no later them" / "no Sater than"
  out <- gsub("(?i)\\bno\\s+(?:l\\s*a\\s*t\\s*e\\s*r|\\{ater|sater)\\s*,?\\s+(?:than|tfaan|tban|tiian|them)\\b", "no later than", out, perl = TRUE)
  out <- gsub("(?i)\\bnot\\s+later\\s+(?:tfaan|tban|tiian|them)\\b", "not later than", out, perl = TRUE)
  out
}

parse_us_date_safe <- function(x, min_date = as.Date("1984-01-01"), max_date = as.Date("2045-12-31")) {
  if (is.na(x) || !nzchar(trimws(x))) return(as.Date(NA))
  s <- str_squish(gsub("[\\[\\].,_]", " ", x, perl = TRUE))
  d <- suppressWarnings(as.Date(s, format = "%B %d %Y"))
  if (is.na(d)) d <- suppressWarnings(as.Date(s, format = "%b %d %Y"))
  if (is.na(d)) d <- suppressWarnings(as.Date(s, format = "%m/%d/%Y"))
  if (!is.na(d) && (d < min_date || d > max_date)) return(as.Date(NA))
  d
}

parse_month_year_safe <- function(x, min_date = as.Date("1984-01-01"), max_date = as.Date("2045-12-31")) {
  if (is.na(x) || !nzchar(trimws(x))) return(as.Date(NA))
  s <- str_squish(gsub("[\\[\\].,_]", " ", x, perl = TRUE))
  m <- str_match(s, "(?i)^(January|February|March|April|May|June|July|August|September|October|November|December|Jan|Feb|Mar|Apr|Aug|Sept|Sep|Oct|Nov|Dec)\\s+((?:19|20)[0-9]{2})$")
  if (is.na(m[1, 1])) return(as.Date(NA))
  mo_lookup <- c(
    january = 1L, jan = 1L, february = 2L, feb = 2L, march = 3L, mar = 3L,
    april = 4L, apr = 4L, may = 5L, june = 6L, july = 7L,
    august = 8L, aug = 8L, september = 9L, sept = 9L, sep = 9L,
    october = 10L, oct = 10L, november = 11L, nov = 11L, december = 12L, dec = 12L
  )
  mo <- unname(mo_lookup[tolower(m[1, 2])])
  yr <- suppressWarnings(as.integer(m[1, 3]))
  if (is.na(mo) || is.na(yr)) return(as.Date(NA))
  d <- month_end_date(yr, mo)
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

parse_months_phrase <- function(x, min_months = 3L, max_months = 72L) {
  if (is.na(x) || !nzchar(trimws(x))) return(NA_integer_)
  xl <- tolower(str_squish(gsub("[\\[\\]]", " ", x, perl = TRUE)))
  # Ordinal anniversaries: "second (2nd) anniversary" = 24m, "third anniversary" = 36m, etc.
  if (grepl("anniversary", xl)) {
    if (grepl("first|\\b1st\\b|\\(1", xl)) return(12L)
    if (grepl("second|\\b2nd\\b|\\(2", xl)) return(24L)
    if (grepl("third|\\b3rd\\b|\\(3", xl)) return(36L)
    if (grepl("fourth|\\b4th\\b|\\(4", xl)) return(48L)
    if (grepl("fifth|\\b5th\\b|\\(5", xl)) return(60L)
    if (grepl("sixth|\\b6th\\b|\\(6", xl)) return(72L)
  }
  # Days-based durations (e.g., "150 days" -> 5m, "180 days" -> 6m, "90 days" -> 3m, "60 days" -> 2m, "30 days" -> 1m)
  if (grepl("\\bdays?\\b", xl) && !grepl("\\b(?:months?|years?)\\b", xl)) {
    m_d <- str_match(xl, "(?:\\(([0-9]{1,4})\\)|\\b([0-9]{1,4})\\b)\\s*days?")
    d_val <- if (!is.na(m_d[1, 1])) {
      suppressWarnings(as.integer(coalesce(m_d[1, 2], m_d[1, 3])))
    } else {
      dplyr::case_when(
        grepl("three\\s+hundred\\s+(?:and\\s+)?sixty[- ]?five", xl) ~ 365L,
        grepl("one\\s+hundred\\s+(?:and\\s+)?eighty", xl) ~ 180L,
        grepl("one\\s+hundred\\s+(?:and\\s+)?fifty", xl) ~ 150L,
        grepl("one\\s+hundred\\s+(?:and\\s+)?twenty", xl) ~ 120L,
        grepl("\\bninety\\b", xl) ~ 90L,
        grepl("\\bsixty\\b", xl) ~ 60L,
        grepl("\\bthirty\\b", xl) ~ 30L,
        TRUE ~ NA_integer_
      )
    }
    if (!is.na(d_val) && d_val >= 15L && d_val <= 2200L) {
      mo_approx <- as.integer(round(d_val / 30.4375))
      if (mo_approx >= min_months && mo_approx <= max_months) return(mo_approx)
    }
    return(NA_integer_)
  }
  # Handle "one (1) year and three (3) months", "twenty-four (24) months", "two (2) years", "twenty- four (24) months"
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
      grepl("\\bsix\\b", xl) ~ 6L,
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
      grepl("\\bfour\\b", xl) ~ 4L,
      grepl("\\bthree\\b", xl) ~ 3L,
      grepl("\\btwo\\b", xl) ~ 2L,
      grepl("\\bone\\b", xl) ~ 1L,
      grepl("\\bforty[- ]?eight\\b", xl) ~ 48L,
      grepl("\\bforty[- ]?two\\b", xl) ~ 42L,
      grepl("\\bsixty\\b", xl) ~ 60L,
      TRUE ~ 0L
    )
  }
  tot <- coalesce(yrs, 0L) * 12L + coalesce(mos, 0L)
  if (tot >= min_months && tot <= max_months) return(as.integer(tot))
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

# Locate the body of Section 3.01 (The Project / Construction), skipping Table of Contents
# and Bond Indenture Section 3.01 ("Redemption of Bonds"). Uses Section 3.02 lookback as a
# high-precision secondary anchor when OCR garbles "3.01 The Project" (e.g., "3.01 Tfae Proiect").
locate_section_301_window <- function(clean_txt) {
  is_toc_entry <- function(win) {
    grepl("(?i)^(?:Section\\s+)?3\\.0[1ilI]\\.?\\s+[A-Za-z .•-]{3,45}[.,;:\\s0-9•\\\\|L-]{0,45}3\\.02\\b", win, perl = TRUE)
  }
  trim_at_302 <- function(win) {
    m_end <- regexpr("(?i)\\b3\\.02\\.?\\s+(?:Scope|Plans|Pro[jil1]ect\\s+Budget|D\\.?P\\.?D\\.?|HED|DPD|Preconditions|Phase\\s+[0-9I]+\\s+Scope)\\b", win, perl = TRUE)[1]
    if (!is.na(m_end) && m_end > 80L) substr(win, 1L, m_end - 1L) else win
  }

  # Strategy 1: Direct OCR-tolerant Section 3.01 heading
  locs <- str_locate_all(
    clean_txt,
    "(?i)(?:Section\\s+)?3\\.0[1ilI]\\.?\\s+(?:(?:T[hf]?[ae]e?\\s+)?(?:[PF][rRY]o[jil1]ect(?:\\s+Completion)?|Faci[li1u]ity|Work|Improvements)|Construction\\s+of\\s+the\\s+Pro[jil1]ect|Pro[jil1]ect\\s+Schedule)\\b"
  )[[1]]
  if (nrow(locs) > 0L) {
    for (k in seq_len(nrow(locs))) {
      st <- locs[k, 1]
      win <- substr(clean_txt, st, min(nchar(clean_txt), st + 4200L))
      if (!is_toc_entry(win)) {
        return(trim_at_302(win))
      }
    }
  }

  # Strategy 2: Look back immediately before non-TOC Section 3.02 ("Scope Drawings" / "Plans and Specifications" / "Project Budget")
  locs302 <- str_locate_all(
    clean_txt,
    "(?i)\\b3\\.02\\.?\\s+(?:Scope\\s+Drawings|Plans\\s+and\\s+Specifications|D\\.?P\\.?D\\.?\\s+Approval|Pro[jil1]ect\\s+Budget|Preconditions\\s+to\\s+Construction)\\b"
  )[[1]]
  if (nrow(locs302) > 0L) {
    for (k in seq_len(nrow(locs302))) {
      p302 <- locs302[k, 1]
      # Skip TOC ("3.02 Scope Drawings ... 3.03 Project Budget" within 130 chars)
      after302 <- substr(clean_txt, p302, min(nchar(clean_txt), p302 + 160L))
      if (grepl("(?i)3\\.03\\b", after302, perl = TRUE)) next
      lookback <- substr(clean_txt, max(1L, p302 - 2600L), p302 - 1L)
      m_s3 <- regexpr("(?i)(?:Section\\s+3\\.?|Article\\s+3\\.?|3\\.0[1ilI]\\.?\\s+)", lookback, perl = TRUE)[1]
      if (!is.na(m_s3) && m_s3 > 0L) {
        return(substr(lookback, m_s3, nchar(lookback)))
      }
      if (grepl("(?i)(?:commence|begin|complete|completion|no\\s+later|within)", lookback, perl = TRUE)) {
        return(lookback)
      }
    }
  }

  # Strategy 3: Narrow construction-schedule clause fallback (for RDAs where Section 3 is Property Conveyance and Section 4 is The Project, e.g., SO2015-7311, O2012-56)
  m_fb <- regexpr(
    "(?i)(?:begin|commence|comp[li1]ete)\\s+(?:the\\s+)?(?:redevelopment\\s+|rehabilitation\\s+)?(?:const[a-z]{2,8}tion|rehab[a-z]{2,10}tion|pro[jil1]ect)[^;]{0,220}?(?:no\\s+later|not\\s+later|on\\s+or\\s+before|within\\s+[a-z0-9 ()\\[\\]-]{2,35}(?:month|year|day)|anniversary)",
    clean_txt, perl = TRUE
  )[1]
  if (!is.na(m_fb) && m_fb > 0L) {
    return(substr(clean_txt, max(1L, m_fb - 300L), min(nchar(clean_txt), m_fb + 1800L)))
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
  months_re <- "(?:January|February|March|April|May|June|July|August|September|October|November|December|Jan\\.?|Feb\\.?|Mar\\.?|Apr\\.?|Aug\\.?|Sept?\\.?|Oct\\.?|Nov\\.?|Dec\\.?)"
  # Exact calendar date: allows optional brackets and optional spaces around punctuation
  date_day_re <- paste0("\\[*", months_re, "\\s+[0-9]{1,2}\\]?\\s*[,.]?\\s*(?:19|20)[0-9]{2}\\]*")
  # Month + Year without day number ("March, 1999", "October, 2004", "December _ , 2013")
  date_my_re <- paste0("\\[*", months_re, "\\s*(?:_+\\s*)?[,.]?\\s*(?:19|20)[0-9]{2}\\]*")
  dollar_re <- "\\$\\s*([0-9]{1,3}(?:,[0-9]{3})+(?:\\.[0-9]{1,2})?|[0-9]+(?:\\.[0-9]{1,2})?)(?:\\s*(million|thousand))?"
  words_before_dollar <- "(?:[A-Za-z0-9 ,/'\"-]{0,90}\\(?\\s*)?"

  sec301_raw <- locate_section_301_window(clean_txt)
  sec301 <- normalize_sec301_ocr(sec301_raw)
  sec403 <- locate_section_403_window(clean_txt)

  valid_schedule_date <- function(d) {
    if (is.na(d)) return(as.Date(NA))
    if (!is.na(ref_date)) {
      if (d < (ref_date - 365L * 3L) || d > (ref_date + 365L * 12L)) return(as.Date(NA))
    }
    d
  }

  # Clause-level negative guard against capturing non-construction deadlines (TIF expiration,
  # operating covenants, compliance/monitoring periods, historic preservation NPS filings, bond maturities)
  bad_deadline_context <- function(clause_txt) {
    grepl(
      "(?i)tif\\s+(?:area\\s+)?expir|expiration\\s+date|operating\\s+covenant|compliance\\s+period|monitoring\\s+period|term\\s+of\\s+(?:this|the)\\s+agreement|maturity\\s+date|national\\s+park\\s+service|historic\\s+preservation\\s+certification|recapture|jobs\\s+covenant",
      coalesce(clause_txt, ""), perl = TRUE
    )
  }

  comm_dt <- as.Date(NA)
  comm_months <- NA_integer_
  comp_dt <- as.Date(NA)
  comp_dt_prec <- NA_character_
  comp_months <- NA_integer_
  comp_anchor <- NA_character_
  is_multiphase <- FALSE
  phase1_done <- FALSE
  comp_snippet <- NA_character_

  if (nzchar(sec301)) {
    # Detect prior completion of Phase 1 / whole project ("has completed Phase 1", "completed construction ... on or about")
    phase1_done <- grepl(
      "(?i)(?:has|have)\\s+(?:substantially\\s+)?comp[li1]eted\\s+(?:phase\\s*[1i]\\b|construction|the\\s+pro[jil1]ect)|shall\\s+have\\s+comp[li1]eted\\s+(?:the\\s+)?(?:pro[jil1]ect|construction)|comp[li1]eted\\s+const[a-z]{2,8}tion\\s+and\\s+begun\\s+to\\s+conduct",
      sec301, perl = TRUE
    )

    # Detect multi-phase or milestone-based construction schedules inside Section 3.01 (or immediately following Section 3.03 Milestone Budget)
    pos301 <- regexpr(substr(sec301_raw, 1L, min(60L, nchar(sec301_raw))), clean_txt, fixed = TRUE)[1]
    near301 <- if (!is.na(pos301) && pos301 > 0L) {
      substr(clean_txt, pos301, min(nchar(clean_txt), pos301 + 4500L))
    } else {
      sec301_raw
    }
    has_two_phases_text <- grepl("(?i)\\bphase\\s*(?:2|ii|two)\\b", sec301, perl = TRUE) ||
      grepl("(?i)\\b(?:whc|er)\\s+phase\\b", sec301, perl = TRUE) ||
      grepl("(?i)youth\\s+home[^;]{0,300}services\\s+building", sec301, perl = TRUE) ||
      grepl("(?i)milestone\\s+budget|commencing\\s+a\\s+milestone", near301, perl = TRUE)

    # --- 1. Scheduled Commencement Date & Relative Commencement Months ---
    comm_pats <- c(
      paste0("(?i)(?:commence|begin|start)\\s+(?:the\\s+)?(?:redevelopment\\s+|rehabilitation\\s+)?(?:const[a-z]{2,8}tion|rehab[a-z]{2,10}tion|renov[a-z]{1,6}tion|pro[jil1]ect|work|demolition)[^;]{0,220}?(?:on\\s+or\\s+before|no\\s+later(?:\\s+than)?|not\\s+later\\s+than|by|on\\s+or\\s+about|on)\\s+(?:the\\s+date\\s+of\\s+)?(", date_day_re, ")"),
      paste0("(?i)commencement\\s+of\\s+(?:redevelopment\\s+)?const[a-z]{2,8}tion[^;]{0,120}?(?:on\\s+or\\s+before|no\\s+later(?:\\s+than)?|not\\s+later\\s+than|by)\\s+(", date_day_re, ")")
    )
    for (pat in comm_pats) {
      m <- str_match(sec301, pat)
      if (!is.na(m[1, 2])) {
        cand <- valid_schedule_date(parse_us_date_safe(m[1, 2]))
        if (!is.na(cand)) {
          comm_dt <- cand
          break
        }
      }
    }
    m_cm <- str_match(
      sec301,
      "(?i)(?:commence|begin|start)\\s+(?:the\\s+)?(?:redevelopment\\s+|rehabilitation\\s+)?(?:rehab[a-z]{2,10}tion(?:\\s*/\\s*const[a-z]{2,8}tion)?|const[a-z]{2,8}tion|work|pro[jil1]ect)[^;]{0,180}?(?:no\\s+later(?:\\s+than)?|not\\s+later\\s+than|within|by\\s+the\\s+later\\s+of)\\s+(?:[^;]{0,40}?the\\s+date\\s+which\\s+is\\s+)?\\[?([A-Za-z0-9 ()\\[\\]-]{2,45}?(?:months?|days?|years?))\\]?\\s+(?:after|following|from|of)"
    )
    if (!is.na(m_cm[1, 2])) {
      comm_months <- parse_months_phrase(m_cm[1, 2], min_months = 1L, max_months = 36L)
    }

    # --- 2. Scheduled Completion Date (explicit calendar dates inside Section 3.01 ONLY) ---
    # Scan ALL completion clauses in Section 3.01 so multi-phase RDAs (e.g. WHC Phase + ER Phase,
    # retail + residential) capture the final overall completion deadline and set is_multiphase = TRUE.
    comp_verb_re <- paste0(
      "(?:(?:substantially\\s+)?comp[li1]et(?:e|ed|ing)\\s+",
      "(?:all\\s+portions\\s+of\\s+|the\\s+construction\\s+portion\\s+of\\s+|the\\s+rehabilitation\\s+of\\s+|the\\s+renovation\\s+of\\s+|",
      "rehab[a-z]{2,10}tion(?:\\s*/\\s*const[a-z]{2,8}tion|\\s+and\\s+(?:const[a-z]{2,8}tion|renov[a-z]{1,6}tion))?(?:\\s+of\\s+(?:and\\s+conduct\\s+business\\s+operations\\s+in,?\\s+|the\\s+)?)?|",
      "renov[a-z]{1,6}tion(?:\\s+and\\s+equipping)?(?:\\s+of\\s+(?:the\\s+)?)?|",
      "redevelopment\\s+|const[a-z]{2,8}tion(?:\\s+of\\s+(?:the\\s+)?)?|the\\s+)?",
      "(?:(?:redevelopment\\s+|rehabilitation\\s+)?const[a-z]{2,8}tion|rehab[a-z]{2,10}tion(?:\\s+and\\s+renov[a-z]{1,6}tion)?|renov[a-z]{1,6}tion(?:\\s+and\\s+equipping)?|pro[jil1]ect|faci[li1u]ity|improvements|building|homes|work|space|phase\\s+[a-z0-9]+|thereof)|",
      "pro[jil1]ect\\s+(?:is\\s+to|shall|will)\\s+be\\s+(?:substantially\\s+)?comp[li1]eted|",
      "(?:commence\\s+(?:the\\s+conducting\\s+of\\s+)?)?conduct(?:ing)?\\s+(?:[a-z]+\\s+){0,2}business\\s+operations(?:\\s+(?:therein|thereon|in\\s+the\\s+faci[li1u]ity|within\\s+the\\s+(?:pro[jil1]ect\\s+site|main\\s+faci[li1u]ity)))?|",
      "comp[li1]etion\\s+of\\s+(?:(?:redevelopment\\s+)?const[a-z]{2,8}tion\\s+of\\s+)?the\\s+(?:pro[jil1]ect|faci[li1u]ity)|",
      "(?:scheduled|pro[jil1]ect)\\s+comp[li1]etion\\s+date[\"'”]?\\s+(?:shall\\s+mean|means|is|of))"
    )

    prep_re <- "(?:on\\s+or\\s+before|no\\s+later(?:\\s+than)?|not\\s+later\\s+than|by|on\\s+or\\s+about)"

    # Split Section 3.01 on semicolons, sentence-ending periods (including periods right after a 4-digit year,
    # so trailing "Notwithstanding... TIF Area expires..." sentences never bleed into the completion clause),
    # and numbered sub-clauses "(i)/(ii)/(iii)/(iv)".
    sec301_clauses <- str_split(
      sec301,
      "(?:;|(?:(?<![0-9A-Z])|(?<=(?:19|20)[0-9]{2}))\\.(?=\\s+[A-Z(])|,?\\s+(?:and\\s+)?(?=\\((?:i{1,3}|iv|v|a|b)\\)\\s+|\\([12]\\)\\s+(?!year|month|day|anniversary)))"
    )[[1]]
    found_dts <- as.Date(character())
    found_precs <- character()
    found_snips <- character()

    no_commence_bridge <- "(?:(?!(?:commence|begin|start)\\s+(?:redevelopment\\s+|rehabilitation\\s+)?const)[^;]){0,240}?"
    for (cl in sec301_clauses) {
      if (bad_deadline_context(cl)) next
      # Collect ALL exact-day calendar completion matches in this clause
      m_days <- str_match_all(cl, paste0("(?i)", comp_verb_re, no_commence_bridge, prep_re, "\\s+(", date_day_re, ")"))[[1]]
      if (nrow(m_days) > 0L) {
        for (r in seq_len(nrow(m_days))) {
          cand <- valid_schedule_date(parse_us_date_safe(m_days[r, 2]))
          if (!is.na(cand)) {
            found_dts <- c(found_dts, cand)
            found_precs <- c(found_precs, "exact_day")
            found_snips <- c(found_snips, str_squish(cl))
          }
        }
        next
      }
      # Second try Month + Year without day number ("no later than March, 1999", "anticipates completing by October, 2014")
      m_mys <- str_match_all(cl, paste0("(?i)", comp_verb_re, no_commence_bridge, prep_re, "\\s+(", date_my_re, ")"))[[1]]
      if (nrow(m_mys) > 0L) {
        for (r in seq_len(nrow(m_mys))) {
          cand <- valid_schedule_date(parse_month_year_safe(m_mys[r, 2]))
          if (!is.na(cand)) {
            found_dts <- c(found_dts, cand)
            found_precs <- c(found_precs, "month_end")
            found_snips <- c(found_snips, str_squish(cl))
          }
        }
      }
    }

    if (length(found_dts) > 0L) {
      uniq_dts <- unique(found_dts)
      if (length(uniq_dts) >= 2L) has_two_phases_text <- TRUE
      # For multi-phase RDAs with multiple explicit deadlines in Section 3.01, take the latest (overall project completion)
      pick_idx <- which.max(found_dts)
      comp_dt <- found_dts[pick_idx]
      comp_dt_prec <- found_precs[pick_idx]
      comp_snippet <- substr(found_snips[pick_idx], 1L, 300L)
    }

    # --- 3. Relative Completion Horizon inside Section 3.01 ONLY ---
    # Handles: "no later than 24 months after the Closing Date", "no later than [36] months following the Commencement Date",
    # "no later than [18 months later]", "not later than the date that is six months after the Closing Date, complete ...",
    # "no later than the [third anniversary] of", "within two (2) years of", "no later than 150 days after".
    rel_pats <- c(
      paste0("(?i)", comp_verb_re, "[^;]{0,280}?the\\s+date\\s+(?:which|that)\\s+is\\s+(?:the\\s+)?\\[?([A-Za-z0-9 ()\\[\\]\"'^/-]{2,55}?(?:months?|years?|days?|anniversary))\\]?\\s+(after|following|from|of)\\s+([^.;]{3,75})"),
      paste0("(?i)", comp_verb_re, "[^;]{0,280}?(?:no\\s+later(?:\\s+than)?|not\\s+later\\s+than|within)\\s+(?:the\\s+)?\\[?(?:the\\s+)?([A-Za-z0-9 ()\\[\\]\"'^/-]{2,55}?(?:months?|years?|days?|anniversary))\\]?\\s+(after|following|from|of)\\s+([^.;]{3,75})"),
      paste0("(?i)", comp_verb_re, "[^;]{0,220}?(?:no\\s+later(?:\\s+than)?|not\\s+later\\s+than)\\s+\\[?([A-Za-z0-9 ()\\[\\]-]{2,35}?(?:months?|years?))\\s+(later)\\]?()"),
      paste0("(?i)(?:no\\s+later(?:\\s+than)?|not\\s+later\\s+than)\\s+(?:the\\s+date\\s+(?:which|that)\\s+is\\s+)?\\[?([A-Za-z0-9 ()\\[\\]-]{2,45}?(?:months?|years?|days?|anniversary))\\]?\\s+(after|following|from|of)\\s+([^.;,]{3,55}),\\s*(?:substantially\\s+)?comp[li1]et(?:e|ed)")
    )
    for (cl in sec301_clauses) {
      if (!is.na(comp_months)) break
      if (bad_deadline_context(cl)) next
      for (pat in rel_pats) {
        m <- str_match(cl, pat)
        if (!is.na(m[1, 2])) {
          val <- parse_months_phrase(m[1, 2], min_months = 3L, max_months = 72L)
          if (!is.na(val)) {
            anc_raw <- tolower(coalesce(m[1, 4], ""))
            prep_hit <- tolower(coalesce(m[1, 3], ""))
            if (prep_hit == "later") {
              comp_months <- val
              comp_anchor <- "commencement_of_construction"
              if (is.na(comp_snippet)) comp_snippet <- substr(str_squish(cl), 1L, 300L)
              break
            } else if (grepl("partial\\s+certificate", anc_raw)) {
              # Staged partial-CO clause (e.g. O2023-899: 16m from commencement to partial CO + 6m after partial CO)
              m_pco <- str_match(
                sec301,
                "(?i)partial\\s+certificate\\s+of\\s+occupancy[^;]{0,120}?(?:no\\s+later(?:\\s+than)?|within)\\s+\\[?([A-Za-z0-9 ()\\[\\]-]{2,45}?(?:months?|years?))\\]?\\s+(?:after|following|from|of)\\s+([^.;]{3,55})"
              )
              pco_val <- if (!is.na(m_pco[1, 2])) parse_months_phrase(m_pco[1, 2], min_months = 3L, max_months = 60L) else NA_integer_
              if (!is.na(pco_val)) {
                comp_months <- as.integer(pco_val + val)
                pco_anc <- tolower(coalesce(m_pco[1, 3], ""))
                comp_anchor <- if (grepl("commenc|start|begin", pco_anc)) "commencement_of_construction" else "closing_date"
                if (is.na(comp_snippet)) comp_snippet <- substr(str_squish(paste(m_pco[1, 1], "|", cl)), 1L, 300L)
                break
              }
            } else {
              comp_months <- val
              comp_anchor <- dplyr::case_when(
                grepl("commenc|start|begin|deadline\\s+to\\s+commence", anc_raw) ~ "commencement_of_construction",
                grepl("council|ordinance|approv|passage", anc_raw) ~ "ordinance_passage",
                grepl("closing|execution|effective\\s+date|this\\s+agreement", anc_raw) ~ "closing_date",
                TRUE ~ "other_relative"
              )
              if (is.na(comp_snippet)) comp_snippet <- substr(str_squish(cl), 1L, 300L)
              break
            }
          }
        }
      }
    }

    # --- 3b. Modern 2023-2025 Capital Grant RDA Summary Table ("Completion Date (3.01)") ---
    # When Section 3.01 delegates to a front-page Term/Definition table ("no later than the Completion Date"),
    # locate the pair of Commencement Date + Completion Date entries between the City Grant amount and
    # Estimated Project Cost amount in that summary table (e.g. O2023-890, O2023-1336).
    if (is.na(comp_dt) && is.na(comp_months) &&
      grepl("(?i)no\\s+later\\s+than\\s+the\\s+comp[li1]etion\\s+date", sec301, perl = TRUE)) {
      m_tbl <- str_match(
        clean_txt,
        "(?i)Commencement\\s+Date\\s*\\(3\\.01\\)\\s+Completion\\s+Date\\s*\\(3\\.01\\)\\s+Estimated\\s+Project\\s+Cost\\s*\\(4\\.01\\)(.{100,2600}?)(?:Trade\\s+Names\\s*\\(5\\.05\\)|Funding\\s+Source)"
      )
      if (!is.na(m_tbl[1, 2])) {
        tbl_body <- normalize_sec301_ocr(m_tbl[1, 2])
        # Extract the narrow slice right after the City Grant "$X" and before Estimated Project Cost "$Y"
        m_cell <- str_match(
          tbl_body,
          paste0("(?i)\\$[0-9,]+\\s+((?:Not\\s+later\\s+than\\s+|No\\s+later\\s+than\\s+)?(?:[0-9]{1,3}\\s+days|[A-Za-z]+\\s+[0-9]{1,2},\\s*(?:19|20)[0-9]{2}|[0-9]{1,2}\\s+months)[^$]{0,90}?)\\s+((?:Not\\s+later\\s+than\\s+|No\\s+later\\s+than\\s+)?(?:[0-9]{1,2}\\s+months\\s+(?:after|following|from)\\s+[^$]{3,40}|", date_day_re, "))\\s+\\$[0-9,]+")
        )
        if (!is.na(m_cell[1, 3])) {
          c_val <- str_squish(m_cell[1, 3])
          if (is.na(comm_months)) {
            comm_months <- parse_months_phrase(m_cell[1, 2], min_months = 1L, max_months = 36L)
          }
          cand_dt <- valid_schedule_date(parse_us_date_safe(str_extract(c_val, date_day_re)))
          if (!is.na(cand_dt)) {
            comp_dt <- cand_dt
            comp_dt_prec <- "exact_day"
            comp_snippet <- substr(paste0("Summary Table Completion Date (3.01): ", c_val), 1L, 300L)
          } else {
            rel_m <- parse_months_phrase(c_val, min_months = 3L, max_months = 72L)
            if (!is.na(rel_m)) {
              comp_months <- rel_m
              comp_anchor <- if (grepl("ordinance", tolower(c_val))) "ordinance_passage" else "closing_date"
              comp_snippet <- substr(paste0("Summary Table Completion Date (3.01): ", c_val), 1L, 300L)
            }
          }
        }
      }
    }

    # If both a relative phase-1 horizon AND a much later explicit calendar date exist (e.g., UCAN Youth Home + Services Building), mark multiphase
    if (!is.na(comp_dt) && !is.na(comp_months) && !is.na(ref_date)) {
      rel_implied <- ref_date + as.integer(round(comp_months * 30.4375))
      if (abs(as.integer(comp_dt - rel_implied)) > 365L) has_two_phases_text <- TRUE
    }
    is_multiphase <- isTRUE(has_two_phases_text)
    if (!is.na(comp_dt) && !is.na(ref_date) && comp_dt < (ref_date - 30L)) {
      phase1_done <- TRUE
    }
    if (is.na(comp_snippet) && (!is.na(comp_dt) || !is.na(comp_months))) {
      comp_snippet <- substr(str_squish(sec301), 1L, 300L)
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
    scheduled_commencement_months = comm_months,
    scheduled_completion_date = comp_dt,
    scheduled_completion_date_precision = comp_dt_prec,
    scheduled_completion_months = comp_months,
    scheduled_completion_anchor = comp_anchor,
    is_multiphase_schedule = is_multiphase,
    phase1_already_completed = phase1_done,
    scheduled_completion_snippet = comp_snippet,
    sec403_city_funds_cap = sec403_cap,
    total_project_budget = budget_val,
    jobs_covenant_fte = jobs_fte,
    affordable_units_covenant = aff_units
  )
}
