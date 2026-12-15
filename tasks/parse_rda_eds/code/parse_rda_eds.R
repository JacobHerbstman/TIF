# setwd("tasks/parse_rda_eds/code")
# Parses layout-preserved Economic Disclosure Statement (EDS) text (../output/elms_eds_layout_text.parquet)
# across all post-2010 private TIF Redevelopment Agreements (2010-2026) into structured tables:
#   1. rda_eds_filings.parquet           - 1 row per individual EDS Disclosing Party packet (multi-tier LLC stack)
#   2. rda_eds_owners.parquet            - >7.5% beneficial owners (Section II.B.2 + attached Ownership Schedules)
#                                          and officers/directors/managing members (Section II.B.1)
#   3. rda_eds_retained_parties.parquet  - Section IV Retained Parties (Lobbyists, Attorneys, General Contractors,
#                                          Architects, Consultants, Accountants) with fees & verbatim evidence
#   4. rda_eds_general_contractors.parquet - Unified ordinance-level General Contractor table (RDA Section 2 + EDS IV)
#   5. desc_eds_coverage_audit.csv       - Transparent coverage & OCR-quality audit across all post-2010 RDAs
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

matters <- arrow::read_parquet("../input/elms_tif_matters.parquet") |>
  filter(type == "Ordinance", spending_channel == "private_rda") |>
  select(matter_id, record_number, file_year, introduction_date, final_action_date, passed_flag, title)

rda_parsed <- arrow::read_parquet("../input/elms_tif_amendment_parsed.parquet") |>
  select(matter_id, is_rda_amendment, developer_entity, tif_district_name, stated_tif_cap)

rda_full_text <- arrow::read_parquet("../input/elms_rda_pdf_text.parquet") |>
  select(matter_id, rda_text_full = text_full)

eds_docs <- arrow::read_parquet("../output/elms_eds_layout_text.parquet") |>
  filter(has_eds_content, eds_chars >= 500L)

# When a matter has BOTH separate_eds_pdf AND main_ordinance_pdf (rare overlap), prefer separate_eds_pdf
# (and original_intro_for_substitute when main_ordinance_pdf had no EDS) to prevent double-counting filings.
source_priority <- c(separate_eds_pdf = 1L, main_ordinance_pdf = 2L, original_intro_for_substitute = 3L)
eds_docs_dedup <- eds_docs |>
  mutate(prio = unname(source_priority[source_role])) |>
  group_by(matter_id) |>
  filter(prio == min(prio)) |>
  ungroup() |>
  arrange(file_year, record_number, doc_key)

cat(sprintf(
  "Parsing EDS layout text from %d source PDFs covering %d / %d post-2010 private RDAs.\n",
  nrow(eds_docs_dedup), n_distinct(eds_docs_dedup$matter_id), nrow(rda_parsed)
))

# --- Helper functions for clean, auditable EDS parsing ---
clean_ocr_name <- function(x) {
  s <- coalesce(as.character(x), "")
  s <- gsub("[•▪■□●○◆◇|_~^*`\\[\\]]+", " ", s)
  # Collapse OCR letter-spaced words like "S h e r w i n" -> "Sherwin" only for 4+ spaced single letters
  s <- gsub("(?<=\\b[A-Za-z])\\s+(?=[A-Za-z]\\s+[A-Za-z]\\s+[A-Za-z])", "", s, perl = TRUE)
  s <- str_squish(s)
  # Strip leading "City, ST ZIP" overflow wrapped from a prior row
  s <- sub("^(?:Chicago|Washington|New York|Boston|Evanston|Skokie|Cicero|Oak Park|Rosemont|Greenwich|Wilmington|Dover),?\\s+[A-Z]{2}\\s+[0-9]{5}(?:-[0-9]{4})?\\s+", "", s, ignore.case = TRUE)
  # Strip trailing "(retained)" / "(anticipated)" tags and glued street addresses or city/state/zip
  s <- sub("(?i)\\s*\\(?(?:re[lt]a[imn]{1,2}[ec]d|anticipated|to\\s+be\\s+retained)\\)?\\s*[:;,-]?.*$", "", s, perl = TRUE)
  s <- sub("(?i)[;:,]?\\s*\\$?[0-9()]{2,7}\\s+[NSEW]\\.?\\s+[A-Za-z].*$", "", s, perl = TRUE)
  s <- sub("(?i)[;:,]?\\s+[0-9]{2,5}\\s+[A-Za-z]+\\s+(?:Ave|Avenue|St|Street|Rd|Road|Blvd|Dr|Drive|Pl|Place)\\b.*$", "", s, perl = TRUE)
  s <- sub("(?i)\\s+(?:Chicago|Washington|New York|Boston|Evanston|Skokie|Cicero|Oak Park|Rosemont|Greenwich|Wilmington|Dover|Cleveland|Atlanta|Minneapolis|Toronto),?\\s+(?:IL|DC|NY|MA|CT|DE|OH|GA|MN|ON)\\b.*$", "", s, perl = TRUE)
  s <- gsub("^[,;:.'\"‘’/()-]+|[,;:.'\"‘’/()-]+$", "", s)
  str_squish(s)
}

is_junk_party_name <- function(s) {
  if (is.na(s) || nchar(s) < 3L || nchar(s) > 120L) return(TRUE)
  sl <- tolower(s)
  # Must contain at least 3 alphabetic characters and not be dominated by symbols/digits
  n_alpha <- nchar(gsub("[^A-Za-z]", "", s))
  if (n_alpha < 3L || (n_alpha / max(1L, nchar(s))) < 0.50) return(TRUE)
  # Boilerplate EDS form headings, OCR-corrupted column headers, placeholders, or narrative prose
  if (grepl("^(?:none|n/?a|not\\s+applicable|nil|zero|same|same\\s+as\\s+above|see\\s+attached|see\\s+exhibit|see\\s+schedule|attached|tbd|to\\s+be\\s+determined|no\\s+members|no\\s+owners|name|title|business\\s+address|percentage\\s+interest|entity|individual|retained|anticipated|estimated|paid|yes|no|check\\s+one|page\\s+[0-9]|ver\\.?\\s*20[0-9]{2}|lo\\s+be|to\\s+be|tc\\s+be|lo\\s+he|short-term\\s+investments?|relationship\\(?s?\\)?|disclosure)$", sl)) {
    return(TRUE)
  }
  if (grepl("disclosing\\s+party|percentage\\s+interest|business\\s+address|retained\\s+part(?:y|ies)|indica[tl]e\\s+whe[tl]her|note:|each\\s+legal\\s+entity|full\\s+names?\\s+and\\s+titles?|check\\s+on\\s*e\\s+of\\s+the|municipal\\s+code|city\\s+elected\\s+official|familial\\s+relationship|section\\s+[ivx0-9]+|hourly\\s+ra[tl]e|not\\s+an\\s+accep|nol\\s+an\\s+accep|acceptable\\s+res|add\\s+sheets\\s+if|if\\s+none,?\\s+check|if\\s+yes,?\\s+please|please\\s+provide\\s+the\\s+following|direct\\s+or\\s+indirect|in\\s+excess\\s+of\\s+7\\.5|owns\\s+or\\s+has\\s+a\\s+beneficial|owns\\s+10%\\s+or\\s+more|has\\s+any\\s+person\\s+who|regular\\s+payroll|subcon[tl]r[ae]c[tl]or|nature\\s+of\\s+the\\s+relationship|total\\s+amount\\s+of\\s+the\\s+fees|reasonably\\s+intended\\s+to\\s+achieve|submitted\\s+in\\s+connection|appendix\\s+[ab]|ver\\.?\\s*20[0-9]{2}|undertakes\\s+to\\s+influence|administrative\\s+act|on\\s+behalf\\s+of\\s+any\\s+person|unpaid\\s+basis|defined\\s+in\\s+mcc|chapter\\s+2-156|consult\\s+for\\s+defined|re[lt]a[imn]{1,2}[ec]d\\s+or|te[tl]ained\\s+or|lo\\s+be\\s+re[lt]a|to\\s+be\\s+re[lt]a|lobbyist,?\\s+e[tl]c|net\\s+assets|public\\s+filings|child\\s+support|arrearage|affiliated\\s+entit|responsible\\s+official|ineligible\\s+entity|meaning\\s+any\\s+contractor|under.?\\s*com[mr]o?n\\s+cont|underxomraon|during\\s+the\\s+5\\s+years|ownership\\s+interest\\s+in\\s+the|beneficially\\s+owns\\s+greater|it\\s+is\\s+anticipated|^\\*?\\s*it\\s+is\\b|this\\s+appendix\\s+is\\s+to\\s+be\\s+completed|this\\s+eds\\s+is\\s+signed|voluntary\\s+affir|position\\s+of\\s+the\\s+firm|connection\\s+with\\s+the\\s+matter|^relation[5s]hip|^refationship|allorney", sl)) {
    return(TRUE)
  }
  # Pure street address or city/state/zip line mistaken for a party name
  if (grepl("^[0-9]{1,5}\\s+(?:[nsewc]\\.?\\s+)?[a-z0-9 .]+\\b(?:st|street|ave|avenue|rd|road|blvd|boulevard|dr|drive|pl|place|pkwy|parkway|wacker|lasalle|michigan|clark|dearborn|monroe|madison|franklin|halsted|broadway|suite|ste|floor|fl)\\b", sl)) {
    return(TRUE)
  }
  if (grepl("^(?:chicago|evanston|oak\\s+park|skokie|new\\s+york|boston|cleveland|atlanta|duluth|wilmington|dover|schaumburg|naperville|itasca|glenview|northbrook|washington),?\\s+[a-z]{2}\\b", sl)) {
    return(TRUE)
  }
  FALSE
}

classify_entity_vs_individual <- function(name) {
  if (is.na(name)) return(NA_character_)
  if (grepl("(?i)\\b(l\\.?\\s*l\\.?\\s*c\\.?|l\\.?\\s*l\\.?\\s*p\\.?|l\\.?\\s*p\\.?|inc\\.?|incorporated|corp\\.?|corporation|company|co\\.|ltd\\.?|limited|partners|partnership|holdings|holdco|trust|fund|capital|development|developers|properties|property|ventures|group|associates|management|realty|real\\s+estate|nfp|not-for-profit|foundation|association|authority|council|bank|equity|investments|investors|enterprises|church|ministries|services|center|institute|society|housing|community|neighborhood|initiative|initiatives|builders|construction|architects|architecture|engineering|engineers|consulting|consultants|advisors|strategies|law\\s+offices?|attorneys|charitable|alliance|cooperative|co-?op|hospital|health|system|systems|medical|museum|theater|theatre|academy|school|schools|university|college|studio|studios|labs|foods|grocery|manufacturing|industries|industrial|steel|chocolate|hotel|hotels|residences|apartments|manor|village|plaza|commons|station|park|centre|chicago|reit|gmbh|s\\.?a\\.?r\\.?l\\.?|establishment|anstalt|financial|bancorp)\\b|&", name, perl = TRUE)) {
    "entity"
  } else {
    "individual"
  }
}

parse_pct <- function(x) {
  m <- str_match(x, "([0-9]{1,3}(?:\\.[0-9]{1,4})?|\\.[0-9]{1,4})\\s*%")
  if (is.na(m[1, 2])) return(NA_real_)
  val <- suppressWarnings(as.numeric(m[1, 2]))
  if (!is.finite(val) || val <= 0 || val > 100.01) return(NA_real_)
  val
}

parse_fee <- function(x) {
  # Normalize OCR spaces inside numbers ("$5, 000" -> "$5,000") and dot-for-comma ("$20.000.00" -> "$20,000.00")
  s <- gsub("([0-9]),\\s+([0-9]{3})", "\\1,\\2", coalesce(as.character(x), ""))
  s <- gsub("(\\$\\s*[0-9]{1,3})\\.([0-9]{3})\\.([0-9]{2})\\b", "\\1,\\2.\\3", s)
  s <- gsub("(\\$\\s*[0-9]{1,3})\\.([0-9]{3})\\b(?!\\.[0-9])", "\\1,\\2", s, perl = TRUE)
  m <- str_match(s, "(?i)\\$\\s*([0-9][0-9,]*(?:\\.[0-9]{1,2})?)\\s*(k|m|million|thousand)?\\b")
  if (is.na(m[1, 2])) return(NA_real_)
  val <- suppressWarnings(as.numeric(gsub(",", "", m[1, 2])))
  if (!is.finite(val)) return(NA_real_)
  mult <- tolower(coalesce(m[1, 3], ""))
  if (mult %in% c("k", "thousand")) val <- val * 1e3
  if (mult %in% c("m", "million")) val <- val * 1e6
  if (val < 0 || val > 5e8) return(NA_real_)
  val
}

classify_retained_role <- function(role_txt, name_txt = "") {
  blob <- tolower(paste(coalesce(role_txt, ""), coalesce(name_txt, "")))
  rl <- tolower(coalesce(role_txt, ""))
  if (grepl("lobbyist|lobbying|government\\s+relations|public\\s+affairs|legislative", rl)) return("lobbyist")
  if (grepl("general\\s+contractor|\\bgc\\b|construction\\s+manag|design[- ]build|contractor|subcontractor|builder", rl)) return("general_contractor")
  if (grepl("attorney|legal|counsel|law\\s+firm|lawyer|zoning\\s+counsel|tif\\s+counsel|bond\\s+counsel", rl)) return("attorney")
  if (grepl("architect", rl)) return("architect")
  if (grepl("engineer|environmental|surveyor|geotech|testing", rl)) return("engineer_environmental")
  if (grepl("accountant|accounting|cpa|audit|tax\\s+credit", rl)) return("accountant_auditor")
  if (grepl("consultant|expediter|expeditor|advisor|adviser|planner|planning|tif\\s+consultant|project\\s+manager|owner.?s?\\s+rep", rl)) return("consultant_tif")
  if (grepl("broker|title|apprais|lender|syndicator|underwriter|insur|bank", rl)) return("broker_lender_title")
  # Secondary fallback from firm name if role text was generic/missing
  if (grepl("\\bllp\\b|law\\s+office|attorneys|legal\\s+group", blob)) return("attorney")
  if (grepl("architect", blob)) return("architect")
  if (grepl("construction|builders|contracting", blob)) return("general_contractor")
  if (grepl("consulting|advisors|strategies", blob)) return("consultant_tif")
  if (grepl("lobby", blob)) return("lobbyist")
  "other"
}

# Split a single document into individual EDS packets using Section I headers (paper + Online EDS)
split_eds_packets <- function(txt) {
  pos <- gregexpr("(?i)SECTION\\s+[I1l|]\\s*[-–—:~.]*\\s*GENERAL\\s+INFORMATION", txt, perl = TRUE)[[1]]
  if (length(pos) == 1L && pos[1] == -1L) {
    # Fallback: split on "Legal name of the Disclosing Party"
    pos <- gregexpr("(?i)A[.,]?\\s*Legal\\s+name\\s+of\\s+the\\s+Disclosing\\s+Party", txt, perl = TRUE)[[1]]
  }
  if (length(pos) == 1L && pos[1] == -1L) return(list(txt))
  # Deduplicate headers within 2000 chars of each other (e.g. TOC / repeated header)
  keep <- pos[1]
  for (p in pos[-1]) {
    if (p - tail(keep, 1L) >= 2000L) keep <- c(keep, p)
  }
  ends <- c(keep[-1] - 1L, nchar(txt))
  lapply(seq_along(keep), function(k) substr(txt, keep[k], ends[k]))
}

# Extract Disclosing Party name & metadata from Section I of one EDS packet
parse_section_i <- function(pkt) {
  s1_end <- regexpr("(?i)SECTION\\s+[I1l]{2}\\s*[-–—:~.]*\\s*DISCLOSURE", pkt, perl = TRUE)[1]
  s1 <- if (!is.na(s1_end) && s1_end > 50L) substr(pkt, 1L, s1_end - 1L) else substr(pkt, 1L, min(3500L, nchar(pkt)))

  # Text between "A. Legal name of the Disclosing Party..." and "Check ONE" / "Indicate whether"
  m_name_block <- str_match(
    s1,
    "(?is)(?:Legal\\s+name\\s+of\\s+the\\s+Disclosing\\s+Party[^\\n]*\\n)([\\s\\S]{1,500}?)(?=Check\\s+ONE|Indicate\\s+whether|B\\.\\s*Business\\s+address)"
  )
  dp_name <- NA_character_
  if (!is.na(m_name_block[1, 2])) {
    lines <- trimws(strsplit(m_name_block[1, 2], "\n")[[1]])
    lines <- lines[nzchar(lines)]
    lines <- lines[!grepl("(?i)include\\s+d/?b/?a|if\\s+applicable|check\\s+on\\s*e|page\\s+[0-9]", lines)]
    cand <- clean_ocr_name(paste(head(lines, 2L), collapse = " "))
    cand <- str_squish(sub("(?i)\\s+check\\s+on\\s*e\\b.*$", "", cand))
    if (!is_junk_party_name(cand)) dp_name <- cand
  }

  # Detect if submitting as indirect owner (>7.5%) or controlling entity by checking filled-in Applicant line
  m_app2 <- str_match(s1, "(?is)State\\s+the\\s+Applicant.?s\\s+legal\\s+name\\s*:?\\s*([^\\n]{3,120})")
  m_app3 <- str_match(s1, "(?is)holds\\s+a\\s+right\\s+of\\s+control\\s*:?\\s*([^\\n]{3,120})")
  app2 <- if (!is.na(m_app2[1, 2])) clean_ocr_name(m_app2[1, 2]) else NA_character_
  app3 <- if (!is.na(m_app3[1, 2])) clean_ocr_name(m_app3[1, 2]) else NA_character_
  if (!is.na(app2) && is_junk_party_name(app2)) app2 <- NA_character_
  if (!is.na(app3) && is_junk_party_name(app3)) app3 <- NA_character_

  filing_role <- case_when(
    !is.na(app2) ~ "owner_gt75_entity",
    !is.na(app3) ~ "controlling_entity",
    grepl("(?i)1\\.\\s*\\[\\s*[xXvV]\\s*\\]\\s*the\\s+Applicant", s1) ~ "applicant",
    TRUE ~ "unspecified"
  )

  # Contact person
  m_contact <- str_match(s1, "(?i)Name\\s+of\\s+contact\\s+person\\s*:?\\s*([^\\n]{3,90})")
  contact <- if (!is.na(m_contact[1, 2])) clean_ocr_name(m_contact[1, 2]) else NA_character_
  if (!is.na(contact) && (is_junk_party_name(contact) || grepl("(?i)federal\\s+employer|telephone|email", contact))) contact <- NA_character_

  # Quality heuristic: fraction of weird OCR/handwriting noise characters in Section I
  sym_ratio <- nchar(gsub("[A-Za-z0-9 .,;:'\"()\\[\\]/\\n\\t$%&-]", "", s1, perl = TRUE)) / max(1L, nchar(s1))
  is_noisy <- is.na(dp_name) || sym_ratio > 0.03

  list(
    disclosing_party_name = dp_name,
    filing_role = filing_role,
    applicant_referenced = coalesce(app2, app3),
    contact_person = contact,
    has_noisy_or_handwritten_ocr = is_noisy
  )
}

# Parse Section II.B.2 (>7.5% ownership table) + attached Ownership Schedules from one EDS packet
parse_owners_from_packet <- function(pkt, dp_name) {
  out <- list()

  # --- A. Inline Section II.B.2 table (between Percentage Interest header and SECTION III) ---
  m_b2 <- str_match(
    pkt,
    "(?is)(Percentage\\s+Interest\\s+in\\s+the\\s+(?:Disclosing\\s+Party|Applican[t]?)[\\s\\S]{1,5000}?)(?=SECTION\\s+[I1l]{3}\\b|SECTION\\s+III\\b|BUSINESS\\s+RELATIONSHIPS\\s+WITH\\s+CITY|INCOME\\s+OR\\s+COMPENSATION\\s+TO)"
  )
  see_attached_sched <- FALSE
  if (!is.na(m_b2[1, 2])) {
    block <- m_b2[1, 2]
    if (grepl("(?i)see\\s+(?:attached|exhibit|schedule|attachment)", block)) see_attached_sched <- TRUE
    lines <- strsplit(block, "\n")[[1]]
    # Skip first 1-2 header lines
    if (length(lines) > 2L) lines <- lines[-1]

    for (k in seq_along(lines)) {
      ln <- lines[k]
      if (!grepl("[0-9]+\\s*%", ln)) next
      # Skip boilerplate 7.5% threshold instruction lines
      if (grepl("(?i)7\\.5\\s*%|exceeds\\s+|in\\s+excess\\s+of|beneficial\\s+interest|must\\s+submit", ln)) next
      pct <- parse_pct(ln)
      if (is.na(pct)) next

      # Split layout line on 2+ spaces: first chunk is Name, middle is Address, right is %
      ln_nopct <- sub("[0-9]{0,3}(?:\\.[0-9]+)?\\s*%.*$", "", ln)
      chunks <- trimws(strsplit(trimws(ln_nopct), "\\s{2,}")[[1]])
      chunks <- chunks[nzchar(chunks)]
      cand_name <- if (length(chunks) >= 1L) clean_ocr_name(chunks[1]) else NA_character_
      cand_addr <- if (length(chunks) >= 2L) clean_ocr_name(paste(chunks[-1], collapse = ", ")) else NA_character_

      # Handle wrapped Name on the preceding line (common when address sits on the % line)
      if ((is.na(cand_name) || is_junk_party_name(cand_name)) && k > 1L) {
        prev_ln <- lines[k - 1L]
        if (!grepl("[0-9]+\\s*%", prev_ln)) {
          prev_chunks <- trimws(strsplit(trimws(prev_ln), "\\s{2,}")[[1]])
          prev_chunks <- prev_chunks[nzchar(prev_chunks)]
          if (length(prev_chunks) >= 1L) {
            cand_prev <- clean_ocr_name(prev_chunks[1])
            if (!is_junk_party_name(cand_prev)) cand_name <- cand_prev
          }
        }
      }
      if (!is.na(cand_name) && !is_junk_party_name(cand_name)) {
        out[[length(out) + 1L]] <- tibble(
          source_section = "section_ii_b2_table",
          owner_name = cand_name,
          owner_title_or_note = NA_character_,
          owner_address = na_if(cand_addr, ""),
          ownership_pct = pct,
          party_kind = classify_entity_vs_individual(cand_name),
          evidence_snippet = substr(str_squish(ln), 1L, 220L)
        )
      }
    }
  }

  # --- B. Attached Ownership Schedule / Schedule A / Exhibit A pages inside the EDS packet ---
  pages <- strsplit(pkt, "\f", fixed = TRUE)[[1]]
  sched_pages <- pages[grepl("(?i)(?:schedule|exhibit|attachment)\\s+[a-z0-9]|response\\s+to\\s+(?:eds\\s+)?section\\s+ii|ownership\\s+(?:structure|interest|schedule|chart)|beneficial\\s+owners", pages, perl = TRUE) &
    !grepl("(?i)SECTION\\s+[I1l]\\s*[-–—:]?\\s*GENERAL\\s+INFORMATION|SECTION\\s+V\\s*[-–—:]?\\s*CERTIFICATIONS", pages, perl = TRUE)]

  for (sp in sched_pages) {
    # Skip Retained Parties pages, Section V Child Support pages, or legal descriptions
    if (grepl("(?i)DISCLOSURE\\s+OF\\s+RETAINED\\s+PARTIES|SECTION\\s+IV|LEGAL\\s+DESCRIPTION|PERMANENT\\s+INDEX|COURT-ORDERED\\s+CHILD\\s+SUPPORT|STATEMENTS?\\s+OF\\s+NET\\s+ASSETS", sp)) next
    slines <- strsplit(sp, "\n")[[1]]
    for (k in seq_along(slines)) {
      ln <- slines[k]
      if (!grepl("[0-9]+\\s*%", ln)) next
      if (grepl("(?i)7\\.5\\s*%|10%\\s+or\\s+more|in\\s+excess\\s+of|threshold|mbe|wbe|affordable|ami\\b|interest\\s+rate|per\\s+annum|net\\s+assets|public\\s+filings|sec\\s+1|arrearage|child\\s+support", ln)) next
      pct <- parse_pct(ln)
      if (is.na(pct)) next
      ln_nopct <- sub("[0-9]{0,3}(?:\\.[0-9]+)?\\s*%.*$", "", ln)
      # Strip trailing "(Direct)" / "(Indirect)"
      note_m <- str_extract(ln, "(?i)\\((?:direct|indirect)[^)]*\\)")
      chunks <- trimws(strsplit(trimws(ln_nopct), "\\s{2,}")[[1]])
      chunks <- chunks[nzchar(chunks)]
      cand_name <- if (length(chunks) >= 1L) clean_ocr_name(chunks[1]) else NA_character_
      cand_addr <- if (length(chunks) >= 2L) clean_ocr_name(paste(chunks[-1], collapse = ", ")) else NA_character_
      if ((is.na(cand_name) || is_junk_party_name(cand_name)) && k > 1L) {
        prev_chunks <- trimws(strsplit(trimws(slines[k - 1L]), "\\s{2,}")[[1]])
        prev_chunks <- prev_chunks[nzchar(prev_chunks)]
        if (length(prev_chunks) >= 1L && !is_junk_party_name(clean_ocr_name(prev_chunks[1]))) {
          cand_name <- clean_ocr_name(prev_chunks[1])
        }
      }
      if (!is.na(cand_name) && !is_junk_party_name(cand_name)) {
        out[[length(out) + 1L]] <- tibble(
          source_section = "attached_ownership_schedule",
          owner_name = cand_name,
          owner_title_or_note = note_m,
          owner_address = na_if(cand_addr, ""),
          ownership_pct = pct,
          party_kind = classify_entity_vs_individual(cand_name),
          evidence_snippet = substr(str_squish(ln), 1L, 220L)
        )
      }
    }
  }

  # --- C. Section II.B.1 Officers, Directors, Managing Members & General Partners ---
  m_b1 <- str_match(
    pkt,
    "(?is)(?:each\\s+legal\\s+entity\\s+listed\\s+below\\s+must\\s+submit[^\\n]*\\n[\\s\\S]{0,120}?Name\\s+Title\\s*\\n)([\\s\\S]{1,3500}?)(?=2\\.\\s*Please\\s+provide|2\\.\\s*For\\s+each|SECTION\\s+[I1l]{3}|SECTION\\s+III)"
  )
  if (!is.na(m_b1[1, 2])) {
    b1_lines <- strsplit(m_b1[1, 2], "\n")[[1]]
    title_kw_re <- "(?i)\\b(president|vice\\s+president|\\bvp\\b|svp|evp|ceo|cfo|coo|chief\\s+executive|chief\\s+financial|chief\\s+operating|secretary|treasurer|director|board|chair|chairman|chairperson|trustee|manager|managing\\s+member|member|general\\s+partner|partner|principal|owner|sole\\s+member|authorized|officer|executive\\s+director|founder|controller|counsel|governor|commissioner)\\b"
    for (ln in b1_lines) {
      if (!nzchar(trimws(ln))) next
      if (grepl("(?i)see\\s+attached|ver\\.?\\s*20|page\\s+[0-9]|note:", ln)) next
      chunks <- trimws(strsplit(trimws(ln), "\\s{2,}")[[1]])
      chunks <- chunks[nzchar(chunks)]
      if (length(chunks) >= 2L) {
        c_nm <- clean_ocr_name(chunks[1])
        c_tl <- clean_ocr_name(paste(chunks[-1], collapse = " "))
        if (!is_junk_party_name(c_nm) && grepl(title_kw_re, c_tl, perl = TRUE) && nchar(c_tl) <= 90L) {
          out[[length(out) + 1L]] <- tibble(
            source_section = "section_ii_b1_officers",
            owner_name = c_nm,
            owner_title_or_note = c_tl,
            owner_address = NA_character_,
            ownership_pct = NA_real_,
            party_kind = classify_entity_vs_individual(c_nm),
            evidence_snippet = substr(str_squish(ln), 1L, 220L)
          )
        }
      }
    }
  }

  # --- D. Online EDS Printout Format ("Officer/Director: Name" / "Title: ..." / "Role: ...") ---
  if (grepl("(?i)Officer/Director\\s*:", pkt)) {
    p_lines <- strsplit(pkt, "\n")[[1]]
    od_idx <- which(grepl("(?i)Officer/Director\\s*:", p_lines))
    for (j in od_idx) {
      nm_raw <- sub("(?i)^.*Officer/Director\\s*:\\s*", "", p_lines[j])
      c_nm <- clean_ocr_name(nm_raw)
      if (is_junk_party_name(c_nm)) next
      # Look ahead up to 5 lines for Title: and Role:
      look <- p_lines[seq(j + 1L, min(length(p_lines), j + 6L))]
      t_ln <- look[grepl("(?i)Title\\s*:", look)][1]
      r_ln <- look[grepl("(?i)Role\\s*:", look)][1]
      c_tl <- if (!is.na(t_ln)) clean_ocr_name(sub("(?i)^.*Title\\s*:\\s*", "", t_ln)) else ""
      c_rl <- if (!is.na(r_ln)) clean_ocr_name(sub("(?i)^.*Role\\s*:\\s*", "", r_ln)) else ""
      tl_comb <- str_squish(paste(c_tl, if (nzchar(c_tl) && nzchar(c_rl)) paste0("(", c_rl, ")") else c_rl))
      out[[length(out) + 1L]] <- tibble(
        source_section = "online_eds_officers",
        owner_name = c_nm,
        owner_title_or_note = na_if(tl_comb, ""),
        owner_address = NA_character_,
        ownership_pct = NA_real_,
        party_kind = classify_entity_vs_individual(c_nm),
        evidence_snippet = substr(str_squish(paste(p_lines[j], coalesce(t_ln, ""), coalesce(r_ln, ""))), 1L, 220L)
      )
    }
  }

  list(owners = bind_rows(out), see_attached_sched = see_attached_sched)
}

# Parse Section IV Retained Parties (Lobbyists, Attorneys, General Contractors, Architects, Consultants)
# Scans BOTH the inline Section IV table AND any attached Retained Parties / Lobbyist schedule pages.
parse_retained_from_packet <- function(pkt) {
  m_s4 <- str_match(
    pkt,
    "(?is)(?:SECTION\\s+IV\\s*[-–—:~.]*\\s*DISCLOSURE\\s+OF\\s+(?:SUBCONTRACTORS\\s+AND\\s+OTHER\\s+)?RETAINED\\s+PARTIES|DISCLOSURE\\s+OF\\s+RETAINED\\s+PARTIES)([\\s\\S]{1,12000}?)(?=SECTION\\s+[VUY]\\s*[-–—:~.]*\\s*CERTIFICATIONS|SECTION\\s+V\\b|COURT-ORDERED\\s+CHILD\\s+SUPPORT|FURTHER\\s+CERTIFICATIONS|CHECK\\s+HERE\\s+IF\\s+THE\\s+DISCLOSING\\s+PARTY\\s+HAS\\s+NOT\\s+RETAINED|$)"
  )
  blocks <- character()
  if (!is.na(m_s4[1, 2])) blocks <- c(blocks, m_s4[1, 2])

  # Also scan attached Retained Parties / Lobbyist & Consultant schedule pages (common when Section IV says "See attached")
  pages <- strsplit(pkt, "\f", fixed = TRUE)[[1]]
  ret_sched_pages <- pages[
    grepl("(?i)(?:retained\\s+parties\\s+(?:schedule|list|attachment|exhibit)|lobbyist\\s+and\\s+consultant\\s+parties|response\\s+to\\s+(?:eds\\s+)?section\\s+iv|attachment\\s+[a-z0-9]\\s*[-–—:]?\\s*(?:retained|section\\s+iv))", pages, perl = TRUE) &
      !grepl("(?i)SECTION\\s+[VUY]\\s*[-–—:~.]*\\s*CERTIFICATIONS|COURT-ORDERED\\s+CHILD\\s+SUPPORT|SECTION\\s+[I1l|]\\s*[-–—:~.]*\\s*GENERAL\\s+INFORMATION", pages, perl = TRUE)
  ]
  if (length(ret_sched_pages) > 0L) blocks <- c(blocks, ret_sched_pages)
  if (length(blocks) == 0L) return(tibble())

  s4_boilerplate_re <- "(?i)hourly\\s+ra[tl]e|t\\.?b\\.?d\\.?|l\\.?b\\.?d\\.?|undertakes\\s+to\\s+influence|administrative\\s+act|legislative\\s+or|on\\s+behalf\\s+of\\s+any\\s+person|unpaid\\s+basis|defined\\s+in\\s+mcc|chapter\\s+2-156|subcon[tl]r[ae]c[tl]or,?\\s+a[tl]{1,2}[eo]m?r?ney|indica[tl]e\\s+whe[tl]her|re[lt]a[imn]{1,2}[ec]d\\s+or\\s+an[tl]icipa|te[tl]ained\\s+or|lo\\s+be\\s+re[lt]a|to\\s+be\\s+re[lt]a|tc\\s+be\\s+re[lt]a|lobbyist,?\\s+e[tl]c|consult\\s+for\\s+defined|must\\s+disclose\\s+the\\s+name|regular\\s+payroll|uncertain\\s+whether\\s+a\\s+disclosure|add\\s+sheets\\s+if\\s+necessary|check\\s+here\\s+if|ver\\.?\\s*20[0-9]{2}|lobbyist[\"']?\\s+means\\s+any\\s+person|lobbyist[\"']?\\s+also\\s+means|who\\s+for\\s+compensation|affiliated\\s+entit|responsible\\s+official|ineligible\\s+entity|meaning\\s+any\\s+contractor|under.?\\s*com[mr]o?n\\s+cont|underxomraon|during\\s+the\\s+5\\s+years|this\\s+eds\\s+is\\s+signed|voluntary\\s+affir|position\\s+of\\s+the\\s+firm|please\\s+see\\s+attachment|see\\s+attachment\\s+[a-z0-9]|relation[5s]hip\\(s\\)|refationship\\(s\\)"
  role_kw_re <- "(?i)\\b(lobbyist|lobbying|government\\s+relations|attorney|legal\\s+counsel|legal|counsel|law\\s+firm|general\\s+contractor|contractor|subcontractor|construction\\s+manager|architect|engineer|environmental|consultant|accountant|auditor|cpa|broker|appraiser|surveyor|expediter|expeditor|advisor|title|syndicator|lender|planner|financial\\s+advisor|development\\s+consultant|project\\s+manager|owner.?s?\\s+rep)\\b"

  parse_one_ret_block <- function(block) {
    lines <- strsplit(block, "\n")[[1]]

    # Strip trailing header prefix if OCR merged "not an acceptable response." onto the first data line
    lines <- sub("(?i)^.*(?:not|nol)\\s+an\\s+accep[tl]able\\s+res[a-z]*\\.?\\s*", "", lines, perl = TRUE)

    # Locate the end of the column header block if present
    hdr_idx <- which(grepl("(?i)(?:Name\\s*\\(\\s*indica[tl]e\\s+whe[tl]her|Relationship\\s+to\\s+Disclosing|Fees?\\s*\\(\\s*indica[tl]e)", lines, perl = TRUE))
    if (length(hdr_idx) > 0L) {
      start_i <- max(hdr_idx) + 1L
      if (start_i <= length(lines)) lines <- lines[start_i:length(lines)] else return(tibble())
    }

    lines <- lines[!grepl(s4_boilerplate_re, lines, perl = TRUE)]

    out <- list()
    cur_lines <- character()

    flush_entry <- function(entry_lines) {
      if (length(entry_lines) == 0L) return(NULL)
      joined <- paste(entry_lines, collapse = "\n")
      sq <- str_squish(joined)
      if (nchar(sq) < 6L) return(NULL)
      if (grepl(s4_boilerplate_re, sq, perl = TRUE)) return(NULL)

      # Require either a recognized retained-party role keyword OR a dollar fee amount
      role_m <- str_extract(sq, role_kw_re)
      fee_val <- parse_fee(sq)
      if (is.na(role_m) && is.na(fee_val)) return(NULL)

      fee_tp <- case_when(
        grepl("(?i)pro\\s*bono", sq) ~ "pro_bono",
        grepl("(?i)est\\.?|estimat", sq) ~ "estimated",
        grepl("(?i)\\bpaid\\b", sq) ~ "paid",
        !is.na(fee_val) ~ "unspecified",
        TRUE ~ NA_character_
      )

      first_ln <- entry_lines[1]
      # Handle Format B ("Firm (retained), 10 S. Wacker..., Attorney, $75,000") and dash/semicolon-separated rows
      if (grepl("(?:,|;|\\s-\\s)\\s*(?:retained|anticipated|[0-9]{1,5}\\s+[NSEW]\\.?\\s+)", first_ln, ignore.case = TRUE)) {
        p_name <- clean_ocr_name(sub("(?:,|;|\\s-\\s)\\s*(?:retained|anticipated|[0-9]{1,5}\\s+[NSEW]\\.?\\s+).*$", "", first_ln, ignore.case = TRUE))
      } else {
        chunks <- trimws(strsplit(trimws(first_ln), "\\s{2,}")[[1]])
        chunks <- chunks[nzchar(chunks)]
        p_name <- if (length(chunks) >= 1L) clean_ocr_name(chunks[1]) else NA_character_
        p_name <- str_squish(sub("(?i)\\s+(?:retained|anticipated|estimated|paid|\\$[0-9].*)$", "", p_name))
      }

      if (length(entry_lines) >= 2L && !is.na(p_name) && grepl("(&|and|,)$", p_name, ignore.case = TRUE)) {
        ln2_lead <- sub("^(\\s*).*$", "\\1", entry_lines[2])
        if (nchar(ln2_lead) <= 4L) {
          c2 <- trimws(strsplit(trimws(entry_lines[2]), "\\s{2,}")[[1]])
          if (length(c2) >= 1L && !grepl("(?i)^(?:retained|anticipated|[0-9])", c2[1])) {
            p_name <- clean_ocr_name(paste(p_name, c2[1]))
          }
        }
      }

      if (is.na(p_name) || is_junk_party_name(p_name)) return(NULL)
      if (grepl("(?i)^(?:attorney|lobbyist|consultant|architect|contractor|general\\s+contractor|subcontractor|accountant|engineer|legal|counsel|broker|other|none)$", p_name)) return(NULL)

      tibble(
        party_name = p_name,
        role_raw = coalesce(role_m, "unspecified"),
        role_category = classify_retained_role(role_m, p_name),
        fee_amount = fee_val,
        fee_type = fee_tp,
        evidence_snippet = substr(sq, 1L, 240L)
      )
    }

    for (ln in lines) {
      tr <- trimws(ln)
      if (!nzchar(tr)) {
        if (length(cur_lines) > 0L && (grepl(role_kw_re, paste(cur_lines, collapse = " ")) || grepl("\\$[0-9]", paste(cur_lines, collapse = " ")))) {
          res <- flush_entry(cur_lines)
          if (!is.null(res)) out[[length(out) + 1L]] <- res
          cur_lines <- character()
        }
        next
      }
      if (grepl("(?i)^\\(Add\\s+sheets|^Check\\s+here\\s+if|^Ver\\.?\\s*20|^Page\\s+[0-9]", tr)) {
        if (length(cur_lines) > 0L) {
          res <- flush_entry(cur_lines)
          if (!is.null(res)) out[[length(out) + 1L]] <- res
          cur_lines <- character()
        }
        next
      }
      lead_spaces <- nchar(sub("^(\\s*).*$", "\\1", ln))
      first_chunk <- trimws(strsplit(tr, "\\s{2,}")[[1]][1])
      is_continuation_word <- grepl("(?i)^(?:retained|anticipated|to\\s+be\\s+retained|estimated|est\\.?|paid|pro\\s*bono|suite|ste\\.?|floor|fl\\.?|chicago|illinois|\\$|\\(?[0-9]{3}\\)?|[0-9]{1,5}\\s+[nsew]\\.?\\s+)", first_chunk)

      starts_new <- (lead_spaces <= 6L) && !is_continuation_word && nchar(first_chunk) >= 3L &&
        length(cur_lines) > 0L &&
        (grepl(role_kw_re, paste(cur_lines, collapse = " ")) || grepl("\\$[0-9]", paste(cur_lines, collapse = " ")) || length(cur_lines) >= 4L)

      if (starts_new) {
        res <- flush_entry(cur_lines)
        if (!is.null(res)) out[[length(out) + 1L]] <- res
        cur_lines <- ln
      } else {
        cur_lines <- c(cur_lines, ln)
      }
    }
    if (length(cur_lines) > 0L) {
      res <- flush_entry(cur_lines)
      if (!is.null(res)) out[[length(out) + 1L]] <- res
    }
    bind_rows(out)
  }

  bind_rows(lapply(blocks, parse_one_ret_block))
}

# --- Main Loop: Parse every EDS PDF packet-by-packet ---
filings_list <- list()
owners_list <- list()
retained_list <- list()

for (i in seq_len(nrow(eds_docs_dedup))) {
  doc <- eds_docs_dedup[i, ]
  pkts <- split_eds_packets(doc$text_layout)

  for (p_idx in seq_along(pkts)) {
    pkt <- pkts[[p_idx]]
    s1 <- parse_section_i(pkt)
    own_res <- parse_owners_from_packet(pkt, s1$disclosing_party_name)
    ret_df <- parse_retained_from_packet(pkt)

    own_df <- own_res$owners
    n_own_pct <- if (nrow(own_df) > 0L) sum(!is.na(own_df$ownership_pct)) else 0L
    n_off <- if (nrow(own_df) > 0L) sum(own_df$source_section == "section_ii_b1_officers") else 0L
    n_ret <- nrow(ret_df)

    # Skip phantom/empty splits that contain neither a disclosing party name nor any owners/retained parties
    if (is.na(s1$disclosing_party_name) && n_own_pct == 0L && n_off == 0L && n_ret == 0L) next

    filing_id <- paste0(doc$matter_id, "::", doc$source_role, "::", p_idx)
    filings_list[[length(filings_list) + 1L]] <- tibble(
      filing_id = filing_id,
      matter_id = doc$matter_id,
      record_number = doc$record_number,
      file_year = doc$file_year,
      source_role = doc$source_role,
      extract_method = doc$extract_method,
      eds_packet_index = as.integer(p_idx),
      disclosing_party_name = s1$disclosing_party_name,
      filing_role = s1$filing_role,
      applicant_referenced = s1$applicant_referenced,
      contact_person = s1$contact_person,
      see_attached_ownership_schedule = own_res$see_attached_sched,
      n_owners_with_pct = as.integer(n_own_pct),
      n_officers_directors = as.integer(n_off),
      n_retained_parties = as.integer(n_ret),
      has_noisy_or_handwritten_ocr = s1$has_noisy_or_handwritten_ocr
    )

    if (nrow(own_df) > 0L) {
      owners_list[[length(owners_list) + 1L]] <- own_df |>
        mutate(
          filing_id = filing_id,
          matter_id = doc$matter_id,
          record_number = doc$record_number,
          file_year = doc$file_year,
          source_role = doc$source_role,
          disclosing_party_name = s1$disclosing_party_name
        )
    }

    if (nrow(ret_df) > 0L) {
      retained_list[[length(retained_list) + 1L]] <- ret_df |>
        mutate(
          filing_id = filing_id,
          matter_id = doc$matter_id,
          record_number = doc$record_number,
          file_year = doc$file_year,
          source_role = doc$source_role,
          disclosing_party_name = s1$disclosing_party_name
        )
    }
  }
}

rda_eds_filings <- bind_rows(filings_list) |>
  left_join(rda_parsed, by = "matter_id", relationship = "many-to-one") |>
  distinct(filing_id, .keep_all = TRUE) |>
  arrange(file_year, record_number, eds_packet_index)

rda_eds_owners <- bind_rows(owners_list) |>
  mutate(owner_norm = gsub("[^a-z0-9]+", " ", tolower(owner_name)) |> str_squish()) |>
  distinct(matter_id, filing_id, source_section, owner_norm, ownership_pct, .keep_all = TRUE) |>
  group_by(matter_id) |>
  mutate(owner_row_id = paste0(matter_id, "::O", row_number())) |>
  ungroup() |>
  left_join(select(rda_parsed, matter_id, developer_entity, tif_district_name), by = "matter_id", relationship = "many-to-one") |>
  select(
    owner_row_id, matter_id, record_number, file_year, source_role, filing_id,
    developer_entity, tif_district_name, disclosing_party_name,
    source_section, owner_name, owner_norm, party_kind, ownership_pct,
    owner_title_or_note, owner_address, evidence_snippet
  ) |>
  arrange(file_year, record_number, owner_row_id)

rda_eds_retained <- bind_rows(retained_list) |>
  mutate(party_norm = gsub("[^a-z0-9]+", " ", tolower(party_name)) |> str_squish()) |>
  distinct(matter_id, filing_id, party_norm, role_category, .keep_all = TRUE) |>
  group_by(matter_id) |>
  mutate(retained_row_id = paste0(matter_id, "::R", row_number())) |>
  ungroup() |>
  left_join(select(rda_parsed, matter_id, developer_entity, tif_district_name), by = "matter_id", relationship = "many-to-one") |>
  select(
    retained_row_id, matter_id, record_number, file_year, source_role, filing_id,
    developer_entity, tif_district_name, disclosing_party_name,
    party_name, party_norm, role_raw, role_category, fee_amount, fee_type, evidence_snippet
  ) |>
  arrange(file_year, record_number, retained_row_id)

# --- 4. Extract General Contractor from RDA Section 2 Definitions & unify with EDS Section IV ---
extract_rda_sec2_gc <- function(txt) {
  if (is.na(txt) || !nzchar(txt)) return(list(gc = NA_character_, snip = NA_character_))
  m <- str_match(
    str_squish(txt),
    "[\"“]General\\s+Contractor[\"”]\\s+shall\\s+mean\\s+(?:\\([a1]\\)\\s+)?([^.;]{3,140})"
  )
  if (is.na(m[1, 2])) return(list(gc = NA_character_, snip = NA_character_))
  raw_snip <- m[1, 1]
  cand <- m[1, 2]
  # Strip trailing legal descriptors (", an Illinois limited liability company...", "which was selected...")
  cand <- sub(",?\\s+(?:an?\\s+(?:Illinois|Delaware|Indiana|Wisconsin|Michigan|Missouri|Texas|foreign|domestic)|which\\s+(?:was|is|will)|selected\\s+by|hired\\s+by|or\\s+such\\s+other|or\\s+another|or\\s+any\\s+other).*$", "", cand, ignore.case = TRUE)
  cand <- clean_ocr_name(cand)
  # Filter out blank draft placeholders ("the general contractor(s) hired by Developer...", "_____", "Section 6", "[STATE]")
  if (is.na(cand) || nchar(cand) < 4L ||
    grepl("(?i)^(?:the\\s+)?(?:genera[l!1]\\s+contractor|contractor|person|entity|firm|company|one\\s+or\\s+more|such\\s+|any\\s+|to\\s+be|tbd|blank|undetermined|initially|section\\s+[0-9]|a\\s+\\[?state\\]?|state\\s+entity)", cand)) {
    return(list(gc = NA_character_, snip = substr(raw_snip, 1L, 200L)))
  }
  list(gc = cand, snip = substr(raw_snip, 1L, 200L))
}

sec2_gc_df <- rda_parsed |>
  left_join(matters, by = "matter_id", relationship = "one-to-one") |>
  left_join(rda_full_text, by = "matter_id", relationship = "one-to-one") |>
  rowwise() |>
  mutate(
    gc_res = list(extract_rda_sec2_gc(rda_text_full)),
    rda_sec2_gc = gc_res$gc,
    rda_sec2_gc_snippet = gc_res$snip
  ) |>
  ungroup() |>
  select(matter_id, record_number, file_year, is_rda_amendment, developer_entity, tif_district_name,
    rda_sec2_gc, rda_sec2_gc_snippet)

eds_gc_df <- rda_eds_retained |>
  filter(role_category == "general_contractor") |>
  group_by(matter_id) |>
  summarise(
    eds_sec4_gc = first(party_name[order(-coalesce(fee_amount, 0))]),
    eds_sec4_gc_fee = if (any(is.finite(fee_amount))) max(fee_amount[is.finite(fee_amount)]) else NA_real_,
    eds_sec4_gc_all = paste(unique(party_name), collapse = "; "),
    .groups = "drop"
  )

rda_eds_gc <- sec2_gc_df |>
  left_join(eds_gc_df, by = "matter_id", relationship = "one-to-one") |>
  mutate(
    best_ordinance_gc = coalesce(rda_sec2_gc, eds_sec4_gc),
    ordinance_gc_source = case_when(
      !is.na(rda_sec2_gc) & !is.na(eds_sec4_gc) ~ "both_rda_sec2_and_eds_sec4",
      !is.na(rda_sec2_gc) ~ "rda_sec2_definition",
      !is.na(eds_sec4_gc) ~ "eds_sec4_retained_parties",
      TRUE ~ "none_draft_or_omitted"
    )
  ) |>
  arrange(file_year, record_number)

# --- 5. Coverage & Quality Audit Table ---
n_total_rdas <- nrow(rda_parsed)
n_orig_rdas <- sum(!rda_parsed$is_rda_amendment)
mids_with_eds <- unique(eds_docs_dedup$matter_id)
mids_with_owners_pct <- unique(rda_eds_owners$matter_id[!is.na(rda_eds_owners$ownership_pct)])
mids_with_any_owner_or_off <- unique(rda_eds_owners$matter_id)
mids_with_indiv_owner <- unique(rda_eds_owners$matter_id[rda_eds_owners$party_kind == "individual"])
mids_with_retained <- unique(rda_eds_retained$matter_id)
mids_with_lobbyist <- unique(rda_eds_retained$matter_id[rda_eds_retained$role_category == "lobbyist"])
mids_with_attorney <- unique(rda_eds_retained$matter_id[rda_eds_retained$role_category == "attorney"])
mids_with_eds_gc <- unique(rda_eds_retained$matter_id[rda_eds_retained$role_category == "general_contractor"])

desc_audit <- tribble(
  ~metric, ~count, ~denominator, ~share, ~note,
  "total_post2010_private_rdas", n_total_rdas, NA_integer_, NA_real_, "All post-2010 parsed private RDA ordinances (originals + amendments)",
  "original_post2010_private_rdas", n_orig_rdas, n_total_rdas, round(n_orig_rdas / n_total_rdas, 4), "Original post-2010 RDAs only",
  "rdas_with_real_eds_pdf", length(mids_with_eds), n_total_rdas, round(length(mids_with_eds) / n_total_rdas, 4), "RDAs with filled-out EDS across main PDF, separate EDS PDF, or original O*.pdf",
  "orig_rdas_with_real_eds_pdf", sum(!rda_parsed$is_rda_amendment & rda_parsed$matter_id %in% mids_with_eds), n_orig_rdas,
    round(mean(rda_parsed$matter_id[!rda_parsed$is_rda_amendment] %in% mids_with_eds), 4), "Original RDAs with filled-out EDS",
  "total_eds_filing_packets_parsed", nrow(rda_eds_filings), NA_integer_, NA_real_, "Individual Disclosing Party EDS packets across multi-tier LLC stacks",
  "eds_packets_flagged_noisy_or_handwritten", sum(rda_eds_filings$has_noisy_or_handwritten_ocr), nrow(rda_eds_filings),
    round(mean(rda_eds_filings$has_noisy_or_handwritten_ocr), 4), "Packets with missing disclosing party name or handwritten/noisy OCR",
  "rdas_with_pct_beneficial_owners", length(mids_with_owners_pct), length(mids_with_eds), round(length(mids_with_owners_pct) / length(mids_with_eds), 4), "RDAs with >=1 numeric % beneficial owner parsed from Section II.B.2 or Schedule A",
  "rdas_with_any_owner_or_officer", length(mids_with_any_owner_or_off), length(mids_with_eds), round(length(mids_with_any_owner_or_off) / length(mids_with_eds), 4), "RDAs with >=1 beneficial owner or Section II.B.1 officer/manager",
  "rdas_with_named_human_owner_or_officer", length(mids_with_indiv_owner), length(mids_with_eds), round(length(mids_with_indiv_owner) / length(mids_with_eds), 4), "RDAs piercing the LLC to at least one named human individual",
  "total_owner_and_officer_rows", nrow(rda_eds_owners), NA_integer_, NA_real_, "Total beneficial owner (>7.5% / Schedule A) + officer/manager rows",
  "rdas_with_section_iv_retained_parties", length(mids_with_retained), length(mids_with_eds), round(length(mids_with_retained) / length(mids_with_eds), 4), "RDAs with >=1 Section IV Retained Party parsed",
  "rdas_with_disclosed_lobbyist", length(mids_with_lobbyist), length(mids_with_eds), round(length(mids_with_lobbyist) / length(mids_with_eds), 4), "RDAs disclosing >=1 registered lobbyist in Section IV",
  "rdas_with_disclosed_attorney", length(mids_with_attorney), length(mids_with_eds), round(length(mids_with_attorney) / length(mids_with_eds), 4), "RDAs disclosing >=1 attorney/law firm in Section IV",
  "rdas_with_eds_general_contractor", length(mids_with_eds_gc), length(mids_with_eds), round(length(mids_with_eds_gc) / length(mids_with_eds), 4), "RDAs disclosing >=1 General Contractor in EDS Section IV",
  "rdas_with_any_ordinance_gc_sec2_or_eds", sum(!is.na(rda_eds_gc$best_ordinance_gc)), n_total_rdas, round(mean(!is.na(rda_eds_gc$best_ordinance_gc)), 4), "RDAs with named General Contractor from RDA Section 2 or EDS Section IV",
  "total_retained_party_rows", nrow(rda_eds_retained), NA_integer_, NA_real_, "Total Section IV Retained Party rows across all roles"
)

cat("\n=== EDS Parsing Coverage Audit ===\n")
print(desc_audit, n = 20)

SaveData(rda_eds_filings, "filing_id", "../output/rda_eds_filings.parquet")
SaveData(rda_eds_owners, "owner_row_id", "../output/rda_eds_owners.parquet")
SaveData(rda_eds_retained, "retained_row_id", "../output/rda_eds_retained_parties.parquet")
SaveData(rda_eds_gc, "matter_id", "../output/rda_eds_general_contractors.parquet")
SaveData(desc_audit, "metric", "../output/desc_eds_coverage_audit.csv")
