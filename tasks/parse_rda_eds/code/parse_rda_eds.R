# setwd("tasks/parse_rda_eds/code")
# Parses layout-preserved Economic Disclosure Statement (EDS) text (../output/elms_eds_layout_text.parquet)
# across all post-2010 private TIF Redevelopment Agreements (2010-2026) into structured tables:
#   1. rda_eds_filings.parquet             - 1 row per individual EDS Disclosing Party packet (multi-tier LLC stack)
#   2. rda_eds_owners.parquet              - >7.5% beneficial owners (Section II.B.2, attached Ownership Schedules,
#                                            Online EDS) and officers/directors/managing members (II.B.1 + Boards)
#   3. rda_eds_retained_parties.parquet    - Section IV Retained Parties (inline paper, attached schedules, Online EDS:
#                                            Lobbyists, Attorneys, General Contractors, Architects, Consultants, CPAs)
#   4. rda_eds_general_contractors.parquet - Unified ordinance-level General Contractor table (RDA Section 2 + EDS IV)
#   5. desc_eds_coverage_audit.csv         - Transparent coverage & OCR-quality audit across all post-2010 RDAs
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

# --- 1. Layout-Preserving OCR Normalization & Cleaning Helpers ---
# Collapses single-space OCR letter-spacing (e.g. "S E C T I O N", "A T T O R N E Y") while strictly
# preserving 2+ space column layout gaps, newlines, and form-feed (\f) page boundaries.
normalize_eds_ocr <- function(txt) {
  s <- coalesce(as.character(txt), "")
  s <- gsub("(?<=\\b[A-Za-z]) (?=[A-Za-z](?: [A-Za-z]){2,}\\b)", "", s, perl = TRUE)
  s <- gsub("«fc|«fe|&amp;", "&", s, perl = TRUE)
  s <- gsub("(?i)\\bSEC[ \\t]+HON\\b", "SECTION", s, perl = TRUE)
  s <- gsub("(?i)\\bSECTION[ \\t]+I[ \\t]I[ \\t]I(?![A-Za-z])", "SECTION III", s, perl = TRUE)
  s <- gsub("(?i)\\bSECTION[ \\t]+HII(?![A-Za-z])", "SECTION III", s, perl = TRUE)
  s <- gsub("(?i)\\bSECTION[ \\t]+I[ \\t]I(?![A-Za-z])", "SECTION II", s, perl = TRUE)
  s <- gsub("(?i)\\bSECTION[ \\t]+I[ \\t]V(?![A-Za-z])", "SECTION IV", s, perl = TRUE)
  s <- gsub("(?i)\\bSECTION[ \\t]+1V(?![A-Za-z])", "SECTION IV", s, perl = TRUE)
  s <- gsub("(?i)\\bDISCLOSUR[EK][ \\t]+O[FK]\\b", "DISCLOSURE OF", s, perl = TRUE)
  s
}

# Guard against RDA contract body pages embedded in the same PDF as the EDS
# (Chicago RDA contracts use decimal sections like 8.01, 10.03, 11.01; EDS forms use Roman numerals I-V).
is_rda_body_page <- function(pg) {
  grepl(
    "(?i)THIS\\s+REDEVELOPMENT\\s+AGREEMENT|SECTION\\s+(?:SEVENTEEN|17)\\b.*NOTICES|WITH\\s+(?:A\\s+)?COP(?:Y|IES)\\s+TO:|SHALL\\s+HAVE\\s+THE\\s+MEANING\\s+SET\\s+FORTH|REDEVELOPMENT\\s+PROJECT\\s+COSTS|REQUISITION\\s+FORM|ESCROW\\s+AGREEMENT|LEGAL\\s+DESCRIPTION|PERMANENT\\s+INDEX\\s+NUMBER|MBE\\s+TOTAL|WBE\\s+TOTAL|MBE\\s*(?:OR|/)\\s*WBE|PREVAILING\\s+WAGE|CERTIFIED\\s+PAYROLL|PRIOR\\s+WRITTEN\\s+APPROVAL\\s+OF\\s+DPD|DISQUALIFICATION\\s+OF\\s+ANY\\s+MBE|ENVIRONMENTAL\\s+DUE\\s+DILIGENCE|ENVIRONMENTAL\\s+LAWS\\s+AND\\s+THIS\\s+AGREEMENT|LENDER\\s+FINANCING|EVENTS?\\s+OF\\s+DEFAULT|REMEDIES\\s+AGAINST\\s+DEVELOPER|TAX\\s+LIEN\\s+OR\\s+OTHER\\s+PRIOR\\s+LIEN|CITY\\s+RESIDENCY\\s+REQUIREMENT|STATEMENTS?\\s+OF\\s+NET\\s+ASSETS|ATTORN\\s+TO\\s+AND\\s+RECOGNIZE|SPECIALLY\\s+DESIGNATED\\s+NATIONALS|ARTICLE\\s+III\\s+RECAPTURE",
    pg, perl = TRUE
  ) || grepl("(?m)^\\s*(?:SECTION\\s+)?(?:[3-9]|1[0-9])\\.[0-9]{2}\\.?\\s+[A-Z][a-z]+", pg, perl = TRUE)
}

clean_ocr_name <- function(x) {
  s <- coalesce(as.character(x), "")
  s <- gsub("«fc|«fe|&amp;", "&", s, perl = TRUE)
  s <- gsub("[•▪■□●○◆◇|_~^*`=\\[\\]]+", " ", s, perl = TRUE)
  s <- gsub("(?<=\\b[A-Za-z]) (?=[A-Za-z](?: [A-Za-z]){2,}\\b)", "", s, perl = TRUE)
  s <- str_squish(s)
  # Strip leading status prefixes ("Retained:", "Anticipated:") and honorifics ("Mr.", "Ms.", "Mrs.")
  s <- sub("(?i)^(?:re[lt]a[imn]{1,2}[ec]d|anticipated|to\\s+be\\s+retained)\\s*[:;-]\\s*", "", s, perl = TRUE)
  s <- sub("^(?:Mr|Ms|Mrs)\\.\\s+", "", s, ignore.case = TRUE)
  # Strip leading "City, ST ZIP" overflow wrapped from a prior row
  s <- sub("^(?:Chicago|Washington|New York|Boston|Evanston|Skokie|Cicero|Oak Park|Rosemont|Greenwich|Wilmington|Dover|Northbrook|Itasca|Lombard),?\\s+[A-Z]{2}\\s+[0-9]{5}(?:-[0-9]{4})?\\s+", "", s, ignore.case = TRUE)
  # Semicolon-delimited inline format ("MAP Strategies; 181 W. Madison; Code Consultant; $4,230")
  if (grepl(";\\s*(?:[0-9]|Chicago|Attorney|Architect|Consultant|Contractor|Retained|Anticipated|\\$)", s, ignore.case = TRUE, perl = TRUE)) {
    s <- sub(";.*$", "", s)
  }
  # Strip trailing "(retained)" / "(anticipated)" / "(Relationship...)" tags
  s <- sub("(?i)\\s*\\(?(?:re[lt]a[imn]{1,2}[ec]d|anticipated|to\\s+be\\s+retained|relationship[- :][^)]*)\\)?\\s*[:;,-]?.*$", "", s, perl = TRUE)
  s <- sub("(?i)\\s*[-–—]\\s*(?:re[lt]a[imn]{1,2}[ec]d|anticipated|sole\\s+member|managing\\s+member|general\\s+partner)\\b.*$", "", s, perl = TRUE)
  # Strip glued street addresses (numeric or written-out "One Liberty Plaza" / "330 N . Ashland" / "7744S Stony" / "20 8, Clark")
  s <- sub("(?i)[;:,]?\\s*\\$?[0-9()]{1,6}\\s*(?:[NSEW]\\s*\\.?|North|South|East|West)\\s+[A-Za-z].*$", "", s, perl = TRUE)
  s <- sub("(?i)[;:,]?\\s*[0-9]{1,5}\\s+[NSEW]\\.[A-Za-z].*$", "", s, perl = TRUE)
  s <- sub("(?i),\\s*[0-9]{1,5}\\s+[85],?\\s+[A-Za-z]+,\\s*(?:Suite|Ste|Chicago)\\b.*$", "", s, perl = TRUE)
  s <- sub("(?i)[;:,]?\\s+(?:One|Two|Three)\\s+(?:North|South|East|West|Liberty|Uberty|Prudential|Financial)\\s+[A-Za-z].*$", "", s, perl = TRUE)
  s <- sub("(?i)[;:,]?\\s+[0-9]{2,5}\\s+[A-Za-z]+\\s+(?:Ave|Avenue|St|Street|Rd|Road|Blvd|Dr|Drive|Pl|Place|Pkwy|Parkway|Way|Plaza|Circle|Court|Ct)\\b.*$", "", s, perl = TRUE)
  s <- sub("(?i)[;:,]?\\s+[0-9]{3,5}\\s+[A-Za-z]+(?:Ave|St|Rd|Blvd|Dr)\\.?\\b.*$", "", s, perl = TRUE)
  s <- sub("(?i)[;:,]?\\s+(?:Chicago|Washington|New York|Boston|Evanston|Skokie|Cicero|Oak Park|Rosemont|Greenwich|Wilmington|Dover|Cleveland|Atlanta|Minneapolis|Toronto|Columbus|San Francisco|Los Angeles|Northbrook|Lombard|Itasca|Burr Ridge|Sugarland|Camden|Memphis),?\\s+(?:I\\s*L|DC|NY|MA|CT|DE|OH|GA|MN|ON|CA|NJ|TX|TN)\\b.*$", "", s, perl = TRUE)
  # Strip trailing role labels glued after punctuation (never bare "Architects" or "Consultants" inside firm names)
  s <- sub("(?i)[,;.:-]\\s*(?:Current\\s+|Project\\s+|Tax\\s+)?(?:Attorneys?|Counsel|General\\s+Contractor|Subcontractor|Lobbyist|Accountant|Auditor|Broker|Engineer)\\.?\\s*$", "", s, perl = TRUE)
  s <- sub("(?i)\\s+(?:Current\\s+Attorneys?|Co-?Underwriter'?s?\\s+Counsel|General\\s+Contractor|Tax\\s+Attorney|Project\\s+Attorney|Development\\s+Consultant)\\s*$", "", s, perl = TRUE)
  s <- gsub("^[,;:.'\"‘’“”/()-]+|[,;:.'\"‘’“”/()-]+$", "", s)
  str_squish(s)
}

is_junk_party_name <- function(s) {
  if (is.na(s) || nchar(s) < 3L || nchar(s) > 105L) return(TRUE)
  sl <- tolower(s)
  n_alpha <- nchar(gsub("[^A-Za-z]", "", s))
  if (n_alpha < 3L || (n_alpha / max(1L, nchar(s))) < 0.55) return(TRUE)
  # Exact placeholder / header / non-vendor budget line words
  if (grepl("^(?:none|n/?a|not\\s+applicable|nil|zero|same|same\\s+as\\s+above|see\\s+attached|see\\s+exhibit|see\\s+schedule|see\\s+attachment|attached|tbd|to\\s+be\\s+determined|no\\s+members|no\\s+owners|name|title|role|officer/director|business\\s+address|address|percentage\\s+interest|entity|individual|retained|retaine'd|anticipated|estimated|paid|fees?|total|subtotal|amount|category|subcontractor|vendor|firm|yes|no|check\\s+one|page\\s+[0-9]|ver\\.?\\s*20[0-9]{2}|lo\\s+be|to\\s+be|tc\\s+be|lo\\s+he|short-term\\s+investments?|relationship\\(?s?\\)?|disclosure|building\\s+permits?|permit\\s+fees?|contingency|surveys?|environmental|market\\s+study|legal|architecture|construction|accounting|relocation|cost|sewer|civil\\s+e[il1]gineering|mbe|wbe|llc|llp|inc|corp|ltd|p\\.?c\\.?|counselors|company|insurance|whether|des|ave|landscape|remediation|consultant|anticipate\\s+retaining|prime\\s+consultant.*|sub[- ]?contracted\\s+consultants?|printing\\s+costs.*|marketi\\s*n\\s*g\\s*&\\s*leasing|senior\\s+apartments\\s+lp|community\\s+development\\s+corporation|co-?operative\\s+and|housing\\s+trust|environmental\\s+services,?\\s+inc|groundwater\\s+and|architectural|engineering|developer\\s+fee.*|acquisition\\s+cost|environmental\\s+remediation)$", sl, perl = TRUE)) {
    return(TRUE)
  }
  # EDS form boilerplate, OCR-corrupted headers, Section V certifications, budget lines, or legal footnote prose
  if (grepl("^fees?\\s*[:($]|^fees?\\s+(?:paid|estimated)|^[0-9]+\\.\\s+the\\s+disclosing|^(?:acquisition\\s+cost|architect\\s*[-–]|architect\\s+fees|architectural\\s*&\\s*design|architecture\\s*[-–]|architecture\\s+and$|contingency[-/]|contractor\\s+general\\s+conditions|developer\\s+fee|environmental\\s+remediation|hard\\s+costs?|soft\\s+costs?|site\\s+work|general\\s+conditions|construction\\s+cost\\s+is\\s+estimated|design\\s+fees?\\s+are\\s+estimated|estimated\\s+contract\\s+value)|at\\s+closing\\s+.*will\\s+acquire|by\\s+closing,?\\s+.*will\\s+join|will\\s+hold\\s+a$|currently\\s+(?:has|as)\\s+an\\s+owners|disclosing\\s+part|diselosing\\s+part|dischising\\s+part|disclosmy\\s+part|percentage\\s+interest|business\\s+address|retained\\s+part(?:y|ies)|indica[tl]e\\s+whe[tl]her|note:|no'?[tf]e:|each\\s+legal\\s+(?:en|ci)|full\\s+names?\\s+and\\s+titles?|check\\s+on\\s*e\\s+of\\s+the|municipal\\s+code|city\\s+elected\\s+official|familial\\s+relationship|section\\s+[ivx0-9]+|hourly\\s+ra[tl]e|not\\s+an\\s+accep|nol\\s+an\\s+accep|acceptable\\s+res|add\\s+sheets\\s+if|if\\s+none,?\\s+check|if\\s+yes,?\\s+please|if\\s*no\\s+explana|please\\s+provide\\s+the\\s+following|direct\\s+or\\s+indirect|in\\s+excess\\s+of\\s+7\\.5|owns\\s+or\\s+has\\s+a\\s+beneficial|owns\\s+10%\\s+or\\s+more|has\\s+any\\s+person\\s+who|regular\\s+payroll|subcon[tl]r[ae]c[tl]or,?\\s+(?:att|ait)|nature\\s+of\\s+the\\s+relationship|total\\s+amount\\s+of\\s+the\\s+fees|reasonably\\s+intended\\s+to\\s+achieve|submitted\\s+in\\s+connection|appendix\\s+[abc]|ver\\.?\\s*20[0-9]{2}|undertakes\\s+to\\s+influence|administrative\\s+act|on\\s+behalf\\s+of\\s+any\\s+person|unpaid\\s+basis|defined\\s+in\\s+mcc|as\\s+def[imlt]{1,3}ned\\s+in|chapter\\s+2-156|consult\\s+for\\s+defined|cqnsult\\s+for\\s+defined|re[lti]a[imn]{1,2}[ec]d\\s+or|retain\\s+e\\s+d|ret['’` ]?dined|te[tl]ained\\s+or|^(?:to|io|te|lo)?\\s*(?:b[ ,.]*e|he)\\s*[> ]*r[cefitl]{2,5}['’` ]?[a-z]{2,7}|^(?:to|io|te|lo)\\s+(?:be|he)\\s+ivteined|lobbyist,?\\s+e[tl]c|lobbyis[tfil]|also\\s+means\\s+any\\s+person|certification\\s+regarding|disclosure\\s+\\.?act\\s+of|federal\\s+lobbying|updated\\s+certification|facilities\\s+and\\s+equipment|common\\s+use\\s+of\\s+employees|organization\\s+of\\s+a\\s+business|neither\\s+the\\s+disclosing|inspector\\s+general|popectur\\s+general|integrity\\s+compliance|itegrits\\s+compliance|for\\s+taxes\\s+or\\s+assessments|virtue\\s+of\\s+legal\\s+process|full-?time\\s+employees|fu\\s*l\\s*l\\s*-\\s*ti\\s*m\\s*e|employees\\s+as\\s+of|had\\s+approximately|certified\\s+payroll|prevailing\\s+wage|disqualification\\s+of|disqualified\\s+general|prior\\s+written\\s+approval|remedies\\s+against\\s+developer|funds\\s+to\\s+developer|work\\s+on\\s+the\\s+project|cook\\s+coun\\s*t\\s*y\\s+tre|u\\.?s\\.?\\s+departme\\s*n\\s*t\\s+of\\s+housing|contactors|cortiactors|vicligible|suanection\\s+wih|retuif\\s+value|attiliated\\s+entity|net\\s+assets|public\\s+filings|child\\s+support|arrearage|affiliated\\s+entit|affilialed\\s+entit|responsible\\s+official|ineligible\\s+entity|meaning\\s+any\\s+contractor|under.?\\s*com[mr]o?n\\s+cont|underxomraon|during\\s+the\\s+5\\s+years|during\\s+the\\s+five\\s+years|ownership\\s+interest\\s+in\\s+the|beneficially\\s+owns\\s+greater|it\\s+is\\s+anticipated|^\\*?\\s*it\\s+is\\b|this\\s+appendix\\s+is\\s+to\\s+be|fhis\\s+appendix\\s+is\\s+to\\s+be|upon\\s+closing\\s+of\\s+this|this\\s+eds\\s+is\\s+signed|voluntary\\s+affir|position\\s+of\\s+the\\s+firm|connection\\s+with\\s+the\\s+matter|^relation[5s]hip|^refationship|allorney|procurement\\s+services|sewer\\s+charges|parking\\s+tickets|sales\\s+taxes|subparagraph|make\\s+the\\s+disclosure|please\\s+take\\s+note|before\\s+the\\s+date|assigned\\s+to\\s+the\\s+partnership|in\\s+the\\s+aggregate|more\\s+than|impossible\\s+to\\s+determine|understanding\\s+that|no\\s+client|dtc\\s+participants|cede\\s*&\\s*co\\.|publicly\\s+disclose\\s+the\\s+percentages|beneficially\\s+owned\\s+by|receivable,?\\s+with|inlerat\\s+rates|interest\\s+rates?\\s+range|equal\\s+employment|affirmative\\s+action|in\\s+response\\s+to\\s+question|branded\\s+hat|city\\s+of\\s+chicago\\b", sl, perl = TRUE)) {
    return(TRUE)
  }
  # Reject sentence fragments (8+ words containing prose clause connectors)
  n_words <- length(strsplit(sl, "\\s+")[[1]])
  if (n_words >= 8L && grepl("\\b(that|which|whether|shall|will\\s+be|have\\s+not|does\\s+not|are\\s+not|prior\\s+to|pursuant\\s+to|with\\s+respect\\s+to|in\\s+excess\\s+of|represent|including\\s+those|nothing\\s+in)\\b", sl)) {
    return(TRUE)
  }
  # Reject OCR garble (excessive weird capitalization / consonant-only noise like "kJh l^Uiticj^", "TiTTV-rt-Viy")
  if (grepl("^[a-z]{1,2}[A-Z][a-z]{1,2}[A-Z]|-[a-z]{1,2}-[A-Z]", s)) return(TRUE)
  # Pure street address or city/state/zip line mistaken for a party name
  if (grepl("^[0-9]{1,5}\\s+(?:[nsewc]\\.?\\s+|north\\s+|south\\s+|east\\s+|west\\s+)?[a-z0-9 .]+\\b(?:st|street|ave|avenue|rd|road|blvd|boulevard|dr|drive|pl|place|pkwy|parkway|wacker|lasalle|michigan|clark|dearborn|monroe|madison|franklin|halsted|broadway|suite|ste|floor|fl)\\b", sl)) {
    return(TRUE)
  }
  if (grepl("^(?:chicago|evanston|oak\\s+park|skokie|new\\s+york|boston|cleveland|atlanta|duluth|wilmington|dover|schaumburg|naperville|itasca|glenview|northbrook|washington|columbus|san\\s+francisco|los\\s+angeles|lombard|bensenville|riverdale),?\\s+[a-z]{2}\\b", sl)) {
    return(TRUE)
  }
  FALSE
}

classify_entity_vs_individual <- function(name) {
  if (is.na(name)) return(NA_character_)
  if (grepl("(?i)\\b(l\\.?\\s*l\\.?\\s*c\\.?|l\\.?\\s*l\\.?\\s*p\\.?|l\\.?\\s*p\\.?|p\\.?\\s*c\\.?|inc\\.?|incorporated|corp\\.?|corporation|company|co\\.|ltd\\.?|limited|partners|partnership|holdings|holdco|trust|fund|capital|development|developers|properties|property|ventures|group|associates|management|realty|real\\s+estate|nfp|not-for-profit|foundation|association|authority|council|bank|equity|investments|investors|enterprises|church|ministries|services|center|institute|society|housing|community|neighborhood|initiative|initiatives|builders|construction|architects|architecture|engineering|engineers|consulting|consultants|advisors|strategies|law\\s+offices?|attorneys|charitable|alliance|cooperative|co-?op|hospital|health|system|systems|medical|museum|theater|theatre|academy|school|schools|university|college|studio|studios|labs|foods|grocery|manufacturing|industries|industrial|steel|chocolate|hotel|hotels|residences|apartments|manor|village|plaza|commons|station|park|centre|chicago|reit|gmbh|s\\.?a\\.?r\\.?l\\.?|establishment|anstalt|financial|bancorp|nominee|manager|member)\\b|&", name, perl = TRUE)) {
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

parse_fee <- function(x, allow_plain_commas = FALSE) {
  s <- gsub("([0-9]),\\s+([0-9]{3})", "\\1,\\2", coalesce(as.character(x), ""))
  s <- gsub("(\\$\\s*[0-9]{1,3})\\.([0-9]{3})\\.([0-9]{3})\\b", "\\1,\\2,\\3", s)
  s <- gsub("(\\$\\s*[0-9]{1,3})\\.([0-9]{3})\\.([0-9]{2})\\b", "\\1,\\2.\\3", s)
  s <- gsub("(\\$\\s*[0-9]{1,3})\\.([0-9]{3})\\b(?!\\.[0-9])", "\\1,\\2", s, perl = TRUE)
  # Primary: explicit "$" amount (handles "$50,000", "$50K", "$1.2M"; takes largest if paid + unpaid both listed)
  dollar_val <- NA_real_
  ms <- str_match_all(s, "(?i)\\$\\s*([0-9][0-9,]*(?:\\.[0-9]{1,2})?)\\s*(k|m|million|thousand)?\\b")[[1]]
  if (nrow(ms) > 0L) {
    vals <- vapply(seq_len(nrow(ms)), function(k) {
      v <- suppressWarnings(as.numeric(gsub(",", "", ms[k, 2])))
      if (!is.finite(v)) return(NA_real_)
      mult <- tolower(coalesce(ms[k, 3], ""))
      if (mult %in% c("k", "thousand")) v <- v * 1e3
      if (mult %in% c("m", "million")) v <- v * 1e6
      if (v < 0 || v > 5e8) NA_real_ else v
    }, numeric(1))
    vals <- vals[is.finite(vals)]
    if (length(vals) > 0L) dollar_val <- max(vals)
  }
  # Secondary (structured Retained Parties schedule tables where $ was omitted or OCR'd to s/5/3,
  # OR where a street address like "527 S. Wells" got OCR'd as "$27" while the real fee "20,000" sits on the right):
  if (allow_plain_commas && (is.na(dollar_val) || dollar_val < 100)) {
    mc <- str_match_all(s, "(?<![0-9.])([0-9]{1,3}(?:,[0-9]{3})+(?:\\.[0-9]{1,2})?)(?![0-9])")[[1]]
    if (nrow(mc) > 0L) {
      vals <- suppressWarnings(as.numeric(gsub(",", "", mc[, 2])))
      vals <- vals[is.finite(vals) & vals >= 500 & vals <= 5e8]
      if (length(vals) > 0L) return(max(vals))
    }
  }
  dollar_val
}

classify_retained_role <- function(role_txt, name_txt = "") {
  blob <- tolower(paste(coalesce(role_txt, ""), coalesce(name_txt, "")))
  rl <- tolower(coalesce(role_txt, ""))
  if (grepl("lobby|government\\s+relations|public\\s+affairs|legislative", rl, perl = TRUE)) return("lobbyist")
  if (grepl("general\\s+contractor|\\bgc\\b|construction\\s+manag|design[- ]build|contractor|subcontractor|builder|construction(?!\\s+document\\s+review)|clean-?up|soil\\s+remed", rl, perl = TRUE)) return("general_contractor")
  if (grepl("att(?:o|io|ro|i)?r?n?e?y|attomey|legal|counsel|law\\s+firm|lawyer|zoning|bond\\s+counsel", rl, perl = TRUE)) return("attorney")
  if (grepl("arch[il1]tect|archtitec", rl, perl = TRUE)) return("architect")
  if (grepl("engineer|engineenng|environ|survey|geotech|testing|remediation|phase\\s+[i12]", rl, perl = TRUE)) return("engineer_environmental")
  if (grepl("accountant|accounting|cpa|audit|tax\\s+credit", rl, perl = TRUE)) return("accountant_auditor")
  if (grepl("consu[l1i]t|expedit|advis|planner|planning|market\\s+study|project\\s+manag|owner.?s?\\s+rep|asset\\s+manag|code\\s+consult|underwriting|pre-?development|historic", rl, perl = TRUE)) return("consultant_tif")
  if (grepl("broker|title|apprais|lender|syndicat|underwrit|insur|bank", rl, perl = TRUE)) return("broker_lender_title")
  # Secondary fallback from firm name if role text was omitted/OCR-damaged
  if (grepl("\\b(llp|p\\.?c\\.?)\\b|law\\s+office|attorneys|legal\\s+group|applegate|dla\\s+piper|neal\\s*(?:&|and)\\s*leroy|charity\\s*(?:&|and)\\s*associates|taft\\s+stettinius|toft\\s+stet|shefsky|katten|sidley|foley\\s*(?:&|and)\\s*lardner|dykema|quarles|thompson\\s+coburn|schiff\\s+hardin|holland\\s*(?:&|and)\\s*knight|greenberg\\s+traurig|reyes\\s+kurson|chuhak|polsinelli|barnes\\s*(?:&|and)\\s*thornburg|perkins\\s+coie|ginsberg\\s+jacobs|acosta\\s+ezgur|denton|mayer\\s+brown|ungaretti|nixon\\s+peabody|chico\\s*(?:&|and)\\s*nun|chtco\\s*(?:&|and)\\s*nun|pro\\s+creative\\s+law", blob, perl = TRUE)) return("attorney")
  if (grepl("arch[il1]tect|lbba|landon\\s+bone|lisec", blob, perl = TRUE)) return("architect")
  if (grepl("construction|builders|contracting|linn[ -]mathes|ujamaa|walsh\\s+construction|powers\\s*(?:&|and)\\s*sons|mcshane|denco", blob, perl = TRUE)) return("general_contractor")
  if (grepl("consulting|advisors|strategies|friedman|laube|drw\\s+industrial|johnson\\s+research|kloa|teska|kretchmer|goodman\\s+williams|macrostie|crow\\s+island", blob, perl = TRUE)) return("consultant_tif")
  if (grepl("novogradac|cohn\\s*reznick|plante\\s+moran|ringold\\s+financial|cpa|account", blob, perl = TRUE)) return("accountant_auditor")
  if (grepl("engineer|terracon|pioneer|flood\\s+testing|survey|environ|spaceco|silman", blob, perl = TRUE)) return("engineer_environmental")
  if (grepl("appraisal|william\\s+blair|wilkam\\s+blair|rbc\\s+capital|cushman|jll\\b|integra\\s+realty", blob, perl = TRUE)) return("broker_lender_title")
  if (grepl("lobby", blob, perl = TRUE)) return("lobbyist")
  "other"
}

# --- 2. Split Document into Individual EDS Packets (Paper + Online EDS) ---
# Combine BOTH Section I and "Legal name of the Disclosing Party" boundaries AND preserve any leading
# EDS pages before the first clean Section I header (fixes PDFs where Packet #1's cover page has OCR typos).
split_eds_packets <- function(txt) {
  pos1 <- gregexpr("(?i)SECTION\\s+[I1l|]\\s*[-–—:~.]*\\s*GENERAL\\s+INFORMATION", txt, perl = TRUE)[[1]]
  pos2 <- gregexpr("(?i)A[.,]?\\s*Legal\\s+name\\s+of\\s+the\\s+Disclosing\\s+Party", txt, perl = TRUE)[[1]]
  pos <- sort(unique(c(pos1[pos1 > 0L], pos2[pos2 > 0L])))
  if (length(pos) == 0L) return(list(txt))
  keep <- pos[1]
  for (p in pos[-1]) {
    if (p - tail(keep, 1L) >= 1800L) keep <- c(keep, p)
  }
  # Preserve leading pages (e.g. Packet #1 when its Section I cover was handwritten/OCR-damaged)
  if (keep[1] > 200L) keep <- c(1L, keep)
  ends <- c(keep[-1] - 1L, nchar(txt))
  lapply(seq_along(keep), function(k) substr(txt, keep[k], ends[k]))
}

# --- 3. Section I Disclosing Party Metadata (Paper + Online EDS) ---
parse_section_i <- function(pkt) {
  s1_end <- regexpr("(?i)SECTION\\s+II\\s*[-–—:~.]*\\s*DISCLOSURE", pkt, perl = TRUE)[1]
  s1 <- if (!is.na(s1_end) && s1_end > 50L) substr(pkt, 1L, s1_end - 1L) else substr(pkt, 1L, min(3500L, nchar(pkt)))

  m_name_block <- str_match(
    s1,
    "(?is)(?:Legal\\s+name\\s+of\\s+the\\s+Disclosing\\s+Party[^\\n]*\\n)([\\s\\S]{1,500}?)(?=Check\\s+ONE|Indicate\\s+whether|Enter\\s+d/b/a|The\\s+Disclosing\\s+Party\\s+submitting|B\\.\\s*Business\\s+address)"
  )
  dp_name <- NA_character_
  if (!is.na(m_name_block[1, 2])) {
    lines <- trimws(strsplit(m_name_block[1, 2], "\n")[[1]])
    lines <- lines[nzchar(lines)]
    lines <- lines[!grepl("(?i)include\\s+d/?b/?a|enter\\s+d/?b/?a|if\\s+applicable|check\\s+on\\s*e|page\\s+[0-9]", lines, perl = TRUE)]
    cand <- clean_ocr_name(paste(head(lines, 2L), collapse = " "))
    cand <- str_squish(sub("(?i)\\s+check\\s+o\\.?n\\s*e\\b.*$", "", cand, perl = TRUE))
    if (!is_junk_party_name(cand)) dp_name <- cand
  }

  m_app2 <- str_match(s1, "(?is)State\\s+the\\s+Applicant.?s\\s+legal\\s+name\\s*:?\\s*([^\\n]{3,120})")
  m_app3 <- str_match(s1, "(?is)holds\\s+a\\s+right\\s+of\\s+control\\s*:?\\s*([^\\n]{3,120})")
  app2 <- if (!is.na(m_app2[1, 2])) clean_ocr_name(m_app2[1, 2]) else NA_character_
  app3 <- if (!is.na(m_app3[1, 2])) clean_ocr_name(m_app3[1, 2]) else NA_character_
  if (!is.na(app2) && is_junk_party_name(app2)) app2 <- NA_character_
  if (!is.na(app3) && is_junk_party_name(app3)) app3 <- NA_character_

  filing_role <- case_when(
    !is.na(app2) ~ "owner_gt75_entity",
    !is.na(app3) ~ "controlling_entity",
    grepl("(?i)(?:1\\.\\s*\\[\\s*[xXvV]\\s*\\]\\s*the\\s+Applicant|submitting\\s+this\\s+EDS\\s+is:\\s*the\\s+Applicant)", s1, perl = TRUE) ~ "applicant",
    TRUE ~ "unspecified"
  )

  m_contact <- str_match(s1, "(?i)Name\\s+of\\s+contact\\s+person\\s*:?\\s*([^\\n]{3,90})")
  contact <- if (!is.na(m_contact[1, 2])) clean_ocr_name(m_contact[1, 2]) else NA_character_
  if (!is.na(contact) && (is_junk_party_name(contact) || grepl("(?i)federal\\s+employer|telephone|email", contact, perl = TRUE))) contact <- NA_character_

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

# Linear-time bounded block extractor (avoids regex backtracking across multi-hundred-page PDFs)
extract_bounded_blocks <- function(txt, start_re, stop_re, max_chars = 10000L) {
  starts <- gregexpr(start_re, txt, perl = TRUE)[[1]]
  if (length(starts) == 1L && starts[1] == -1L) return(character())
  lens <- attr(starts, "match.length")
  n_txt <- nchar(txt)
  blocks <- character(length(starts))
  for (k in seq_along(starts)) {
    body_start <- starts[k] + lens[k]
    if (body_start > n_txt) next
    win <- substr(txt, body_start, min(n_txt, body_start + max_chars - 1L))
    stop_pos <- regexpr(stop_re, win, perl = TRUE)[1]
    blocks[k] <- if (!is.na(stop_pos) && stop_pos > 1L) substr(win, 1L, stop_pos - 1L) else win
  }
  blocks[nzchar(blocks)]
}

# --- 4. Section II Beneficial Owners (>7.5%) & Officers / Directors / Managers ---
title_kw_re <- "(?i)\\b(president|vice\\s+president|\\bvp\\b|svp|evp|ceo|cfo|coo|chief\\s+executive|chief\\s+financial|chief\\s+operating|chief\\s+legal|secretary|treasurer|director|board\\s+member|board|chair|chairman|chairperson|trustee|manager|managing\\s+member|member|general\\s+partner|partner|principal|owner|sole\\s+member|authorized|officer|executive\\s+director|founder|controller|counsel|governor|commissioner)\\b"

parse_pct_lines_from_block <- function(block, section_label) {
  lines <- strsplit(block, "\n")[[1]]
  out <- list()
  for (k in seq_along(lines)) {
    ln <- lines[k]
    if (!grepl("[0-9]+\\s*%", ln)) next
    if (grepl("(?i)7\\.5\\s*%|10%\\s+or\\s+more|in\\s+excess\\s+of|threshold|mbe|wbe|affordable|ami\\b|interest\\s+rate|per\\s+annum|net\\s+assets|public\\s+filings|sec\\s+1|arrearage|child\\s+support|50%\\s+completed|square\\s+footage|five\\s+percent", ln, perl = TRUE)) next
    pct <- parse_pct(ln)
    if (is.na(pct)) next

    note_m <- str_extract(ln, "(?i)\\((?:direct|indirect)[^)]*\\)")
    # Handle narrative "100% owned by <Entity>" lines
    m_owned <- str_match(ln, "(?i)[0-9]{1,3}(?:\\.[0-9]+)?\\s*%\\s+owned\\s+by\\s+([^\\n]{3,110})")
    if (!is.na(m_owned[1, 2])) {
      cand_name <- clean_ocr_name(m_owned[1, 2])
      cand_addr <- NA_character_
    } else {
      ln_nopct <- sub("[0-9]{0,3}(?:\\.[0-9]+)?\\s*%.*$", "", ln)
      chunks <- trimws(strsplit(trimws(ln_nopct), "\\s{2,}")[[1]])
      chunks <- chunks[nzchar(chunks)]
      cand_name <- if (length(chunks) >= 1L) clean_ocr_name(chunks[1]) else NA_character_
      cand_addr <- if (length(chunks) >= 2L) clean_ocr_name(paste(chunks[-1], collapse = ", ")) else NA_character_

      # Handle wrapped Name on the preceding line (when address sits on the % line)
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
    }
    if (!is.na(cand_name) && !is_junk_party_name(cand_name)) {
      out[[length(out) + 1L]] <- tibble(
        source_section = section_label,
        owner_name = cand_name,
        owner_title_or_note = note_m,
        owner_address = na_if(cand_addr, ""),
        ownership_pct = pct,
        party_kind = classify_entity_vs_individual(cand_name),
        evidence_snippet = substr(str_squish(ln), 1L, 220L)
      )
    }
  }
  bind_rows(out)
}

parse_owners_from_packet <- function(pkt, dp_name) {
  out <- list()
  see_attached_sched <- FALSE

  # --- A. Inline Section II.B.2 table(s) ---
  # Match "Percentage Interest in the" without requiring "Disclosing Party" on the same line
  # (fixes pre-2017 forms where column 2's street address sits between "in the" and "Disclosing Party").
  b2_blocks <- extract_bounded_blocks(
    pkt,
    "(?i)Percentage\\s+Interest\\s+in\\s+the\\b",
    "(?i)SECTION\\s+III\\b|BUSINESS\\s+RELATIONSHIPS\\s+WITH\\s+CITY|INCOME\\s+OR\\s+COMPENSATION\\s+TO|SECTION\\s+IV\\b",
    max_chars = 5000L
  )
  for (blk in b2_blocks) {
    if (grepl("(?i)see\\s+(?:attached|exhibit|schedule|attachment)", blk, perl = TRUE)) see_attached_sched <- TRUE
    df_b2 <- parse_pct_lines_from_block(blk, "section_ii_b2_table")
    if (nrow(df_b2) > 0L) out[[length(out) + 1L]] <- df_b2
  }

  # --- B. Attached Ownership Schedule / Attachment B / Schedule A pages ---
  pages <- strsplit(pkt, "\f", fixed = TRUE)[[1]]
  non_body_pages <- pages[!vapply(pages, is_rda_body_page, logical(1))]

  sched_pages <- non_body_pages[
    grepl("(?i)(?:schedule|exhibit|attachment)\\s+[a-z0-9]|response\\s+to\\s+(?:eds\\s+)?section\\s+ii|ownership\\s+(?:structure|interest|schedule|chart|attachment)|beneficial\\s+owners|direct\\s+or\\s+indirect\\s+ownership", non_body_pages, perl = TRUE) &
      !grepl("(?i)SECTION\\s+[I1l|][ \\t\\-–—:~.]{1,12}GENERAL\\s+INFORMATION|SECTION\\s+V[ \\t\\-–—:~.]{1,12}CERTIFICATIONS|DISCLOSURE\\s+OF\\s+(?:SUBCONTRACTORS\\s+AND\\s+OTHER\\s+)?(?:RETAINED|RELATED)\\s+PARTIES|LIST\\s+OF\\s+RETAINED\\s+PART|COURT-ORDERED\\s+CHILD\\s+SUPPORT|TIF[- ]FUNDED\\s+IMPROVEMENTS|TIF\\s+ELIGIBLE\\s+COSTS?|PROJECT\\s+BUDGET|ESTIMATED\\s+PROJECT\\s+COSTS?|HARD\\s+COSTS|SOFT\\s+COSTS|DEVELOPER\\s+FEE|ENVIRONMENTAL\\s+REMEDIATION|ARCHITECT[- ]+DESIGN", non_body_pages, perl = TRUE)
  ]
  for (sp in sched_pages) {
    df_sp <- parse_pct_lines_from_block(sp, "attached_ownership_schedule")
    if (nrow(df_sp) > 0L) out[[length(out) + 1L]] <- df_sp
  }

  # --- C. Inline Section II.B.1 Officers, Directors, Managing Members & General Partners ---
  b1_blocks <- extract_bounded_blocks(
    pkt,
    "(?is)each\\s+legal\\s+entity\\s+listed\\s+below\\s+must\\s+submit[^\\n]*\\n[\\s\\S]{0,160}?Name\\s+Title\\s*\\n",
    "(?i)2\\.\\s*Please\\s+provide|2\\.\\s*For\\s+each|Percentage\\s+Interest\\s+in\\s+the|SECTION\\s+III\\b",
    max_chars = 3500L
  )
  for (blk in b1_blocks) {
    b1_lines <- strsplit(blk, "\n")[[1]]
    for (ln in b1_lines) {
      if (!nzchar(trimws(ln)) || grepl("(?i)see\\s+attached|ver\\.?\\s*20|page\\s+[0-9]|note:", ln, perl = TRUE)) next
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

  # --- D. Attached Board of Directors / Officers & Managers Schedules (Nonprofits & LLCs) ---
  off_pages <- non_body_pages[
    grepl("(?i)(?:names\\s+and\\s+titles\\s+of\\s+all\\s+(?:directors|executive\\s+officers)|list\\s+of\\s+(?:officers|directors|board)|all\\s+board\\s+executive\\s+officers|section\\s+ii\\.?b\\.?1\\b|officers\\s*(?:&|and)\\s*directors)", substr(non_body_pages, 1L, 900L), perl = TRUE) &
      !grepl("(?i)SECTION\\s+[I1l|][ \\t\\-–—:~.]{1,12}GENERAL\\s+INFORMATION|SECTION\\s+V[ \\t\\-–—:~.]{1,12}CERTIFICATIONS|DISCLOSURE\\s+OF\\s+(?:SUBCONTRACTORS|RETAINED)|COURT-ORDERED\\s+CHILD\\s+SUPPORT", non_body_pages, perl = TRUE)
  ]
  for (op in off_pages) {
    olines <- strsplit(op, "\n")[[1]]
    for (ln in olines) {
      if (!nzchar(trimws(ln)) || grepl("(?i)see\\s+attached|ver\\.?\\s*20|page\\s+[0-9]|economic\\s+disclosure|board\\s+of\\s+directors|^full\\s+name", ln, perl = TRUE)) next
      chunks <- trimws(strsplit(trimws(ln), "\\s{2,}")[[1]])
      chunks <- chunks[nzchar(chunks)]
      if (length(chunks) >= 2L) {
        c1 <- clean_ocr_name(chunks[1])
        c2 <- clean_ocr_name(chunks[2])
        if (grepl(title_kw_re, c2, perl = TRUE) && !grepl(title_kw_re, c1, perl = TRUE) && !is_junk_party_name(c1) && nchar(c2) <= 90L) {
          c_nm <- c1; c_tl <- c2
        } else if (grepl(title_kw_re, c1, perl = TRUE) && !grepl(title_kw_re, c2, perl = TRUE) && !is_junk_party_name(c2) && nchar(c1) <= 60L) {
          c_nm <- c2; c_tl <- c1
        } else {
          next
        }
        out[[length(out) + 1L]] <- tibble(
          source_section = "attached_officers_schedule",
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

  # --- E. Online EDS Printout Formats (Officers/Directors, Immediate Owners, 1.b.4 Managers) ---
  if (grepl("(?i)Of[ftTi1l]{1,2}cer\\s*[/|M]\\s*Director\\s*:", pkt, perl = TRUE)) {
    p_lines <- strsplit(pkt, "\n")[[1]]
    od_idx <- which(grepl("(?i)Of[ftTi1l]{1,2}cer\\s*[/|M]\\s*Director\\s*:", p_lines, perl = TRUE))
    for (j in od_idx) {
      nm_raw <- sub("(?i)^.*Of[ftTi1l]{1,2}cer\\s*[/|M]\\s*Director\\s*:\\s*", "", p_lines[j], perl = TRUE)
      c_nm <- clean_ocr_name(nm_raw)
      if (is_junk_party_name(c_nm)) next
      look <- p_lines[seq(j + 1L, min(length(p_lines), j + 6L))]
      t_ln <- look[grepl("(?i)Title\\s*:", look, perl = TRUE)][1]
      r_ln <- look[grepl("(?i)Role\\s*:", look, perl = TRUE)][1]
      c_tl <- if (!is.na(t_ln)) clean_ocr_name(sub("(?i)^.*Title\\s*:\\s*", "", t_ln, perl = TRUE)) else ""
      c_rl <- if (!is.na(r_ln)) clean_ocr_name(sub("(?i)^.*Role\\s*:\\s*", "", r_ln, perl = TRUE)) else ""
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

  # Online EDS immediate owners bullet list ("• Mr. Jack Mayher - 100%")
  imm_blocks <- extract_bounded_blocks(
    pkt,
    "(?i)immediate\\s+owner\\(s\\)\\s+of\\s+the\\s+Disclosing\\s+Party\\s+is/are\\s+listed\\s+below:",
    "(?i)Owner\\s+Details|SECTION\\s+III\\b",
    max_chars = 1800L
  )
  for (blk in imm_blocks) {
    df_imm <- parse_pct_lines_from_block(blk, "online_eds_owners")
    if (nrow(df_imm) > 0L) out[[length(out) + 1L]] <- df_imm
  }

  # Online EDS Section II.B.1.b.4 controlling entities/individuals ("Name: ... Title: ...")
  mgr_blocks <- extract_bounded_blocks(
    pkt,
    "(?i)1\\.b\\.[24]\\s+List\\s+all\\s+(?:legal\\s+entities|individuals)\\s+that\\s+function\\s+as",
    "(?i)2\\.\\s+Ownership\\s+Information|SECTION\\s+III\\b",
    max_chars = 3500L
  )
  for (blk in mgr_blocks) {
    mlines <- strsplit(blk, "\n")[[1]]
    nm_idx <- which(grepl("^\\s*Name\\s*:", mlines, ignore.case = TRUE))
    for (j in nm_idx) {
      c_nm <- clean_ocr_name(sub("^\\s*Name\\s*:\\s*", "", mlines[j], ignore.case = TRUE))
      if (is_junk_party_name(c_nm)) next
      look <- mlines[seq(j + 1L, min(length(mlines), j + 4L))]
      t_ln <- look[grepl("^\\s*Title\\s*:", look, ignore.case = TRUE)][1]
      c_tl <- if (!is.na(t_ln)) clean_ocr_name(sub("^\\s*Title\\s*:\\s*", "", t_ln, ignore.case = TRUE)) else NA_character_
      out[[length(out) + 1L]] <- tibble(
        source_section = "online_eds_managers",
        owner_name = c_nm,
        owner_title_or_note = na_if(c_tl, ""),
        owner_address = NA_character_,
        ownership_pct = NA_real_,
        party_kind = classify_entity_vs_individual(c_nm),
        evidence_snippet = substr(str_squish(paste(mlines[j], coalesce(t_ln, ""))), 1L, 220L)
      )
    }
  }

  list(owners = bind_rows(out), see_attached_sched = see_attached_sched)
}

# --- 5. Section IV Retained Parties (Online EDS + Inline Paper + Attached Schedules) ---
role_kw_re <- "(?i)\\b(lobby[a-z]*|government\\s+relations|att(?:o|io|ro|i)?r?n?e?y[a-z]*|attomey[a-z]*|legal\\s+counsel|legal|counsel|law\\s+firm|lawyer|general\\s+contractor|\\bgc\\b|contractor|subcontractor|construction\\s+manag[a-z]*|construction|arch[il1]tect[a-z]*|archtitec[a-z]*|enginee?r[a-z]*|engineenng|environ[a-z]*|consu[l1i]t[a-z]*|accountant|accounting|auditor|cpa|broker|apprais[a-z]*|survey[a-z]*|expedit[a-z]*|advis[a-z]*|title|syndicat[a-z]*|lender|planner|underwrit[a-z]*|market\\s+study|project\\s+manag[a-z]*|owner.?s?\\s+rep[a-z]*|asset\\s+manag[a-z]*|pre-?development|clean-?up|soil\\s+remed[a-z]*)\\b"

# Pure instruction lines that carry zero vendor data (safe to drop as whole lines)
s4_pure_instr_re <- "(?i)undertakes\\s+to\\s+influence|administrative\\s+act|legislative\\s+or|on\\s+behalf\\s+of\\s+any\\s+person|unpaid\\s+basis|defined\\s+in\\s+mcc|as\\s+def[imlt]{1,3}ned\\s+in|chapter\\s+2-156|consult\\s+for\\s+defined|cqnsult\\s+for\\s+defined|must\\s+disclose\\s+the\\s+name|regular\\s+payroll|uncertain\\s+whether\\s+a\\s+disclosure|add\\s+sheets\\s+if\\s+necessary|check\\s+here\\s+if|ver\\.?\\s*20[0-9]{2}|lobbyis[tfil][\"']?\\s+means\\s+any\\s+person|lobbyis[tfil][\"']?\\s+also\\s+means|also\\s+means\\s+any\\s+person|who\\s+for\\s+compensation|affiliated\\s+entit|responsible\\s+official|ineligible\\s+entity|meaning\\s+any\\s+contractor|under.?\\s*com[mr]o?n\\s+cont|underxomraon|during\\s+the\\s+5\\s+years|during\\s+the\\s+five\\s+years|this\\s+eds\\s+is\\s+signed|voluntary\\s+affir|position\\s+of\\s+the\\s+firm|please\\s+see\\s+(?:the\\s+)?(?:schedule|attachment|exhibit)|see\\s+attachment\\s+[a-z0-9]|procurement\\s+services|sewer\\s+charges|parking\\s+tickets|not\\s+presently\\s+debarred|subparagraph|make\\s+the\\s+disclosure|delinquent\\s+in\\s+the\\s+payment|inspector\\s+general|integrity\\s+compliance|for\\s+taxes\\s+or\\s+assessments|virtue\\s+of\\s+legal\\s+process|full-?time\\s+employees|had\\s+approximately|each\\s+legal\\s+(?:en|ci)|certified\\s+payroll|prevailing\\s+wage|disqualification\\s+of|prior\\s+written\\s+approval"

# Column-header tails that often sit horizontally beside the FIRST data row on paper EDS forms;
# strip these IN-PLACE rather than deleting the entire row!
strip_col_header_tails <- function(lines) {
  s <- lines
  s <- gsub("(?i)(?:[\"“']?hourly\\s+ra[tl]e[\"”']?\\s+or\\s+[\"“']?[tl]\\.?b\\.?d\\.?[\"”']?\\s*(?:is\\s+)?)?(?:not|nol)\\s+an\\s+accep[tl]able\\s+res[a-z]*[.,]?", " ", s, perl = TRUE)
  s <- gsub("(?i)[\"“']?hourly\\s+ra[tl]e[\"”']?\\s+or\\s+[\"“']?[tl]\\.?b\\.?d\\.?[\"”']?\\s*(?:is\\b)?", " ", s, perl = TRUE)
  s <- gsub("(?i)\\(?subcon[tl]r[ae]c[tl]or,?\\s*a[tl]{1,2}[eo]rney[^\\n]{0,25}", " ", s, perl = TRUE)
  s <- gsub("(?i)\\blobbyist,?\\s*e[tl]c\\.?\\)?", " ", s, perl = TRUE)
  s <- gsub("(?i)paid\\s+or\\s+es[tl]ima[tl]ed\\.?\\)?\\s*NOTE:?", " ", s, perl = TRUE)
  s <- gsub("(?i)accep[tl]able\\s+res[a-z]*[.,]?", " ", s, perl = TRUE)
  s
}

# Known firm-name continuation tokens that commonly wrap onto line 2 in narrow Column 1 cells
name_wrap_suffix_re <- "(?i)^(?:thomsen|thome|p\\.?c\\.?|l\\.?l\\.?p\\.?|l\\.?l\\.?c\\.?|inc\\.?|ltd\\.?|corp\\.?|company|co\\.?|architects?|architecture|planners?|associates?|consultants?|consulting|construction|builders?|group|partners?|partnership|services?|laboratories?|engineers?|engineering|safety\\s*(?:&|and)\\s*training|management|advisors?|strategies|trust|bank|n\\.?a\\.?|law\\s+group|pllc|us\\s+llp|housing\\s+trust|real\\s+estate|development|solutions|studio|studios|&\\s+[a-z]+)"

parse_online_eds_retained <- function(pkt) {
  out <- list()
  blocks <- extract_bounded_blocks(
    pkt,
    "(?i)List\\s+below\\s+the\\s+names\\s+of\\s+all\\s+(?:legal\\s+entities|persons)\\s+which\\s+are\\s+retained\\s+parties\\.?",
    "(?i)3\\.\\s+Has\\s+the\\s+Disclosing\\s+Party|SECTION\\s+V\\b|COURT-ORDERED\\s+CHILD\\s+SUPPORT",
    max_chars = 8000L
  )
  if (length(blocks) == 0L) return(tibble())

  for (blk in blocks) {
    lines <- strsplit(blk, "\n")[[1]]
    nm_idx <- which(grepl("^\\s*Name\\s*:", lines, ignore.case = TRUE))
    if (length(nm_idx) == 0L) next
    ends <- c(nm_idx[-1] - 1L, length(lines))
    for (k in seq_along(nm_idx)) {
      seg <- lines[nm_idx[k]:ends[k]]
      p_name <- clean_ocr_name(sub("^\\s*Name\\s*:\\s*", "", seg[1], ignore.case = TRUE))
      if (is_junk_party_name(p_name)) next
      rel_ln <- seg[grepl("^\\s*Relationship\\s*:", seg, ignore.case = TRUE)][1]
      role_raw <- if (!is.na(rel_ln)) str_squish(sub("^\\s*Relationship\\s*:\\s*", "", rel_ln, ignore.case = TRUE)) else NA_character_
      fee_ln <- seg[grepl("^\\s*Fees\\b", seg, ignore.case = TRUE)][1]
      fee_val <- NA_real_
      if (!is.na(fee_ln)) {
        fee_txt <- sub("^\\s*Fees\\s*:?\\s*", "", fee_ln, ignore.case = TRUE)
        fee_val <- parse_fee(fee_txt, allow_plain_commas = TRUE)
        if (is.na(fee_val)) {
          m_int <- str_match(fee_txt, "\\b([0-9]{3,9}(?:\\.[0-9]{1,2})?)\\b")
          if (!is.na(m_int[1, 2])) fee_val <- suppressWarnings(as.numeric(m_int[1, 2]))
        }
      }
      ep_ln <- seg[grepl("^\\s*Estimated/Paid\\s*:", seg, ignore.case = TRUE)][1]
      fee_tp <- case_when(
        !is.na(ep_ln) && grepl("paid", ep_ln, ignore.case = TRUE) ~ "paid",
        !is.na(ep_ln) && grepl("est", ep_ln, ignore.case = TRUE) ~ "estimated",
        !is.na(fee_val) ~ "unspecified",
        TRUE ~ NA_character_
      )
      out[[length(out) + 1L]] <- tibble(
        source_section = "online_eds_retained",
        party_name = p_name,
        role_raw = coalesce(na_if(role_raw, ""), "unspecified"),
        role_category = classify_retained_role(role_raw, p_name),
        fee_amount = fee_val,
        fee_type = fee_tp,
        evidence_snippet = substr(str_squish(paste(seg, collapse = " ")), 1L, 240L)
      )
    }
  }
  bind_rows(out)
}

parse_retained_table_block <- function(block, source_label, allow_plain_commas = FALSE) {
  lines <- strsplit(block, "\n")[[1]]
  # Detect Category-first schedule layout ("Category | Subcontractor | Address | Amount", e.g. O2024-0010980/10991)
  hdr_top <- paste(head(lines, 18L), collapse = " ")
  category_first <- grepl("(?i)\\b(?:category|catezory|discipline|trade)\\b.{0,55}\\b(?:subcont[a-z]*|subeont[a-z]*|vendor|firm|contractor|name|company)\\b", hdr_top, perl = TRUE)

  # Locate the column header line (skipping the first line of the column headers, then stripping wrapped tails)
  hdr_idx <- which(grepl("(?i)(?:Name\\s*\\(\\s*indica[tl]e\\s+whe[tl]her|Relationship\\s+to\\s+Disclosing|Fees?\\s*\\(\\s*indica[tl]e|NAME\\s*\\*?\\s+ADDRESS\\s+(?:REALTION|RELATION|BEALTION)|(?:Category|Catezory)\\s+.*(?:Subcont|Subeont)|Name\\s+(?:Status\\s+)?(?:Business|Buisness)\\s+Address\\s+Relation|Name\\s+Retained\\s+or\\s+Business\\s+Address)", lines, perl = TRUE))
  if (length(hdr_idx) > 0L) {
    last_hdr <- max(hdr_idx)
    if (last_hdr < length(lines)) {
      lines <- lines[(last_hdr + 1L):length(lines)]
    } else {
      return(tibble())
    }
  }

  # Remove whole pure-instruction lines, then strip wrapped Column 4 header tails in-place!
  lines <- lines[!grepl(s4_pure_instr_re, lines, perl = TRUE)]
  lines <- strip_col_header_tails(lines)
  # Drop lines that became pure column-header remnants ("retained or anticipated", "Address", "to be retained)")
  lines <- lines[!grepl("(?i)^\\s*(?:re[lt]a[imn]{1,2}[ec]d\\s+or\\s+an[tl]icipa[tl]ed|(?:to|io|te|lo)?\\s*(?:be|he)\\s+re[lti][a-z']{2,7}\\)?|business\\s+address|address|relationship\\s+to|disclosing\\s+party|fees?\\s*(?:paid|unpaid|estimated)?|total\\s+fee|\\(indicate\\s+whether.*|estimated\\s+amount)\\s*$", lines, perl = TRUE)]

  out <- list()
  cur_lines <- character()
  role_prefix_re <- "(?i)^(?:legal|attorney|attorneys|architecture|architect|construction|general\\s+contractor|surveys?|environmental|market\\s+study|accounting|accountant|relocation|consulting|consultant|engineering|engineer|appraisal|appraiser|lobbyist|title|broker)$"

  flush_entry <- function(entry_lines) {
    if (length(entry_lines) == 0L) return(NULL)
    joined <- paste(entry_lines, collapse = "\n")
    sq <- str_squish(joined)
    if (nchar(sq) < 6L || grepl(s4_pure_instr_re, sq, perl = TRUE)) return(NULL)

    role_m <- str_extract(sq, role_kw_re)
    fee_val <- parse_fee(sq, allow_plain_commas = allow_plain_commas)
    # Require either a recognized role keyword, a dollar/table fee, or a known law/consulting/GC firm pattern
    if (is.na(role_m) && is.na(fee_val) && !grepl("(?i)\\b(?:llp|p\\.?c\\.?|architects?|builders?|construction|consulting|advisors?)\\b|applegate|dla\\s+piper|neal\\s*(?:&|and)\\s*leroy|laube|friedman", sq, perl = TRUE)) {
      return(NULL)
    }

    fee_tp <- case_when(
      grepl("pro\\s*bono", sq, ignore.case = TRUE) ~ "pro_bono",
      grepl("est\\.?|estimat", sq, ignore.case = TRUE) ~ "estimated",
      grepl("\\bpaid\\b", sq, ignore.case = TRUE) ~ "paid",
      !is.na(fee_val) ~ "unspecified",
      TRUE ~ NA_character_
    )

    first_ln <- entry_lines[1]
    raw_chunks <- trimws(strsplit(trimws(gsub("[\\[\\]|_]{2,}", "   ", first_ln)), "\\s{2,}")[[1]])
    raw_chunks <- raw_chunks[nzchar(raw_chunks)]
    # Auto-detect role-first rows ("Legal   Applegate & Thorne-Thomsen", "Attorney   Applegate &", "Architect   LBBA")
    is_role_first_row <- category_first || (length(raw_chunks) >= 2L && grepl(role_prefix_re, clean_ocr_name(raw_chunks[1]), perl = TRUE))

    if (is_role_first_row) {
      if (length(raw_chunks) >= 2L) {
        if (is.na(role_m)) role_m <- clean_ocr_name(raw_chunks[1])
        p_name <- clean_ocr_name(raw_chunks[2])
      } else {
        return(NULL)
      }
    } else if (grepl(";\\s*(?:[0-9]|Chicago|Attorney|Architect|Consultant|Contractor|Retained|\\$)", first_ln, ignore.case = TRUE, perl = TRUE)) {
      # Semicolon-delimited row ("MAP Strategies; 181 W. Madison; Code Consultant; $4,230")
      p_name <- clean_ocr_name(sub(";.*$", "", first_ln))
    } else if (grepl("\\s*/\\s*(?:[0-9]{2,5}|Attorney|Architect|Consultant|Contractor|\\$)", first_ln, ignore.case = TRUE, perl = TRUE)) {
      # Slash-delimited row ("Nixon Peabody, LLP / 799 9th Street NW ... / Attorney / $100,000")
      p_name <- clean_ocr_name(sub("\\s*/\\s*.*$", "", first_ln))
    } else if (grepl("(?:,|\\s-\\s|-)\\s*(?:retained|anticipated|[0-9]{1,5}\\s+(?:[NSEW]\\.?|North|South|East|West)\\s+)", first_ln, ignore.case = TRUE, perl = TRUE) &&
               !grepl("^\\s*(?:retained|anticipated)\\s*:", first_ln, ignore.case = TRUE, perl = TRUE)) {
      # Comma/dash-delimited inline row ("DLA Piper LLP (US)- retained- 444 W. Lake...")
      p_name <- clean_ocr_name(sub("(?:,|\\s-\\s|-)\\s*(?:retained|anticipated|[0-9]{1,5}\\s+(?:[NSEW]\\.?|North|South|East|West)\\s+).*$", "", first_ln, ignore.case = TRUE, perl = TRUE))
    } else if (grepl("^\\s*[A-Za-z][^:]{2,65}:\\s+(?:[0-9]{1,5}\\s+|General\\s+Contractor|Remediation|Owners?\\s+Rep|Site\\s+Testing|Attorney|Architect|Consultant|Engineer|Contractor|Subcontractor)", first_ln, ignore.case = TRUE, perl = TRUE)) {
      # Colon-delimited row ("Applegate & Thorne-Thomsen, P.C.:   626 W. Jackson Blvd." or "COVE REMEDIATION: Remediation Contractor")
      p_name <- clean_ocr_name(sub(":.*$", "", first_ln))
    } else {
      # Standard space-aligned columns ("Name   Address   Relationship   Fees")
      first_clean <- sub("^\\s*(?:re[lt]a[imn]{1,2}[ec]d|anticipated)\\s*[:;-]\\s*", "", first_ln, ignore.case = TRUE, perl = TRUE)
      chunks <- trimws(strsplit(trimws(first_clean), "\\s{2,}")[[1]])
      chunks <- chunks[nzchar(chunks)]
      p_name <- if (length(chunks) >= 1L) clean_ocr_name(chunks[1]) else NA_character_
      p_name <- str_squish(sub("(?i)\\s+(?:retained|anticipated|estimated|paid|\\$[0-9].*)$", "", p_name, perl = TRUE))
    }

    # Merge wrapped Column-1 firm name on line 2 (e.g. "Applegate & Thorne-" + "Thomsen", "Flood Testing" + "Laboratories, Inc.")
    if (length(entry_lines) >= 2L && !is.na(p_name) && !is_role_first_row) {
      ln2_lead <- nchar(sub("^(\\s*).*$", "\\1", entry_lines[2]))
      if (ln2_lead <= 8L) {
        c2_vec <- trimws(strsplit(trimws(entry_lines[2]), "\\s{2,}")[[1]])
        c2_vec <- c2_vec[nzchar(c2_vec)]
        if (length(c2_vec) >= 1L) {
          c2 <- clean_ocr_name(c2_vec[1])
          ends_incomplete <- grepl("(?i)(?:[-–—&,]\\s*|\\b(?:and|of|for|the))$", p_name, perl = TRUE)
          starts_suffix <- grepl(name_wrap_suffix_re, c2, perl = TRUE)
          if (nzchar(c2) && !grepl("(?i)^(?:retained|anticipated|estimated|paid|pro\\s*bono|chicago|illinois|suite|ste\\.?|floor|[0-9])", c2, perl = TRUE) &&
              (ends_incomplete || starts_suffix)) {
            joiner <- if (grepl("-$", p_name)) "" else " "
            p_name <- clean_ocr_name(paste0(p_name, joiner, c2))
          }
        }
      }
    }

    if (is.na(p_name) || is_junk_party_name(p_name)) return(NULL)
    if (grepl("(?i)^(?:attorney|attorneys|lobbyist|consultant|architect|contractor|general\\s+contractor|subcontractor|accountant|engineer|legal|counsel|broker|other|none|pro\\s*bono|estimated|paid)$", p_name, perl = TRUE)) return(NULL)

    tibble(
      source_section = source_label,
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
      if (length(cur_lines) > 0L) {
        cur_blob <- paste(cur_lines, collapse = " ")
        if (grepl(role_kw_re, cur_blob, perl = TRUE) || !is.na(parse_fee(cur_blob, allow_plain_commas = allow_plain_commas)) || grepl("pro\\s*bono", cur_blob, ignore.case = TRUE)) {
          res <- flush_entry(cur_lines)
          if (!is.null(res)) out[[length(out) + 1L]] <- res
          cur_lines <- character()
        }
      }
      next
    }
    if (grepl("(?i)^\\(Add\\s+sheets|^Check\\s+here\\s+if|^Ver\\.?\\s*20|^Page\\s+[0-9]|^Total\\b|^Subtotal\\b", tr, perl = TRUE)) {
      if (length(cur_lines) > 0L) {
        res <- flush_entry(cur_lines)
        if (!is.null(res)) out[[length(out) + 1L]] <- res
        cur_lines <- character()
      }
      next
    }

    lead_spaces <- nchar(sub("^(\\s*).*$", "\\1", ln))
    first_chunk <- trimws(strsplit(tr, "\\s{2,}")[[1]][1])
    line_has_addr <- grepl("[0-9]{1,5}\\s+(?:[NSEW]\\.?|North|South|East|West)\\s+[A-Za-z]", tr, ignore.case = TRUE, perl = TRUE)
    line_has_own_signal <- line_has_addr || grepl(role_kw_re, tr, perl = TRUE) || !is.na(parse_fee(tr, allow_plain_commas = allow_plain_commas))

    is_continuation_word <- grepl(
      "(?i)^(?:\\(?re[lt]a[imn]{1,2}[ec]d'?\\)?|\\(?anticipated\\)?|to\\s+be\\s+retained|estimated|est\\.?|paid|pro\\s*bono|no\\s+portion|suite|ste\\.?|floor|fl\\.?|chicago|illinois|evanston|skokie|oak\\s+park|northbrook|lombard|itasca|washington|new\\s+york|columbus|san\\s+francisco|los\\s+angeles|bensenville|riverdale|\\$|\\(?[0-9]{3}\\)?|[0-9]{1,5}\\s+(?:[nsew]\\.?|north|south|east|west)\\s+)",
      first_chunk, perl = TRUE
    ) || (!line_has_own_signal && grepl(name_wrap_suffix_re, first_chunk, perl = TRUE))

    prev_incomplete <- length(cur_lines) > 0L && !line_has_own_signal &&
      grepl("(?i)(?:[-–—&,]\\s*|\\b(?:and|of))$", trimws(strsplit(trimws(tail(cur_lines, 1L)), "\\s{2,}")[[1]][1]), perl = TRUE)

    cur_blob <- paste(cur_lines, collapse = " ")
    cur_has_signal <- grepl(role_kw_re, cur_blob, perl = TRUE) || !is.na(parse_fee(cur_blob, allow_plain_commas = allow_plain_commas)) || grepl("pro\\s*bono", cur_blob, ignore.case = TRUE) || length(cur_lines) >= 4L

    # Always start a new entry when a left-aligned line carries its own firm+address/role/fee signal
    # (prevents stray wrap fragments like "ANALYSIS, INC." or "(Retained)" from swallowing the next firm).
    starts_new <- (lead_spaces <= 8L) && !is_continuation_word && !prev_incomplete &&
      nchar(first_chunk) >= 3L && length(cur_lines) > 0L && (cur_has_signal || line_has_own_signal)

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

parse_retained_from_packet <- function(pkt) {
  out <- list()

  # --- Pass A: Online EDS key-value Retained Parties blocks ---
  df_on <- parse_online_eds_retained(pkt)
  if (nrow(df_on) > 0L) out[[length(out) + 1L]] <- df_on

  # --- Pass B: ALL Inline Paper Section IV blocks (spans page breaks from p.4 -> p.5!) ---
  # Extract from BOTH (B1) line-start Section IV / Disclosure headers AND (B2) direct Page-5 table headers
  # ("Name (indicate whether ... Relationship to Disclosing Party"), so an OCR typo on Page 4 never drops Page 5.
  s4_stop_re <- "(?i)SECTION\\s+[VUY][ \\t\\-–—:~.]{1,12}CERTIFICATIONS|SECTION\\s+V\\b|COURT-ORDERED\\s+CHILD\\s+SUPPORT|UNDER\\s+MCC\\s+SECTION\\s+2-92-415|FURTHER\\s+CERTIFICATIONS|NOT\\s+PRESENTLY\\s+DEBARRED|CERTIFICATION\\s+REGARDING\\s+LOBBYING|NEITHER\\s+THE\\s+DISCLOSING\\s+PARTY,\\s+NOR\\s+ANY\\s+CONTRACTOR|CHECK\\s+HERE\\s+IF\\s+THE\\s+DISCLOSING\\s+PARTY\\s+HAS\\s+NOT\\s+RETAINED"
  # Include \f in leading whitespace class because Page 4/5 tables commonly start right after a form-feed.
  s4_blocks_hdr <- extract_bounded_blocks(
    pkt,
    "(?im)^[ \\t\\f]*(?:(?:Attachment|Exhibit|Schedule)\\s+[A-Z0-9IV]+[ \\t]*[:.-][ \\t]*|(?:EDS\\s+)?SECTION\\s+IV[ \\t\\-–—:~.\\n]{1,15})?DISCLOSURE\\s+OF\\s*(?:SUBCONTRACTORS\\s+AND\\s+OTHER\\s+)?(?:RETAINED|RELATED)\\s+PARTIES\\b",
    s4_stop_re,
    max_chars = 12000L
  )
  s4_blocks_tbl <- extract_bounded_blocks(
    pkt,
    "(?im)^[ \\t\\f]*Name[ .]*\\(\\s*indica[tl]e\\s+whe[tl]her[^\\n]{0,160}",
    s4_stop_re,
    max_chars = 8000L
  )
  for (blk in c(s4_blocks_hdr, s4_blocks_tbl)) {
    if (grepl("(?i)1\\.\\s+Has\\s+the\\s+Disclosing\\s+Party\\s+retained", blk, perl = TRUE)) next
    df_b <- parse_retained_table_block(blk, "section_iv_inline", allow_plain_commas = FALSE)
    if (nrow(df_b) > 0L) out[[length(out) + 1L]] <- df_b
  }

  # --- Pass C: Attached Retained Parties / Subcontractor / Counsel / Schedule IV pages ---
  pages <- strsplit(pkt, "\f", fixed = TRUE)[[1]]
  for (pg in pages) {
    if (is_rda_body_page(pg)) next
    if (grepl("(?i)SECTION\\s+[I1l|][ \\t\\-–—:~.]{1,12}GENERAL\\s+INFORMATION|SECTION\\s+V[ \\t\\-–—:~.]{1,12}CERTIFICATIONS|COURT-ORDERED\\s+CHILD\\s+SUPPORT|NOT\\s+PRESENTLY\\s+DEBARRED|PERCENTAGE\\s+INTEREST\\s+IN\\s+THE|OWNERSHIP\\s+ATTACHMENT|FAMILIAL\\s+RELATIONSHIPS\\s+WITH\\s+ELECTED|BUILDING\\s+CODE\\s+SCOFFLAW", pg, perl = TRUE)) next
    if (grepl("(?i)The\\s+Disclosing\\s+Party\\s+must\\s+disclose\\s+the\\s+name", pg, perl = TRUE)) next

    top_txt <- substr(pg, 1L, 950L)
    has_sched_title <- grepl(
      "(?i)(?:list\\s+of\\s+retained\\s+part|retained\\s+part(?:y|ies)|other\\s+related\\s+parties|entities\\s+retained\\s+by\\s+applicant|subcontractor\\s+list|counsel\\s+listing|schedule\\s+iv\\b|section\\s+iv\\b|se[a-z]{2}on\\s*iv\\b|lobbyist\\s+and\\s+consultant|supplement\\s+info.*section\\s+iv|all\\s+contract\\s+accounts\\s+are\\s+estimated)",
      top_txt, perl = TRUE
    )
    has_table_cols <- grepl("(?i)(?:Name|Subcont|Subeont|Category|Catezory|Exhibit\\s+[AB]|Disclosing\\s+Party)", top_txt, perl = TRUE) &&
      grepl("(?i)(?:Address|Financial\\s+Place|Wacker|LaSalle|Jackson|Monroe|Clark|Dearborn)", top_txt, perl = TRUE) &&
      grepl("(?i)(?:Relation|Realtion|Bealtion|Role|Category|Catezory|Scope|Attorney|Architect|Contractor)", top_txt, perl = TRUE) &&
      grepl("(?i)(?:Fees?|Amount|Cost|Compensation|Paid|Estimated|\\$[0-9])", top_txt, perl = TRUE)

    if (has_sched_title || has_table_cols) {
      df_pg <- parse_retained_table_block(pg, "section_iv_attached_schedule", allow_plain_commas = TRUE)
      if (nrow(df_pg) > 0L) out[[length(out) + 1L]] <- df_pg
    }
  }

  bind_rows(out)
}

# --- 6. Main Loop: Parse Every EDS PDF Packet-by-Packet ---
filings_list <- list()
owners_list <- list()
retained_list <- list()

for (i in seq_len(nrow(eds_docs_dedup))) {
  doc <- eds_docs_dedup[i, ]
  norm_txt <- normalize_eds_ocr(doc$text_layout)
  pkts <- split_eds_packets(norm_txt)

  for (p_idx in seq_along(pkts)) {
    pkt <- pkts[[p_idx]]
    s1 <- parse_section_i(pkt)
    own_res <- parse_owners_from_packet(pkt, s1$disclosing_party_name)
    ret_df <- parse_retained_from_packet(pkt)

    own_df <- own_res$owners
    n_own_pct <- if (nrow(own_df) > 0L) sum(!is.na(own_df$ownership_pct)) else 0L
    n_off <- if (nrow(own_df) > 0L) sum(own_df$source_section %in% c("section_ii_b1_officers", "attached_officers_schedule", "online_eds_officers", "online_eds_managers")) else 0L
    n_ret <- nrow(ret_df)

    # Skip phantom/empty splits with neither a disclosing party name nor any owners/officers/retained parties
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

rda_meta <- rda_parsed |>
  left_join(select(matters, matter_id, passed_flag), by = "matter_id", relationship = "one-to-one")

rda_eds_filings <- bind_rows(filings_list) |>
  left_join(rda_meta, by = "matter_id", relationship = "many-to-one") |>
  distinct(filing_id, .keep_all = TRUE) |>
  arrange(file_year, record_number, eds_packet_index)

rda_eds_owners <- bind_rows(owners_list) |>
  mutate(owner_norm = gsub("[^a-z0-9]+", " ", tolower(owner_name)) |> str_squish()) |>
  distinct(matter_id, filing_id, source_section, owner_norm, ownership_pct, .keep_all = TRUE) |>
  group_by(matter_id) |>
  mutate(owner_row_id = paste0(matter_id, "::O", row_number())) |>
  ungroup() |>
  left_join(select(rda_meta, matter_id, passed_flag, is_rda_amendment, developer_entity, tif_district_name), by = "matter_id", relationship = "many-to-one") |>
  select(
    owner_row_id, matter_id, record_number, file_year, passed_flag, is_rda_amendment,
    source_role, filing_id, developer_entity, tif_district_name, disclosing_party_name,
    source_section, owner_name, owner_norm, party_kind, ownership_pct,
    owner_title_or_note, owner_address, evidence_snippet
  ) |>
  arrange(file_year, record_number, owner_row_id)

rda_eds_retained <- bind_rows(retained_list) |>
  mutate(party_norm = gsub("[^a-z0-9]+", " ", tolower(party_name)) |> str_squish()) |>
  # Prefer rows with an explicit fee & cleaner source when both inline and attached pass see the same firm in a filing
  arrange(filing_id, party_norm, role_category, desc(!is.na(fee_amount)), desc(coalesce(fee_amount, -1))) |>
  distinct(matter_id, filing_id, party_norm, role_category, .keep_all = TRUE) |>
  group_by(matter_id) |>
  mutate(retained_row_id = paste0(matter_id, "::R", row_number())) |>
  ungroup() |>
  left_join(select(rda_meta, matter_id, passed_flag, is_rda_amendment, developer_entity, tif_district_name), by = "matter_id", relationship = "many-to-one") |>
  select(
    retained_row_id, matter_id, record_number, file_year, passed_flag, is_rda_amendment,
    source_role, filing_id, developer_entity, tif_district_name, disclosing_party_name, source_section,
    party_name, party_norm, role_raw, role_category, fee_amount, fee_type, evidence_snippet
  ) |>
  arrange(file_year, record_number, retained_row_id)

# --- 7. Extract General Contractor from RDA Section 2 Definitions & Unify with EDS Section IV ---
extract_rda_sec2_gc <- function(txt) {
  if (is.na(txt) || !nzchar(txt)) return(list(gc = NA_character_, snip = NA_character_))
  m <- str_match(
    str_squish(txt),
    "[\"“]General\\s+Contractor[\"”]\\s+shall\\s+mean\\s+(?:\\([a1]\\)\\s+)?([^.;]{3,140})"
  )
  if (is.na(m[1, 2])) return(list(gc = NA_character_, snip = NA_character_))
  raw_snip <- m[1, 1]
  cand <- m[1, 2]
  cand <- sub(",?\\s+(?:an?\\s+(?:Illinois|Delaware|Indiana|Wisconsin|Michigan|Missouri|Texas|foreign|domestic)|which\\s+(?:was|is|will)|selected\\s+by|hired\\s+by|or\\s+such\\s+other|or\\s+another|or\\s+any\\s+other).*$", "", cand, ignore.case = TRUE)
  cand <- clean_ocr_name(cand)
  if (is.na(cand) || nchar(cand) < 4L ||
    grepl("(?i)^(?:the\\s+)?(?:genera[l!1]\\s+contractor|contractor|person|entity|firm|company|one\\s+or\\s+more|such\\s+|any\\s+|to\\s+be|tbd|blank|undetermined|initially|section\\s+[0-9]|a\\s+\\[?state\\]?|state\\s+entity)", cand, perl = TRUE)) {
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
  select(matter_id, record_number, file_year, passed_flag, is_rda_amendment, developer_entity, tif_district_name,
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

# --- 8. Coverage & Quality Audit Table ---
n_total_rdas <- nrow(rda_parsed)
n_orig_rdas <- sum(!rda_parsed$is_rda_amendment)
mids_with_eds <- unique(eds_docs_dedup$matter_id)
mids_with_owners_pct <- unique(rda_eds_owners$matter_id[!is.na(rda_eds_owners$ownership_pct)])
mids_with_any_owner_or_off <- unique(rda_eds_owners$matter_id)
mids_with_indiv_owner <- unique(rda_eds_owners$matter_id[rda_eds_owners$party_kind == "individual"])
mids_with_retained <- unique(rda_eds_retained$matter_id)
mids_with_lobbyist <- unique(rda_eds_retained$matter_id[rda_eds_retained$role_category == "lobbyist"])
mids_with_attorney <- unique(rda_eds_retained$matter_id[rda_eds_retained$role_category == "attorney"])
mids_with_consultant <- unique(rda_eds_retained$matter_id[rda_eds_retained$role_category == "consultant_tif"])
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
  "rdas_with_pct_beneficial_owners", length(mids_with_owners_pct), length(mids_with_eds), round(length(mids_with_owners_pct) / length(mids_with_eds), 4), "RDAs with >=1 numeric % beneficial owner parsed from Section II.B.2, Schedule A, or Online EDS",
  "rdas_with_any_owner_or_officer", length(mids_with_any_owner_or_off), length(mids_with_eds), round(length(mids_with_any_owner_or_off) / length(mids_with_eds), 4), "RDAs with >=1 beneficial owner or Section II.B.1 / Board officer or manager",
  "rdas_with_named_human_owner_or_officer", length(mids_with_indiv_owner), length(mids_with_eds), round(length(mids_with_indiv_owner) / length(mids_with_eds), 4), "RDAs piercing the LLC to at least one named human individual",
  "total_owner_and_officer_rows", nrow(rda_eds_owners), NA_integer_, NA_real_, "Total beneficial owner (>7.5% / Schedule A) + officer/director/manager rows",
  "rdas_with_section_iv_retained_parties", length(mids_with_retained), length(mids_with_eds), round(length(mids_with_retained) / length(mids_with_eds), 4), "RDAs with >=1 Section IV Retained Party parsed (inline, attached schedule, or Online EDS)",
  "rdas_with_disclosed_lobbyist", length(mids_with_lobbyist), length(mids_with_eds), round(length(mids_with_lobbyist) / length(mids_with_eds), 4), "RDAs disclosing >=1 registered lobbyist in Section IV",
  "rdas_with_disclosed_attorney", length(mids_with_attorney), length(mids_with_eds), round(length(mids_with_attorney) / length(mids_with_eds), 4), "RDAs disclosing >=1 attorney/law firm in Section IV",
  "rdas_with_disclosed_consultant", length(mids_with_consultant), length(mids_with_eds), round(length(mids_with_consultant) / length(mids_with_eds), 4), "RDAs disclosing >=1 TIF/development/zoning consultant or expediter in Section IV",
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
