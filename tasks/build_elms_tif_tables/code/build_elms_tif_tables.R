# setwd("tasks/build_elms_tif_tables/code")
# Builds the first two Phase 1 eLMS Parquet tables from raw /matter/{id} JSONL records:
#   1. ../output/elms_tif_matters.parquet (1 row per TIF-relevant matter_id)
#   2. ../output/elms_tif_actions.parquet (long legislative action timeline per matter_id)
# Plus ../output/elms_tif_excluded_audit.csv recording non-TIF items filtered out of the
# broad IGA / Redevelopment / Amended-and-Restated harvest after checking controlling PDFs.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

details_raw <- lapply(readLines("../input/elms_tif_details.jsonl", warn = FALSE), jsonlite::fromJSON, simplifyVector = FALSE)
pdf_manifest <- read_csv("../input/elms_tif_pdf_manifest.csv", show_col_types = FALSE) |>
  mutate(pdf_path = if_else(!is.na(local_file), file.path("../input/elms_tif_pdfs", basename(local_file)), NA_character_))
alderman_terms <- read_csv(
  "../input/chicago_alderman_terms.csv",
  col_types = cols(ward = col_integer(), alderman = col_character(), start_date = col_date(), end_date = col_date())
)

parse_iso_date <- function(x) {
  if (is.null(x) || length(x) == 0L || is.na(x) || !nzchar(trimws(as.character(x)))) return(as.Date(NA))
  d <- suppressWarnings(as.Date(substr(as.character(x), 1L, 10L)))
  # eLMS occasionally stores 1900-01-01 or 0001-01-01 as a missing-date sentinel on action rows.
  if (is.na(d) || d < as.Date("2000-01-01")) return(as.Date(NA))
  d
}

chr_or_na <- function(x) {
  if (is.null(x) || length(x) == 0L) return(NA_character_)
  val <- trimws(as.character(x)[1])
  if (!nzchar(val)) NA_character_ else val
}

# --- 1. Unpack matter-level metadata, sponsors, and attachment signals ---
matters_list <- vector("list", length(details_raw))
actions_list <- vector("list", length(details_raw))

for (i in seq_along(details_raw)) {
  m <- details_raw[[i]]
  mid <- chr_or_na(m$matterId)
  rec <- chr_or_na(m$recordNumber)
  intro_dt <- parse_iso_date(m$introductionDate)
  final_dt <- parse_iso_date(m$finalActionDate)

  # Sponsors & ward sponsors
  sps <- m$sponsors %||% list()
  sp_names <- character()
  sp_wards <- integer()
  for (s in sps) {
    nm <- chr_or_na(s$sponsorName)
    off <- chr_or_na(s$office)
    if (!is.na(nm)) sp_names <- c(sp_names, nm)
    if (!is.na(off) && grepl("^[0-9]{1,2}$", off)) {
      w <- as.integer(off)
      if (!is.na(w) && w >= 1L && w <= 50L) sp_wards <- c(sp_wards, w)
    }
  }
  sp_names <- unique(sp_names)
  sp_wards <- sort(unique(sp_wards))

  # Attachments summary & substitute-attachment flag
  atts <- m$attachments %||% list()
  leg_files <- character()
  has_sub_att <- FALSE
  for (a in atts) {
    if (identical(a$attachmentType, "Legislation")) {
      fn <- chr_or_na(a$fileName)
      if (!is.na(fn)) {
        leg_files <- c(leg_files, fn)
        if (grepl("^s[o0][0-9]|substitute", tolower(fn))) has_sub_att <- TRUE
      }
    }
  }

  # Actions
  acts <- m$actions %||% list()
  has_sub_act <- FALSE
  if (length(acts) > 0L) {
    act_tbl <- bind_rows(lapply(seq_along(acts), function(k) {
      a <- acts[[k]]
      aname <- chr_or_na(a$actionName)
      if (!is.na(aname) && grepl("substitute", aname, ignore.case = TRUE)) has_sub_act <<- TRUE
      tibble(
        matter_id = mid,
        record_number = rec,
        raw_index = k,
        sort_order = suppressWarnings(as.integer(a$sort %||% NA_integer_)),
        action_date = parse_iso_date(a$actionDate),
        action_name = aname,
        action_by_name = chr_or_na(a$actionByName),
        action_text = chr_or_na(a$actionText),
        journal_page = chr_or_na(a$journalPage),
        history_id = chr_or_na(a$historyId)
      )
    })) |>
      arrange(action_date, sort_order, raw_index) |>
      mutate(
        action_seq = row_number(),
        days_since_intro = as.integer(action_date - intro_dt),
        days_since_prev_action = as.integer(action_date - lag(action_date))
      ) |>
      select(-raw_index)
    actions_list[[i]] <- act_tbl
  }

  sup_by <- if (is.null(m$supersededBy) || length(m$supersededBy) == 0L) {
    NA_character_
  } else {
    paste(unlist(m$supersededBy), collapse = ";")
  }
  rels <- if (is.null(m$relations) || length(m$relations) == 0L) {
    NA_character_
  } else {
    paste(unlist(m$relations), collapse = ";")
  }

  matters_list[[i]] <- tibble(
    matter_id = mid,
    record_number = rec,
    legacy_record_number = chr_or_na(m$legacyRecordNumber),
    original_record_number = chr_or_na(m$originalRecordNumber),
    superseded_by = na_if(sup_by, ""),
    relations = na_if(rels, ""),
    matter_category = chr_or_na(m$matterCategory),
    type = chr_or_na(m$type),
    title = chr_or_na(m$title),
    short_title = chr_or_na(m$shortTitle),
    file_year = suppressWarnings(as.integer(m$fileYear %||% NA_integer_)),
    introduction_date = intro_dt,
    final_action_date = final_dt,
    status = chr_or_na(m$status),
    sub_status = chr_or_na(m$subStatus),
    controlling_body = chr_or_na(m$controllingBody),
    committee_referral = chr_or_na(m$committeReferral),
    filing_sponsor = chr_or_na(m$filingSponsor),
    filing_office = chr_or_na(m$filingOffice),
    sponsor_names = if (length(sp_names) > 0L) paste(sp_names, collapse = "; ") else NA_character_,
    sponsor_wards = if (length(sp_wards) > 0L) paste(sp_wards, collapse = ";") else NA_character_,
    alderman_sponsor_ward = if (length(sp_wards) == 1L) sp_wards[1] else NA_integer_,
    n_attachments = as.integer(length(atts)),
    n_legislation_files = as.integer(length(leg_files)),
    has_substitute_attachment = has_sub_att,
    has_substitute_action = has_sub_act
  )
}

matters_all <- bind_rows(matters_list)
actions_all <- bind_rows(actions_list)
stopifnot(!anyDuplicated(matters_all$matter_id))

# --- 2. Classify legislative action stages and compute matter-level timeline lags ---
actions_all <- actions_all |>
  mutate(
    aname_l = tolower(coalesce(action_name, "")),
    aby_l = tolower(coalesce(action_by_name, "")),
    stage_group = case_when(
      grepl("direct introduction|council introduction|introduced", aname_l) ~ "introduction",
      grepl("re-?refer", aname_l) ~ "council_defer_or_rerefer",
      grepl("^referred$", aname_l) ~ "referral",
      grepl("held in committee|defer", aname_l) ~ "committee_hold_or_defer",
      grepl("substitut", aname_l) & grepl("committee", aby_l) ~ "committee_substitute",
      grepl("recommended to pass|do pass", aname_l) ~ "committee_recommendation",
      grepl("passed", aname_l) ~ "council_passage",
      grepl("failed|withdrawn|veto|repealed", aname_l) ~ "council_failure",
      grepl("signed by mayor", aname_l) ~ "mayoral_signature",
      grepl("placed on file", aname_l) ~ "placed_on_file",
      grepl("substitut", aname_l) ~ "council_substitute",
      TRUE ~ "other"
    )
  ) |>
  select(-aname_l, -aby_l)

first_date_or_na <- function(x) if (all(is.na(x))) as.Date(NA) else min(x, na.rm = TRUE)
last_date_or_na <- function(x) if (all(is.na(x))) as.Date(NA) else max(x, na.rm = TRUE)

action_summary <- actions_all |>
  summarise(
    n_actions = n(),
    first_referred_date = first_date_or_na(action_date[stage_group == "referral"]),
    committee_recommended_date = last_date_or_na(action_date[stage_group == "committee_recommendation"]),
    passed_date = last_date_or_na(action_date[stage_group == "council_passage"]),
    mayor_signed_date = last_date_or_na(action_date[stage_group == "mayoral_signature"]),
    n_deferrals_or_holds = sum(stage_group == "committee_hold_or_defer"),
    n_rereferrals = sum(stage_group == "council_defer_or_rerefer"),
    passed_flag = any(stage_group == "council_passage"),
    failed_flag = any(stage_group == "council_failure"),
    .by = matter_id
  )

# --- 3. Verify TIF legal authority from controlling PDFs for ambiguous title records ---
# Many TIF RDAs and TIF IGAs omit the words "TIF" or "Tax Increment" from their short eLMS title,
# while some Redevelopment/IGA ordinances are non-TIF (e.g. Neighborhood Opportunity Fund only,
# Class 6b/7c incentives, O'Hare noise commission, or CTA fuel purchase renewals).
# Checking the first 25 pages of the controlling ordinance PDF resolves ambiguity directly from law.
# Avoid matching generic "TIF redevelopment agreement" because Neighborhood Opportunity Fund (NOF)
# grant ordinances include boilerplate stating NOF may not be combined with a TIF redevelopment agreement.
tif_title_re <- paste0(
  "(?i)(tax\\s+increment|\\bT\\.?I\\.?F\\.?\\b|tifworks|",
  "small\\s+business\\s+improvement|\\bsbif\\b|",
  "neighborhood\\s+improvement\\s+fund|retail\\s+thrive)"
)
tif_pdf_re <- paste0(
  "(?i)(tax\\s+increment\\s+allocation\\s+redevelopment\\s+act|",
  "65\\s+ILCS\\s+5/11-74\\.4|special\\s+tax\\s+allocation\\s+fund|",
  "tax\\s+increment\\s+financing\\s+(?:funds|assistance|district|plan|grant|note|revenue|amount|proceeds|redevelopment\\s+project\\s+area)|",
  "\\bTIF\\s+(?:fund|funds|assistance|district|note|dollars|money|proceeds|financing)|",
  "incremental\\s+taxes|redevelopment\\s+project\\s+area)"
)

matters_all <- matters_all |>
  left_join(select(pdf_manifest, matter_id, pdf_path, pdf_status = source_status), by = "matter_id", relationship = "one-to-one") |>
  mutate(
    title_both = paste(coalesce(title, ""), coalesce(short_title, "")),
    cat_upper = toupper(coalesce(matter_category, "")),
    has_tif_in_title = grepl(tif_title_re, title_both, perl = TRUE),
    has_tif_category = startsWith(cat_upper, "TAX INCREMENT FINANCING DISTRICTS"),
    needs_pdf_tif_check = !has_tif_in_title & !has_tif_category & !is.na(pdf_path) & file.exists(pdf_path)
  )

check_pdf_for_tif <- function(path) {
  txt <- suppressWarnings(system2("pdftotext", c("-l", "25", path, "-"), stdout = TRUE, stderr = FALSE))
  if (length(txt) == 0L) return(NA)
  joined <- paste(txt, collapse = "\n")
  if (nchar(trimws(joined)) < 40L) return(NA)
  grepl(tif_pdf_re, joined, perl = TRUE)
}

check_idx <- which(matters_all$needs_pdf_tif_check)
cat(sprintf("Checking controlling PDF recitals (first 25 pages) on %d ambiguous matters...\n", length(check_idx)))
pdf_tif_flag <- rep(NA, nrow(matters_all))
if (length(check_idx) > 0L) {
  pdf_tif_flag[check_idx] <- vapply(matters_all$pdf_path[check_idx], check_pdf_for_tif, logical(1))
}
matters_all$pdf_mentions_tif <- pdf_tif_flag

# --- 4. Classify spending channels and distinct amendment/substitute types ---
matters_classified <- matters_all |>
  left_join(action_summary, by = "matter_id", relationship = "one-to-one") |>
  mutate(
    tl = tolower(title_both),
    has_redev_plan_title = grepl("redevelopment\\s+(project\\s+and\\s+plan|plan\\s+and\\s+project|project\\s+area|area|plan)", tl),
    has_rda_title = grepl("redevelopment\\s+agreement|redevelopment\\s+and\\s+financing", tl) |
      cat_upper == "AGREEMENTS | REDEVELOPMENT",
    has_iga_title = grepl("intergovernmental|chicago\\s+board\\s+of\\s+education|chicago\\s+park\\s+district|chicago\\s+transit\\s+authority|public\\s+building\\s+commission|chicago\\s+housing\\s+authority|chicago\\s+public\\s+schools|chicago\\s+public\\s+library", tl) |
      cat_upper == "AGREEMENTS | INTERGOVERNMENTAL",
    has_sbif_title = grepl("small\\s+business\\s+improvement|\\bsbif\\b|somercor", tl),
    is_mixed_finance_private_rda = (has_rda_title |
      grepl("multi-?family\\s+housing\\s+revenue|housing\\s+revenue\\s+(?:tax-exempt\\s+)?bonds?|borrower", tl)) &
      has_iga_title &
      !grepl("^intergovernmental\\s+agreement\\s+with", tl),
    has_private_tif_financing = (has_tif_in_title | pdf_mentions_tif %in% TRUE) &
      (grepl("loan\\s+agreement|restructuring\\s+agreement|financial\\s+assistance|multi-?family|housing\\s+(?:revenue\\s+)?bonds?|program\\s+funds|sales\\s+tax\\s+securitization|grant.*llc|grant.*lp|grant.*inc", tl) |
        cat_upper %in% c("BONDS & BOND ISSUES", "AGREEMENTS | LOAN & SECURITY", "FINANCE FUNDS | MULTI-FAMILY PROGRAM FUNDS")) &
      (!has_iga_title | is_mixed_finance_private_rda) &
      !grepl("bond\\s+inducement|notification\\s+of\\s+sale|special\\s+purpose\\s+entity", tl),
    has_class_incentive_only = grepl("class\\s+[67cl]\\b|class\\s+[67]\\([abc]\\)", tl) & !has_tif_in_title & !(pdf_mentions_tif %in% TRUE),

    # Determine whether the matter actually belongs in the Chicago TIF dataset
    tif_verified_source = case_when(
      has_tif_category ~ "tif_category",
      has_tif_in_title ~ "tif_title_keyword",
      pdf_mentions_tif %in% TRUE ~ "pdf_recital_verified",
      has_redev_plan_title & !has_class_incentive_only ~ "redevelopment_plan_title",
      # Scanned PDFs on Redevelopment Agreements with unreadable embedded text stay retained and flagged,
      # excluding non-TIF programs (NOF, Recovery, Multi-Family Program Funds, City Lots for Working Families, HED bonds)
      cat_upper == "AGREEMENTS | REDEVELOPMENT" & is.na(pdf_mentions_tif) &
        !grepl("neighborhood\\s+opportunity\\s+fund|neighborhood\\s+funds|chicago\\s+recovery|multi-?family\\s+program\\s+funds|working\\s+families|housing\\s+and\\s+economic\\s+development", tl) ~ "redev_category_pdf_unreadable",
      TRUE ~ "non_tif_excluded"
    ),

    # Spending channel (4 primary channels from Phase 1 brief)
    # Keep citywide/district homeowner & small-business program agreements (TIF-NIP / Neighborhood Housing Services,
    # TIFWorks, Retail Thrive, Vacant Building TIF Program) in tif_admin_or_plan rather than private_rda.
    # Mixed-finance affordable housing deals that bundle a private developer RDA/bond with an associated CHA IGA
    # (e.g. Park Boulevard IIB / 3B) remain private_rda rather than public_iga.
    is_program_admin = grepl("neighborhood\\s+housing\\s+services|tif[-\\s]?nip|neighborhood\\s+improvement\\s+program|neighborhood\\s+improvement\\s+fund|tif\\s*works|retail\\s+thrive|vacant\\s+building\\s+(?:tif|tax\\s+increment)|public\\s+school\\s+revitalization\\s+grant", tl),
    is_district_plan_only = grepl("annual\\s+report|\\baudit\\b|municipal\\s+code|retirement\\s+of\\s+tax\\s+increment\\s+financing\\s*(?:\\(tif\\)\\s*)?debt\\s+obligations|section\\s+[ivx0-9]+\\s+of\\s+tax\\s+increment\\s+financing\\s*(?:\\(tif\\)\\s*)?redevelopment\\s+agreement\\s+for\\b.*\\bproject\\s+and\\s+plan", tl) |
      (grepl("redevelopment\\s+(?:project\\s+and\\s+plan|plan\\s+and\\s+project)", tl) & !grepl("redevelopment\\s+agreement\\s+(?:with|to)", tl)),
    spending_channel = case_when(
      tif_verified_source == "non_tif_excluded" ~ NA_character_,
      has_sbif_title ~ "sbif",
      is_program_admin ~ "tif_admin_or_plan",
      has_iga_title & !is_mixed_finance_private_rda & !(has_rda_title & !grepl("intergovernmental", tl)) ~ "public_iga",
      (has_rda_title | has_private_tif_financing) &
        !is_district_plan_only &
        !type %in% c("Report", "Communication", "Resolution") ~ "private_rda",
      TRUE ~ "tif_admin_or_plan"
    ),

    # Three distinct amendment/substitute flags (never lumped)
    is_so_prefix = grepl("^SO", coalesce(record_number, "")),
    is_substitute = is_so_prefix |
      !is.na(original_record_number) |
      !is.na(superseded_by) |
      has_substitute_attachment |
      has_substitute_action,
    substitute_evidence = pmap_chr(
      list(is_so_prefix, !is.na(original_record_number), !is.na(superseded_by),
        has_substitute_attachment, has_substitute_action),
      function(a, b, c, d, e) {
        tags <- c("so_prefix", "original_record_number", "superseded_by",
          "substitute_attachment", "substitute_action")[c(a, b, c, d, e)]
        if (length(tags) == 0L) NA_character_ else paste(tags, collapse = ";")
      }
    ),
    is_rda_amendment_title = spending_channel == "private_rda" &
      grepl("\\bamend(?:ed|ment|ing)?\\b|\\brestat(?:ed|ement)?\\b|\\bmodif(?:y|ied|ication)\\b|\\bexten(?:d|ded|sion)\\b|\\bsecond\\b|\\bthird\\b|\\bfourth\\b|\\bfifth\\b|\\bsixth\\b|\\bassign(?:ment)?\\b|\\bterminat", tl),
    is_tif_district_plan_extension = spending_channel == "tif_admin_or_plan" &
      !grepl("annual\\s+report", tl) &
      grepl("plan\\s+amendment|amendment\\s+no\\.?\\s*[0-9]|(?:23|35)[- ]+year|(?:twenty[- ]three|thirty[- ]five)[- ]+year|35th\\s+year|23rd\\s+year|exten(?:d|ding|sion)\\s+(?:of\\s+)?(?:the\\s+)?(?:estimated\\s+dates?|term|life|termination|expiration|redevelopment)|redevelopment\\s+project\\s+and\\s+plan|redevelopment\\s+plan\\s+and\\s+project|tif\\s+project\\s+and\\s+plan|retirement\\s+of\\s+tax\\s+increment|designation|repeal|terminat", tl),

    # Legislative lags (in days)
    days_intro_to_committee_rec = as.integer(committee_recommended_date - introduction_date),
    days_intro_to_final = as.integer(coalesce(passed_date, final_action_date) - introduction_date),
    days_committee_rec_to_final = as.integer(coalesce(passed_date, final_action_date) - committee_recommended_date),
    passed_flag = coalesce(passed_flag, sub_status %in% c("Passed", "Passed as Substitute")),
    failed_flag = coalesce(failed_flag, sub_status %in% c("Failed to Pass", "Repealed"))
  )

# Join sponsoring alderman name where a single ward sponsored the matter
sponsor_alderman <- matters_classified |>
  filter(!is.na(alderman_sponsor_ward), !is.na(introduction_date)) |>
  select(matter_id, ward = alderman_sponsor_ward, introduction_date) |>
  inner_join(
    alderman_terms,
    by = join_by(ward, between(introduction_date, start_date, end_date)),
    relationship = "many-to-one"
  ) |>
  select(matter_id, sponsor_alderman = alderman)
stopifnot(!anyDuplicated(sponsor_alderman$matter_id))

matters_classified <- matters_classified |>
  left_join(sponsor_alderman, by = "matter_id", relationship = "one-to-one")

excluded_audit <- matters_classified |>
  filter(tif_verified_source == "non_tif_excluded") |>
  select(
    matter_id, record_number, file_year, type, matter_category,
    title, status, sub_status, pdf_mentions_tif, pdf_status
  ) |>
  arrange(file_year, record_number)

elms_tif_matters <- matters_classified |>
  filter(tif_verified_source != "non_tif_excluded") |>
  select(
    matter_id, record_number, legacy_record_number, original_record_number, superseded_by,
    relations, matter_category, type, title, short_title, file_year,
    introduction_date, final_action_date, status, sub_status,
    controlling_body, committee_referral,
    filing_sponsor, filing_office, sponsor_names, sponsor_wards,
    alderman_sponsor_ward, sponsor_alderman,
    spending_channel, tif_verified_source,
    is_substitute, substitute_evidence,
    is_rda_amendment_title, is_tif_district_plan_extension,
    n_actions, n_attachments, n_legislation_files,
    first_referred_date, committee_recommended_date, passed_date, mayor_signed_date,
    days_intro_to_committee_rec, days_intro_to_final, days_committee_rec_to_final,
    n_deferrals_or_holds, n_rereferrals, passed_flag, failed_flag
  ) |>
  arrange(introduction_date, record_number)

elms_tif_actions <- actions_all |>
  semi_join(elms_tif_matters, by = "matter_id") |>
  arrange(matter_id, action_seq)

stopifnot(
  nrow(elms_tif_matters) > 0L,
  !anyDuplicated(elms_tif_matters$matter_id),
  !anyNA(elms_tif_matters$spending_channel),
  all(elms_tif_actions$matter_id %in% elms_tif_matters$matter_id)
)

cat(sprintf(
  "Retained %d TIF matters (%d actions); excluded %d verified non-TIF matters.\n",
  nrow(elms_tif_matters), nrow(elms_tif_actions), nrow(excluded_audit)
))
print(count(elms_tif_matters, spending_channel, sort = TRUE))
print(count(elms_tif_matters, spending_channel, is_substitute))

SaveData(elms_tif_matters, "matter_id", "../output/elms_tif_matters.parquet")
SaveData(elms_tif_actions, c("matter_id", "action_seq"), "../output/elms_tif_actions.parquet")
SaveData(excluded_audit, "matter_id", "../output/elms_tif_excluded_audit.csv")
