# setwd("tasks/parse_rda_eds/code")
# Standardizes parsed EDS retained parties, parent developer groups, and named human owners/officers
# across all post-2010 private TIF Redevelopment Agreements (2010-2026) and links them to deal-level
# outcomes (subsidy caps, wards/aldermen, legislative days, amendments, construction delays).
#
# Outputs:
#   1. rda_eds_entities_standardized.parquet - Long entity-to-RDA link table ready for Lobbyist/ISBE joins
#   2. rda_eds_deal_network.parquet          - 1 row per post-2010 private RDA with standardized actors & outcomes
#   3. desc_eds_network_summary.csv          - Passed-only descriptive summary of repeat firms & developer groups
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

# --- 1. Read Parsed EDS Tables & Upstream Deal/Outcome Tables ---
matters <- arrow::read_parquet("../input/elms_tif_matters.parquet") |>
  filter(type == "Ordinance", spending_channel == "private_rda") |>
  select(
    matter_id, record_number, file_year, introduction_date, final_action_date,
    passed_flag, is_substitute, status, title
  )

rda_parsed <- arrow::read_parquet("../input/elms_tif_amendment_parsed.parquet") |>
  select(
    matter_id, is_rda_amendment, parent_matter_id, developer_entity,
    tif_district_name, stated_tif_cap, old_tif_cap, new_tif_cap, change_types
  )

portal_cw <- arrow::read_parquet("../input/portal_tif_crosswalk.parquet") |>
  filter(coalesce(duplicate_of_funded_rda_iga_id, "") == "") |>
  select(
    portal_record_id, project_name, tif_district, ward, alderman,
    approved_amount, total_project_cost, affordable_units, residential_units
  )

elms_portal_links <- arrow::read_parquet("../input/tif_elms_portal_links.parquet") |>
  select(matter_id, portal_record_id, portal_source, primary_link_method, link_methods, entity_token_overlap)

timelines <- arrow::read_parquet("../input/tif_project_timelines.parquet") |>
  select(portal_record_id, delay_days_actual_vs_scheduled, clean_single_phase_timeline)

eds_filings <- arrow::read_parquet("../output/rda_eds_filings.parquet")
eds_owners <- arrow::read_parquet("../output/rda_eds_owners.parquet")
eds_retained <- arrow::read_parquet("../output/rda_eds_retained_parties.parquet")
eds_gc <- arrow::read_parquet("../output/rda_eds_general_contractors.parquet")

# --- 2. Build Clean Matter-Level Deal Panel (All 299 Post-2010 Private RDAs) ---
# When an eLMS matter links to multiple Portal rows, prefer the strongest multi-method funded_rda_iga
# link (prevents weak single-method ties like O2014-6818 -> Legends South overriding Casa Queretaro).
method_rank <- c(
  exact_unique_developer_entity = 1L,
  exact_ordinance_date_and_tif = 2L,
  address_segment_overlap = 3L,
  tif_and_entity_tokens = 4L,
  same_tif_and_distinctive_token = 5L,
  exact_date_and_entity_token = 6L
)

portal_by_matter <- elms_portal_links |>
  inner_join(portal_cw, by = "portal_record_id", relationship = "many-to-one") |>
  left_join(timelines, by = "portal_record_id", relationship = "many-to-one") |>
  mutate(
    n_methods = if_else(is.na(link_methods) | !nzchar(link_methods), 0L, str_count(link_methods, fixed(";")) + 1L),
    m_rank = coalesce(unname(method_rank[primary_link_method]), 99L),
    is_funded = coalesce(portal_source == "funded_rda_iga", FALSE),
    tok_ov = coalesce(entity_token_overlap, 0L)
  ) |>
  arrange(matter_id, desc(n_methods), desc(is_funded), m_rank, desc(tok_ov), portal_record_id) |>
  group_by(matter_id) |>
  summarise(
    portal_project_name = first(project_name[!is.na(project_name)]),
    portal_tif_district = first(tif_district[!is.na(tif_district)]),
    ward = first(ward[!is.na(ward)]),
    alderman = first(alderman[!is.na(alderman)]),
    portal_approved_amount = if (any(is.finite(approved_amount))) max(approved_amount[is.finite(approved_amount)]) else NA_real_,
    total_project_cost = if (any(is.finite(total_project_cost))) max(total_project_cost[is.finite(total_project_cost)]) else NA_real_,
    affordable_units = if (any(is.finite(affordable_units))) max(affordable_units[is.finite(affordable_units)]) else NA_real_,
    residential_units = if (any(is.finite(residential_units))) max(residential_units[is.finite(residential_units)]) else NA_real_,
    delay_days_actual_vs_scheduled = if (any(is.finite(delay_days_actual_vs_scheduled))) min(delay_days_actual_vs_scheduled[is.finite(delay_days_actual_vs_scheduled)]) else NA_real_,
    clean_single_phase_timeline = any(coalesce(clean_single_phase_timeline, FALSE)),
    .groups = "drop"
  )

change_types_str <- if (is.list(rda_parsed$change_types)) {
  vapply(rda_parsed$change_types, function(x) paste(coalesce(as.character(x), ""), collapse = ","), character(1))
} else {
  coalesce(as.character(rda_parsed$change_types), "")
}

# Post-passage amendment outcomes per original parent_matter_id (passed amendments only)
amend_by_parent <- rda_parsed |>
  mutate(change_types_flat = change_types_str) |>
  inner_join(select(matters, matter_id, passed_flag), by = "matter_id", relationship = "one-to-one") |>
  filter(is_rda_amendment, passed_flag, !is.na(parent_matter_id)) |>
  group_by(matter_id = parent_matter_id) |>
  summarise(
    n_post_amendments = n(),
    had_cap_increase = any(!is.na(old_tif_cap) & !is.na(new_tif_cap) & new_tif_cap > old_tif_cap),
    had_deadline_ext = any(grepl("deadline_extension|completion", change_types_flat, ignore.case = TRUE)),
    .groups = "drop"
  )

deals <- rda_parsed |>
  select(matter_id, is_rda_amendment, parent_matter_id, developer_entity, tif_district_name, stated_tif_cap) |>
  inner_join(matters, by = "matter_id", relationship = "one-to-one") |>
  left_join(portal_by_matter, by = "matter_id", relationship = "one-to-one") |>
  left_join(amend_by_parent, by = "matter_id", relationship = "one-to-one") |>
  mutate(
    tif_district = coalesce(portal_tif_district, tif_district_name),
    tif_amount = coalesce(portal_approved_amount, stated_tif_cap),
    legislative_days = as.integer(final_action_date - introduction_date),
    n_post_amendments = coalesce(n_post_amendments, 0L),
    had_cap_increase = coalesce(had_cap_increase, FALSE),
    had_deadline_ext = coalesce(had_deadline_ext, FALSE),
    clean_single_phase_timeline = coalesce(clean_single_phase_timeline, FALSE),
    has_eds = matter_id %in% unique(c(eds_filings$matter_id, eds_owners$matter_id, eds_retained$matter_id))
  )

stopifnot(!anyDuplicated(deals$matter_id))

# --- 3. Standardize Retained Parties (Explicit Rules for Major Chicago TIF Firms + Clean Fallback) ---
# Each rule maps OCR and suffix variants to one canonical firm name and verified primary role.
firm_rules <- tribble(
  ~pattern, ~canonical_name, ~role_override,
  "applegate|thorne\\s*thomsen|thome\\s*thomsen|thornerth", "Applegate & Thorne-Thomsen", "attorney",
  "\\bdla\\s+piper\\b|\\bdia\\s+piper\\b|\\bdi\\s+piper\\b", "DLA Piper", "attorney",
  "\\blaube\\b|drw\\s+industrial", "Laube Companies / DRW", "consultant_tif",
  "neal\\s+(?:and\\s+)?leroy|langdon\\s+neal", "Neal & Leroy", "attorney",
  "dykema", "Dykema Gossett", "attorney",
  "charity\\s+(?:and\\s+|s\\s+)?associates|elvin\\s+charity", "Charity & Associates", "attorney",
  "taft\\s+stett|toft\\s+stet|taft\\s+law|shefsky", "Taft / Shefsky & Froelich", "attorney",
  "chico\\s+(?:and\\s+)?nun|chtco\\s+(?:and\\s+)?nun", "Chico & Nunes", "attorney",
  "tiber\\s+hudson", "Tiber Hudson", "attorney",
  "johnson\\s+research", "Johnson Research Group", "consultant_tif",
  "sb\\s+friedman|s\\s+b\\s+friedman", "SB Friedman", "consultant_tif",
  "katten\\s+muchin", "Katten Muchin Rosenman", "attorney",
  "ginsberg\\s+jacobs", "Ginsberg Jacobs", "attorney",
  "kutak\\s+rock", "Kutak Rock", "attorney",
  "kraus\\s+lam", "Kraus Lam", "attorney",
  "reyes\\s+kurson", "Reyes Kurson", "attorney",
  "nixon\\s+peabody|ungaretti", "Nixon Peabody / Ungaretti", "attorney",
  "sidley\\s+austin", "Sidley Austin", "attorney",
  "denton", "Dentons", "attorney",
  "daley\\s+(?:and\\s+)?george", "Daley & George", "attorney",
  "schuyler\\s+roche|john\\s+j\\s+george", "Schuyler, Roche & Crisham", "attorney",
  "sugar\\s+felsenthal", "Sugar Felsenthal Grais & Helsinger", "attorney",
  "acosta\\s+ezgur|rolando\\s+r\\s+acosta", "Acosta Ezgur", "attorney",
  "skalitzky", "Skalitzky Law", "attorney",
  "chuhak\\s+(?:and\\s+)?tecson", "Chuhak & Tecson", "attorney",
  "barnes\\s+(?:and\\s+)?thornburg|barnes\\s+(?:and\\s+)?thomburg|barnes\\s+i\\s*hornburg", "Barnes & Thornburg", "attorney",
  "burke\\s+burns", "Burke Burns & Pinelli", "attorney",
  "freeborn|smith\\s+gambrell", "Freeborn & Peters", "attorney",
  "pro\\s+creative\\s+law", "Pro Creative Law", "attorney",
  "gallagher\\s+evelius", "Gallagher Evelius & Jones", "attorney",
  "golden\\s+holley", "Golden Holley James", "attorney",
  "c\\s+richard\\s+johnson", "C. Richard Johnson", "attorney",
  "paul\\s+shadle", "Paul Shadle", "attorney",
  "novogradac", "Novogradac & Co", "accountant_auditor",
  "cohn\\s*reznick|reznick\\s+group", "CohnReznick", "accountant_auditor",
  "rubin\\s*brown", "RubinBrown", "accountant_auditor",
  "fgmk", "FGMK", "accountant_auditor",
  "baker\\s+tilly", "Baker Tilly", "consultant_tif",
  "dauby\\s+o\\s*connor", "Dauby O'Connor & Zaleski", "accountant_auditor",
  "plante\\s+moran", "Plante Moran", "accountant_auditor",
  "ringold\\s+financial", "Ringold Financial Management", "accountant_auditor",
  "landon\\s+bone|\\blbba\\b", "Landon Bone Baker (LBBA)", "architect",
  "pappageorge\\s+haymes", "Pappageorge Haymes", "architect",
  "solomon\\s+cordwell|\\bscb\\b", "Solomon Cordwell Buenz (SCB)", "architect",
  "brook\\s+architecture", "Brook Architecture", "architect",
  "nia\\s+architects", "Nia Architects", "architect",
  "eckenhoff\\s+saunders", "Eckenhoff Saunders", "architect",
  "urban\\s*works", "UrbanWorks Architecture", "architect",
  "lisec", "Lisec & Biederman", "architect",
  "johnson\\s+(?:and\\s+)?lee", "Johnson & Lee Architects", "architect",
  "gensler", "Gensler", "architect",
  "fitzgerald\\s+associates", "FitzGerald Associates", "architect",
  "lamar\\s+johnson", "Lamar Johnson Collaborative", "architect",
  "terry\\s+guen", "Terry Guen Design Associates", "architect",
  "linn\\s*mathes", "Linn-Mathes", "general_contractor",
  "gma\\s+construction", "GMA Construction", "general_contractor",
  "ujamaa|uiamaa|ujarnaa", "Ujamaa Construction", "general_contractor",
  "powers\\s+(?:and\\s+)?sons", "Powers & Sons Construction", "general_contractor",
  "mcshane", "McShane Construction", "general_contractor",
  "burling\\s+builders", "Burling Builders", "general_contractor",
  "george\\s+sollitt", "George Sollitt Construction", "general_contractor",
  "walsh\\s+construction", "Walsh Construction", "general_contractor",
  "leopardo", "Leopardo Construction", "general_contractor",
  "summit\\s+design\\s+build", "Summit Design & Build", "general_contractor",
  "leonard\\s+construction", "Leonard Construction", "general_contractor",
  "pioneer(?:\\s+envir|\\s+eng|$)", "Pioneer Engineering & Env", "engineer_environmental",
  "terra\\s+engineering", "Terra Engineering", "engineer_environmental",
  "spaceco|ypaceco", "SpaceCo", "engineer_environmental",
  "terracon", "Terracon Consultants", "engineer_environmental",
  "flood\\s+testing", "Flood Testing Labs", "engineer_environmental",
  "gremley\\s+(?:and\\s+)?biedermann", "Gremley & Biedermann", "engineer_environmental",
  "emg$", "EMG", "engineer_environmental",
  "manhard", "Manhard Consulting", "consultant_tif",
  "integra\\s+real|integra\\s+really", "Integra Realty Resources", "consultant_tif",
  "kretchmer", "Valerie S. Kretchmer Associates", "consultant_tif",
  "american\\s+marketing", "American Marketing Services", "consultant_tif",
  "goodman\\s+williams", "Goodman Williams Group", "consultant_tif",
  "great\\s+realty", "Great Realty Advisors", "consultant_tif",
  "appraisal\\s+research", "Appraisal Research Counselors", "broker_lender_title",
  "map\\s+strategies", "MAP Strategies", "consultant_tif",
  "\\bkloa\\b", "KLOA", "consultant_tif",
  "resolute\\s+consult", "Resolute Consulting", "consultant_tif",
  "target\\s+group", "Target Group", "consultant_tif",
  "delta\\s+institute", "Delta Institute", "consultant_tif",
  "true\\s+partners\\s+consult", "True Partners Consulting", "consultant_tif",
  "gel\\s+consultants", "GEL Consultants", "consultant_tif",
  "sam\\s+schwartz", "Sam Schwartz", "consultant_tif",
  "nicolay\\s+(?:and\\s+)?dart", "Nicolay & Dart", "lobbyist",
  "empower\\s+strategies", "Empower Strategies Group", "lobbyist",
  "william\\s+blair|wilkam\\s+blair", "William Blair", "broker_lender_title",
  "cushman|cusl\\s*nian\\s+wakefield", "Cushman & Wakefield", "broker_lender_title",
  "\\bjll\\b|jones\\s+lang|tones\\s+lang", "JLL", "consultant_tif"
)

standardize_retained_firm <- function(party_norm_vec, party_name_vec, role_vec) {
  n <- length(party_norm_vec)
  canon_name <- character(n)
  canon_role <- as.character(role_vec)
  matched <- rep(FALSE, n)

  for (r in seq_len(nrow(firm_rules))) {
    hits <- !matched & grepl(firm_rules$pattern[r], party_norm_vec, perl = TRUE)
    if (any(hits)) {
      canon_name[hits] <- firm_rules$canonical_name[r]
      # Preserve explicit "lobbyist" disclosure (e.g., Mike Laube disclosed as Lobbyist on O2016-659)
      override_mask <- hits & canon_role != "lobbyist"
      canon_role[override_mask] <- firm_rules$role_override[r]
      matched[hits] <- TRUE
    }
  }

  # Clean legal-suffix-stripped fallback for firms outside the repeat dictionary
  if (any(!matched)) {
    fallback <- gsub("\\b(?:llc|llp|lp|inc|pc|pllc|ltd|corp|corporation|co|company|us|the)\\b", " ", party_norm_vec[!matched], perl = TRUE)
    fallback <- str_squish(fallback)
    canon_name[!matched] <- if_else(nzchar(fallback), str_to_title(fallback), party_name_vec[!matched])
  }
  tibble(canonical_name = canon_name, role_category_std = canon_role)
}

ret_std_raw <- bind_cols(
  eds_retained,
  standardize_retained_firm(eds_retained$party_norm, eds_retained$party_name, eds_retained$role_category)
) |>
  mutate(
    canonical_norm = gsub("[^a-z0-9]+", " ", tolower(canonical_name)) |> str_squish(),
    # Keep plausible retained fees ($500 - $200M) for medians
    fee_clean = if_else(!is.na(fee_amount) & fee_amount >= 500 & fee_amount <= 2e8, fee_amount, NA_real_)
  ) |>
  filter(nchar(canonical_norm) >= 2L, !(canonical_norm %in% c("architects", "attorney", "attorneys", "consultant")))

ret_entities <- ret_std_raw |>
  group_by(matter_id, role_category = role_category_std, canonical_name, canonical_norm) |>
  summarise(
    entity_source = "retained_party",
    is_tax_credit_syndicator_or_bank = FALSE,
    raw_names_matched = paste(sort(unique(party_name)), collapse = "; "),
    n_raw_rows = n(),
    max_ownership_pct = NA_real_,
    max_fee_amount = if (any(is.finite(fee_clean))) max(fee_clean[is.finite(fee_clean)]) else NA_real_,
    .groups = "drop"
  )

# --- 4. Standardize Parent Developer Groups (Piercing Single-Purpose LLCs) ---
dev_group_rules <- tribble(
  ~pattern, ~developer_group,
  "brinshore|sciortino|david\\s+brint|rjs\\s+real\\s+estate", "Brinshore Development (Sciortino/Brint)",
  "community\\s+builders|\\btcb\\b", "The Community Builders (TCB)",
  "michaels\\s+(?:chicago|development|org)|michael\\s+j\\.?\\s*levitt", "The Michaels Organization (Levitt)",
  "holsten|peter\\s+holsten", "Holsten Real Estate (Peter Holsten)",
  "hispanic\\s+housing|hipolito\\s+roldan|paul\\s+roldan", "Hispanic Housing Dev Corp (HHDC)",
  "related\\s+(?:midwest|chicago|companies)|curt\\s+bailey|roosevelt\\s*/\\s*clark|roosevelt\\s+clark\\s+partners", "Related Midwest",
  "full\\s+circle|joshua\\s+wilmoth", "Full Circle Communities (Wilmoth)",
  "bickerdike|joy\\s+aaronson", "Bickerdike Redevelopment Corp",
  "sterling\\s+bay|andrew\\s+gloor", "Sterling Bay",
  "chicago\\s+neighborhood\\s+initiatives|\\bcni\\b|david\\s+doig", "Chicago Neighborhood Initiatives (CNI)",
  "preservation\\s+of\\s+affordable|\\bpoah\\b", "Preservation of Affordable Housing (POAH)",
  "celadon|scott\\s+henry", "Celadon Partners",
  "\\blucha\\b|latin\\s+united\\s+community", "LUCHA",
  "dl3\\s+realty|leon\\s+walker", "DL3 Realty (Leon Walker)",
  "interfaith\\s+housing", "Interfaith Housing Dev Corp",
  "evergreen\\s+real\\s+estate|stephen\\s+rappin|david\\s+block", "Evergreen Real Estate Group",
  "gorman\\s+(?:&|and)\\s+company", "Gorman & Company",
  "heartland\\s+housing|michael\\s+goldberg", "Heartland Housing",
  "pennrose", "Pennrose",
  "prime\\s+group|michael\\s+reschke", "The Prime Group (Reschke)",
  "kmw\\s+communities|bill\\s+williams", "KMW Communities",
  "mercy\\s+housing", "Mercy Housing Lakefront",
  "548\\s+dev|548\\s+humboldt|aj\\s+patton", "548 Development (AJ Patton)",
  "matanky|barry\\s+matanky", "Matanky Realty Group",
  "urban\\s+juncture|bernard\\s+loyd", "Urban Juncture (Bernard Loyd)",
  "lawndale\\s+christian", "Lawndale Christian Dev Corp",
  "fulton\\s+street\\s+companies", "Fulton Street Companies",
  "shapack", "Shapack Partners",
  "marquette\\s+companies", "Marquette Companies",
  "habitat\\s+company|daniel\\s+e\\.?\\s*levin|mark\\s+segal", "The Habitat Company",
  "farpoint|scott\\s+goodman", "Farpoint Development",
  "cabrera\\s+capital|rcf\\s*-\\s*cabrera|martin\\s+cabrera", "Cabrera Capital",
  "r\\s*2\\s+companies|matt\\s+garrison", "R2 Companies",
  "senior\\s+suites|senior\\s+lifestyle", "Senior Lifestyle / Senior Suites",
  "yellow\\s+banana|michael\\s+nelsen", "Yellow Banana",
  "turnstone", "Turnstone Development",
  "revision\\s+group|baum\\s+revision|congress\\s+theater\\s+nfp", "Baum Revision / Revision Group",
  "2222\\s+michigan|keleman\\s+capital|israel\\s+idonije|isreal\\s+idonje", "Keleman Capital (Israel Idonije)"
)

matter_blobs <- deals |>
  select(matter_id, developer_entity) |>
  left_join(
    eds_filings |>
      group_by(matter_id) |>
      summarise(fil_txt = paste(coalesce(disclosing_party_name, ""), coalesce(contact_person, ""), collapse = " | "), .groups = "drop"),
    by = "matter_id", relationship = "one-to-one"
  ) |>
  left_join(
    eds_owners |>
      group_by(matter_id) |>
      summarise(own_txt = paste(coalesce(owner_name, ""), coalesce(disclosing_party_name, ""), collapse = " | "), .groups = "drop"),
    by = "matter_id", relationship = "one-to-one"
  ) |>
  mutate(full_blob = paste(coalesce(developer_entity, ""), coalesce(fil_txt, ""), coalesce(own_txt, ""), sep = " | "))

dev_grp_hits <- lapply(seq_len(nrow(dev_group_rules)), function(r) {
  hits <- grepl(dev_group_rules$pattern[r], matter_blobs$full_blob, ignore.case = TRUE, perl = TRUE)
  if (!any(hits)) return(tibble())
  tibble(
    matter_id = matter_blobs$matter_id[hits],
    developer_group = dev_group_rules$developer_group[r]
  )
}) |>
  bind_rows() |>
  distinct(matter_id, developer_group)

dev_group_entities <- dev_grp_hits |>
  mutate(
    entity_source = "parent_developer_group",
    role_category = "parent_developer",
    canonical_name = developer_group,
    canonical_norm = gsub("[^a-z0-9]+", " ", tolower(developer_group)) |> str_squish(),
    is_tax_credit_syndicator_or_bank = FALSE,
    raw_names_matched = developer_group,
    n_raw_rows = 1L,
    max_ownership_pct = NA_real_,
    max_fee_amount = NA_real_
  ) |>
  select(
    matter_id, role_category, canonical_name, canonical_norm, entity_source,
    is_tax_credit_syndicator_or_bank, raw_names_matched, n_raw_rows, max_ownership_pct, max_fee_amount
  )

# --- 5. Standardize Beneficial Owners & Named Human Executives (Flagging LIHTC Banks/Syndicators) ---
bank_synd_re <- "(?i)bank\\s+of\\s+america|citibank|citigroup|citicorp|jpmorgan|chase|royal\\s+bank|\\brbc\\b|u\\.?\\s*s\\.?\\s*bancorp|u\\.?\\s*s\\.?\\s*bank|bmo|harris\\s+n\\.?a\\.?|wells\\s+fargo|national\\s+equity\\s+fund|\\bnef\\b|nefac|enterprise\\s+community|raymond\\s+james|stratford|richman|hudson\\s+housing|cibc|northern\\s+trust|wintrust|fifth\\s+third|\\bpnc\\b|goldman\\s+sachs|keybank|\\bcrea\\b|alliant|aegon|boston\\s+capital|cinnaire|stifel|cabrera\\s+capital\\s+markets|zions\\s+bancorp|seaway\\s+bank|associated\\s+bank|huntington\\s+national|lisc\\b|local\\s+initiative\\s+support|mercantile|first\\s+midwest"

# Normalize human names to clean "First Last" canonical form while keeping entity names suffix-cleaned
normalize_owner_canonical <- function(owner_norm_vec, owner_name_vec, party_kind_vec) {
  out <- character(length(owner_norm_vec))
  for (k in seq_along(owner_norm_vec)) {
    if (identical(party_kind_vec[k], "individual")) {
      # Strip trailing parenthetical notes and suffixes (Jr, Sr, II, III, Esq, CPA)
      s <- gsub("\\b(?:jr|sr|ii|iii|iv|esq|cpa|md|phd|rsm|individual|an|as|trustee|of|the|estate)\\b", " ", owner_norm_vec[k], perl = TRUE)
      toks <- strsplit(str_squish(s), " ")[[1]]
      toks <- toks[nchar(toks) >= 2L]
      if (length(toks) >= 2L && length(toks) <= 4L) {
        out[k] <- str_to_title(paste(toks[1], toks[length(toks)]))
      } else {
        out[k] <- owner_name_vec[k]
      }
    } else {
      s <- gsub("\\b(?:llc|llp|lp|inc|pc|pllc|ltd|corp|corporation|co|company|the)\\b", " ", owner_norm_vec[k], perl = TRUE)
      s <- str_squish(s)
      out[k] <- if (nzchar(s)) str_to_title(s) else owner_name_vec[k]
    }
  }
  out
}

owners_flagged <- eds_owners |>
  mutate(
    canonical_name = normalize_owner_canonical(owner_norm, owner_name, party_kind),
    canonical_norm = gsub("[^a-z0-9]+", " ", tolower(canonical_name)) |> str_squish(),
    row_is_bank_synd = grepl(bank_synd_re, coalesce(disclosing_party_name, ""), perl = TRUE) |
      grepl(bank_synd_re, coalesce(owner_name, ""), perl = TRUE),
    has_dp_name = !is.na(disclosing_party_name) & nzchar(trimws(disclosing_party_name))
  ) |>
  filter(
    nchar(canonical_norm) >= 3L,
    !(canonical_norm %in% c("general partner", "managing member", "sole member", "board member", "executive director", "vice president", "real estate", "limited partner"))
  )

# Propagate bank/syndicator flag across an individual's filings when >=50% of their non-blank
# disclosing_party_name packets belong to an institutional LIHTC syndicator or bank (e.g. NEF, U.S. Bancorp).
person_bank_lookup <- owners_flagged |>
  filter(party_kind == "individual", has_dp_name) |>
  group_by(canonical_norm) |>
  summarise(
    person_bank_share = mean(row_is_bank_synd),
    .groups = "drop"
  )

owner_entities <- owners_flagged |>
  left_join(person_bank_lookup, by = "canonical_norm", relationship = "many-to-one") |>
  mutate(
    is_tax_credit_syndicator_or_bank = row_is_bank_synd | coalesce(person_bank_share >= 0.5, FALSE),
    role_category = case_when(
      party_kind == "individual" & !is.na(ownership_pct) ~ "beneficial_owner_individual",
      party_kind == "individual" ~ "officer_director_individual",
      !is.na(ownership_pct) ~ "beneficial_owner_entity",
      TRUE ~ "controlling_entity"
    )
  ) |>
  group_by(matter_id, role_category, canonical_name, canonical_norm) |>
  summarise(
    entity_source = "beneficial_owner_or_officer",
    is_tax_credit_syndicator_or_bank = any(is_tax_credit_syndicator_or_bank),
    raw_names_matched = paste(sort(unique(owner_name)), collapse = "; "),
    n_raw_rows = n(),
    max_ownership_pct = if (any(is.finite(ownership_pct))) max(ownership_pct[is.finite(ownership_pct)]) else NA_real_,
    max_fee_amount = NA_real_,
    .groups = "drop"
  )

# --- 6. Combine Unified Standardized Entity Table ---
rda_eds_entities_std <- bind_rows(ret_entities, dev_group_entities, owner_entities) |>
  inner_join(
    select(deals, matter_id, record_number, file_year, passed_flag, is_rda_amendment, ward, alderman, tif_district, tif_amount),
    by = "matter_id", relationship = "many-to-one"
  ) |>
  arrange(file_year, record_number, entity_source, role_category, canonical_norm) |>
  mutate(entity_link_id = paste0(matter_id, "::E", row_number())) |>
  select(
    entity_link_id, matter_id, record_number, file_year, passed_flag, is_rda_amendment,
    entity_source, role_category, canonical_name, canonical_norm,
    is_tax_credit_syndicator_or_bank, raw_names_matched, n_raw_rows,
    max_ownership_pct, max_fee_amount, ward, alderman, tif_district, tif_amount
  )

stopifnot(!anyDuplicated(rda_eds_entities_std$entity_link_id))

# --- 7. Build 1-Row-Per-RDA Deal Network Table ---
# Determine which parent developer groups are repeat players (>=2 passed original RDAs)
repeat_dev_groups <- dev_grp_hits |>
  inner_join(select(deals, matter_id, passed_flag, is_rda_amendment), by = "matter_id", relationship = "many-to-one") |>
  filter(passed_flag, !is_rda_amendment) |>
  count(developer_group, name = "n_passed_orig_rdas") |>
  filter(n_passed_orig_rdas >= 2L) |>
  pull(developer_group)

primary_dev_by_matter <- dev_grp_hits |>
  group_by(matter_id) |>
  summarise(
    developer_group = paste(sort(unique(developer_group)), collapse = "; "),
    is_repeat_developer_group = any(developer_group %in% repeat_dev_groups),
    .groups = "drop"
  )

pick_primary_retained <- function(df, role_val, col_name) {
  df |>
    filter(entity_source == "retained_party", role_category == role_val) |>
    group_by(matter_id) |>
    summarise(
      !!col_name := first(canonical_name[order(-coalesce(max_fee_amount, 0), canonical_name)]),
      .groups = "drop"
    )
}

human_dev_owners_by_matter <- rda_eds_entities_std |>
  filter(
    entity_source == "beneficial_owner_or_officer",
    role_category %in% c("beneficial_owner_individual", "officer_director_individual"),
    !is_tax_credit_syndicator_or_bank
  ) |>
  group_by(matter_id) |>
  summarise(
    n_human_developer_owners = n_distinct(canonical_norm),
    human_developer_owners = paste(head(sort(unique(canonical_name)), 10L), collapse = "; "),
    .groups = "drop"
  )

lobbyist_by_matter <- rda_eds_entities_std |>
  filter(entity_source == "retained_party", role_category == "lobbyist") |>
  group_by(matter_id) |>
  summarise(
    has_disclosed_lobbyist = TRUE,
    disclosed_lobbyists = paste(sort(unique(canonical_name)), collapse = "; "),
    .groups = "drop"
  )

rda_eds_deal_network <- deals |>
  left_join(primary_dev_by_matter, by = "matter_id", relationship = "one-to-one") |>
  left_join(pick_primary_retained(rda_eds_entities_std, "attorney", "primary_attorney"), by = "matter_id", relationship = "one-to-one") |>
  left_join(pick_primary_retained(rda_eds_entities_std, "consultant_tif", "primary_consultant"), by = "matter_id", relationship = "one-to-one") |>
  left_join(pick_primary_retained(rda_eds_entities_std, "architect", "primary_architect"), by = "matter_id", relationship = "one-to-one") |>
  left_join(pick_primary_retained(rda_eds_entities_std, "general_contractor", "primary_eds_gc"), by = "matter_id", relationship = "one-to-one") |>
  left_join(select(eds_gc, matter_id, best_ordinance_gc), by = "matter_id", relationship = "one-to-one") |>
  left_join(lobbyist_by_matter, by = "matter_id", relationship = "one-to-one") |>
  left_join(human_dev_owners_by_matter, by = "matter_id", relationship = "one-to-one") |>
  mutate(
    is_repeat_developer_group = coalesce(is_repeat_developer_group, FALSE),
    has_disclosed_lobbyist = coalesce(has_disclosed_lobbyist, FALSE),
    n_human_developer_owners = coalesce(n_human_developer_owners, 0L)
  ) |>
  select(
    matter_id, record_number, file_year, passed_flag, is_rda_amendment, parent_matter_id,
    introduction_date, final_action_date, legislative_days, is_substitute,
    ward, alderman, tif_district, portal_project_name, developer_entity,
    tif_amount, total_project_cost, affordable_units, residential_units,
    n_post_amendments, had_cap_increase, had_deadline_ext,
    delay_days_actual_vs_scheduled, clean_single_phase_timeline,
    has_eds, developer_group, is_repeat_developer_group,
    primary_attorney, primary_consultant, primary_architect, primary_eds_gc, best_ordinance_gc,
    has_disclosed_lobbyist, disclosed_lobbyists,
    n_human_developer_owners, human_developer_owners
  ) |>
  arrange(file_year, record_number)

stopifnot(nrow(rda_eds_deal_network) == nrow(deals), !anyDuplicated(rda_eds_deal_network$matter_id))

# --- 8. Passed-Only Descriptive Summary Table of Repeat Firms & Developer Groups ---
summarise_network_group <- function(df) {
  df |>
    group_by(entity_source, role_category, canonical_name) |>
    summarise(
      passed_rdas = n_distinct(matter_id),
      passed_orig_rdas = n_distinct(matter_id[!is_rda_amendment]),
      n_wards = n_distinct(ward[!is.na(ward)]),
      top_alderman = {
        a <- alderman[!is.na(alderman)]
        if (length(a) == 0L) NA_character_ else names(sort(table(a), decreasing = TRUE))[1]
      },
      top_alderman_n = {
        a <- alderman[!is.na(alderman)]
        if (length(a) == 0L) 0L else as.integer(max(table(a)))
      },
      alderman_known_n = sum(!is.na(alderman)),
      top_alderman_share = if_else(alderman_known_n > 0L, round(top_alderman_n / alderman_known_n, 3), NA_real_),
      median_tif_m = if (any(is.finite(tif_amount) & tif_amount > 0)) round(median(tif_amount[is.finite(tif_amount) & tif_amount > 0]) / 1e6, 2) else NA_real_,
      total_orig_tif_m = round(sum(tif_amount[!is_rda_amendment & is.finite(tif_amount) & tif_amount > 0]) / 1e6, 1),
      median_fee_k = if (any(is.finite(max_fee_amount))) round(median(max_fee_amount[is.finite(max_fee_amount)]) / 1e3, 1) else NA_real_,
      substitute_rate = round(mean(is_substitute, na.rm = TRUE), 3),
      amendment_rate_all = if (sum(!is_rda_amendment) > 0L) round(mean(n_post_amendments[!is_rda_amendment] > 0L), 3) else NA_real_,
      orig_rdas_2010_2020 = sum(!is_rda_amendment & file_year <= 2020L),
      amendment_rate_2010_2020 = if (sum(!is_rda_amendment & file_year <= 2020L) > 0L) {
        round(mean(n_post_amendments[!is_rda_amendment & file_year <= 2020L] > 0L), 3)
      } else {
        NA_real_
      },
      affordable_share = round(mean(coalesce(affordable_units, 0) > 0), 3),
      median_leg_days = if (any(is.finite(legislative_days) & legislative_days >= 0)) round(median(legislative_days[is.finite(legislative_days) & legislative_days >= 0]), 1) else NA_real_,
      n_clean_delay = sum(!is_rda_amendment & clean_single_phase_timeline & is.finite(delay_days_actual_vs_scheduled)),
      median_build_delay_months = if (sum(!is_rda_amendment & clean_single_phase_timeline & is.finite(delay_days_actual_vs_scheduled)) > 0L) {
        round(median(delay_days_actual_vs_scheduled[!is_rda_amendment & clean_single_phase_timeline & is.finite(delay_days_actual_vs_scheduled)]) / 30.44, 1)
      } else {
        NA_real_
      },
      .groups = "drop"
    ) |>
    filter(passed_rdas >= 2L)
}

desc_eds_network_summary <- rda_eds_entities_std |>
  filter(passed_flag, entity_source %in% c("retained_party", "parent_developer_group")) |>
  left_join(
    select(
      rda_eds_deal_network, matter_id, is_substitute, legislative_days, affordable_units,
      n_post_amendments, delay_days_actual_vs_scheduled, clean_single_phase_timeline
    ),
    by = "matter_id", relationship = "many-to-one"
  ) |>
  summarise_network_group() |>
  mutate(summary_key = paste(entity_source, role_category, canonical_name, sep = "::")) |>
  arrange(entity_source, desc(passed_rdas), desc(total_orig_tif_m)) |>
  select(summary_key, everything())

stopifnot(!anyDuplicated(desc_eds_network_summary$summary_key))

cat(sprintf(
  "Standardized EDS entities: %d entity-RDA links (%d retained, %d parent dev groups, %d owners/officers; %d flagged bank/syndicator).\n",
  nrow(rda_eds_entities_std),
  sum(rda_eds_entities_std$entity_source == "retained_party"),
  sum(rda_eds_entities_std$entity_source == "parent_developer_group"),
  sum(rda_eds_entities_std$entity_source == "beneficial_owner_or_officer"),
  sum(rda_eds_entities_std$is_tax_credit_syndicator_or_bank)
))
cat(sprintf(
  "Deal network table: %d post-2010 RDAs (%d passed; %d with EDS; %d linked to repeat developer groups).\n",
  nrow(rda_eds_deal_network),
  sum(rda_eds_deal_network$passed_flag),
  sum(rda_eds_deal_network$has_eds),
  sum(rda_eds_deal_network$passed_flag & rda_eds_deal_network$is_repeat_developer_group)
))
cat(sprintf("Summary table: %d repeat firms & parent developer groups (>=2 passed RDAs).\n", nrow(desc_eds_network_summary)))

SaveData(rda_eds_entities_std, "entity_link_id", "../output/rda_eds_entities_standardized.parquet")
SaveData(rda_eds_deal_network, "matter_id", "../output/rda_eds_deal_network.parquet")
SaveData(desc_eds_network_summary, "summary_key", "../output/desc_eds_network_summary.csv")
