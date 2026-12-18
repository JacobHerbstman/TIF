# setwd("tasks/link_tif_lobbying_contributions/code")
# Combines Chicago Board of Ethics lobbyist links and ISBE campaign contribution links into:
#   1. tif_deal_political_connections.parquet - 1 row per post-2010 private RDA (299 rows; key: matter_id)
#   2. desc_tif_lobbying_by_alderman.csv      - Passed-only lobbying intensity & top firm/lobbyist by alderman
#   3. desc_tif_donations_summary.csv         - Passed-only deduplicated (receipt-level) donation breakdown
#      by source, donor channel, recipient role, and timing window relative to RDA intro/passage
#
# NOTE: Every aggregate dollar figure in desc_tif_donations_summary.csv deduplicates on the unique
# underlying contribution record (receipt_id for ISBE; contrib_record_key for Board of Ethics) so
# multi-RDA developers and repeat law firms are NEVER double-counted across deals. Per-deal columns
# in tif_deal_political_connections.parquet describe each deal's own linked network (so do not sum
# per-deal columns across deals for citywide totals).
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

deals <- arrow::read_parquet("../input/rda_eds_deal_network.parquet") |> as_tibble()
client_links <- arrow::read_parquet("../output/tif_lobbyist_client_links.parquet") |> as_tibble()
act_links <- arrow::read_parquet("../output/tif_lobbying_activity_links.parquet") |> as_tibble()
comp_links <- arrow::read_parquet("../output/tif_lobbyist_compensation_links.parquet") |> as_tibble()
lob_contrib <- arrow::read_parquet("../output/tif_lobbyist_contribution_links.parquet") |> as_tibble()
isbe_links <- arrow::read_parquet("../output/tif_isbe_contribution_links.parquet") |> as_tibble()

# --- 1. Deal-Level Lobbying Rollup (299 post-2010 private RDAs) ---
lob_reg_by_matter <- client_links |>
  group_by(matter_id) |>
  summarise(
    has_registered_lobbyist_any_year = TRUE,
    has_registered_lobbyist_pm2y = any(in_deal_window_pm2y),
    has_direct_lobbyist_any_year = any(!is_parent_group_match),
    has_direct_lobbyist_pm2y = any(!is_parent_group_match & in_deal_window_pm2y),
    n_lobbyists_pm2y = n_distinct(lobbyist_person_norm[in_deal_window_pm2y]),
    n_direct_lobbyists_pm2y = n_distinct(lobbyist_person_norm[in_deal_window_pm2y & !is_parent_group_match]),
    n_lobbying_firms_pm2y = n_distinct(na.omit(employer_std[in_deal_window_pm2y])),
    top_lobbying_firms_pm2y = paste(head(names(sort(table(employer_std[in_deal_window_pm2y]), decreasing = TRUE)), 4L), collapse = "; "),
    top_lobbyists_pm2y = paste(head(names(sort(table(str_to_title(lobbyist_person_norm[in_deal_window_pm2y])), decreasing = TRUE)), 5L), collapse = "; "),
    .groups = "drop"
  ) |>
  mutate(
    top_lobbying_firms_pm2y = na_if(top_lobbying_firms_pm2y, ""),
    top_lobbyists_pm2y = na_if(top_lobbyists_pm2y, "")
  )

act_by_matter <- act_links |>
  group_by(matter_id) |>
  summarise(
    n_activity_rows_pm2y = sum(in_deal_window_pm2y),
    n_activity_tif_mention_any = sum(is_explicit_tif_mention),
    n_activity_tif_mention_pm2y = sum(is_explicit_tif_mention & in_deal_window_pm2y),
    lobbied_city_council_pm2y = any(in_deal_window_pm2y & agency_group %in% c("City Council / Aldermen", "City Council Committees")),
    lobbied_dpd_or_housing_pm2y = any(in_deal_window_pm2y & agency_group %in% c("DPD (Planning & Dev)", "HED / Dept of Housing")),
    lobbied_mayor_pm2y = any(in_deal_window_pm2y & agency_group == "Mayor's Office"),
    lobbied_zoning_or_plan_pm2y = any(in_deal_window_pm2y & agency_group %in% c("Zoning Committee", "Zoning Board of Appeals", "Plan Commission")),
    lobbied_finance_pm2y = any(in_deal_window_pm2y & agency_group == "Finance / Budget"),
    lobbied_law_dept_pm2y = any(in_deal_window_pm2y & agency_group == "Law Department"),
    .groups = "drop"
  )

# Compensation rollup: deduplicate within each matter on comp_record_key before summing!
comp_by_matter <- comp_links |>
  filter(in_deal_window_pm2y) |>
  distinct(matter_id, comp_record_key, is_parent_group_match, compensation_amount) |>
  group_by(matter_id) |>
  summarise(
    lobby_comp_direct_pm2y = sum(compensation_amount[!is_parent_group_match], na.rm = TRUE),
    lobby_comp_all_pm2y = sum(compensation_amount, na.rm = TRUE),
    .groups = "drop"
  )

# --- 2. Deal-Level Board of Ethics Lobbyist Contribution Rollup ---
# Keep in-window (-24m to +12m), require the lobbyist was registered for the deal within +/- 2y,
# and deduplicate on boec_firm_dedup_key so same-day same-firm bundles (verified against ISBE to be
# one shared firm check reported by multiple lobbyists) are never double-counted.
boec_win <- c("pre_24m", "during_council", "post_12m")
boec_by_matter <- lob_contrib |>
  filter(lob_in_deal_window_pm2y, timing_window %in% boec_win) |>
  distinct(matter_id, boec_firm_dedup_key, recipient_role_for_deal, timing_window, amount, is_firm_or_pac_note) |>
  group_by(matter_id) |>
  summarise(
    boec_lob_gave_own_ald_win = any(recipient_role_for_deal == "own_ward_alderman"),
    boec_lob_gave_own_ald_pre24m = any(recipient_role_for_deal == "own_ward_alderman" & timing_window == "pre_24m"),
    boec_lob_gave_finance_chair_win = any(recipient_role_for_deal == "finance_chair"),
    boec_lob_gave_zoning_chair_win = any(recipient_role_for_deal == "zoning_chair"),
    boec_lob_gave_mayor_win = any(recipient_role_for_deal == "mayor"),
    boec_lob_amt_own_ald_win = sum(amount[recipient_role_for_deal == "own_ward_alderman"], na.rm = TRUE),
    boec_lob_amt_finance_chair_win = sum(amount[recipient_role_for_deal == "finance_chair"], na.rm = TRUE),
    boec_lob_amt_zoning_chair_win = sum(amount[recipient_role_for_deal == "zoning_chair"], na.rm = TRUE),
    boec_lob_amt_other_ald_win = sum(amount[recipient_role_for_deal == "other_alderman"], na.rm = TRUE),
    boec_lob_amt_own_ward_org_win = sum(amount[recipient_role_for_deal == "own_ward_org"], na.rm = TRUE),
    boec_lob_amt_mayor_win = sum(amount[recipient_role_for_deal == "mayor"], na.rm = TRUE),
    .groups = "drop"
  )

# --- 3. Deal-Level ISBE Campaign Contribution Rollup (High-Confidence, Non-Bank) ---
# Separate "developer side" (human owners/officers + developer entities/parent groups) from
# "retained firms / PACs" and "hired lobbyists / lobbying firms", excluding passive LIHTC banks.
# Also require in_deal_window_entity == TRUE (always TRUE for EDS actors; +/-2y for hired lobbyists).
isbe_hc <- isbe_links |>
  filter(
    is_high_confidence,
    !is_tax_credit_syndicator_or_bank,
    in_deal_window_entity,
    timing_window %in% boec_win,
    committee_role %in% c("personal_candidate_committee", "affiliated_pac", "ward_organization")
  ) |>
  mutate(
    is_dev_side = donor_channel %in% c("human_owner_or_officer", "developer_entity_or_group"),
    is_direct_dev_no_parent = donor_channel == "human_owner_or_officer" | match_tier == "o_tier1_exact_dev_entity",
    is_advisor_side = donor_channel %in% c("retained_firm_or_pac", "hired_lobbyist_person", "hired_lobbyist_firm"),
    is_personal_or_affil = committee_role %in% c("personal_candidate_committee", "affiliated_pac")
  )

# Deduplicate (matter_id, receipt_id) when combining across channels so a firm check appearing in
# both retained_firm_or_pac and hired_lobbyist_firm is counted once per deal!
isbe_by_matter_all <- isbe_hc |>
  filter(is_personal_or_affil) |>
  distinct(matter_id, receipt_id, recipient_role_for_deal, timing_window, amount) |>
  group_by(matter_id) |>
  summarise(
    isbe_any_gave_own_ald_win = any(recipient_role_for_deal == "own_ward_alderman"),
    isbe_any_gave_finance_chair_win = any(recipient_role_for_deal == "finance_chair"),
    isbe_any_gave_mayor_win = any(recipient_role_for_deal == "mayor"),
    isbe_any_amt_own_ald_win = sum(amount[recipient_role_for_deal == "own_ward_alderman"], na.rm = TRUE),
    isbe_any_amt_finance_chair_win = sum(amount[recipient_role_for_deal == "finance_chair"], na.rm = TRUE),
    isbe_any_amt_zoning_chair_win = sum(amount[recipient_role_for_deal == "zoning_chair"], na.rm = TRUE),
    isbe_any_amt_other_ald_win = sum(amount[recipient_role_for_deal == "other_alderman"], na.rm = TRUE),
    isbe_any_amt_mayor_win = sum(amount[recipient_role_for_deal == "mayor"], na.rm = TRUE),
    isbe_any_n_receipts_win = n(),
    .groups = "drop"
  )

isbe_by_matter_dev <- isbe_hc |>
  filter(is_personal_or_affil, is_dev_side) |>
  distinct(matter_id, receipt_id, recipient_role_for_deal, timing_window, amount, is_direct_dev_no_parent) |>
  group_by(matter_id) |>
  summarise(
    isbe_dev_gave_own_ald_win = any(recipient_role_for_deal == "own_ward_alderman"),
    isbe_dev_gave_own_ald_pre24m = any(recipient_role_for_deal == "own_ward_alderman" & timing_window == "pre_24m"),
    isbe_dev_gave_finance_chair_win = any(recipient_role_for_deal == "finance_chair"),
    isbe_dev_gave_mayor_win = any(recipient_role_for_deal == "mayor"),
    isbe_dev_amt_own_ald_win = sum(amount[recipient_role_for_deal == "own_ward_alderman"], na.rm = TRUE),
    isbe_dev_amt_own_ald_pre24m = sum(amount[recipient_role_for_deal == "own_ward_alderman" & timing_window == "pre_24m"], na.rm = TRUE),
    isbe_dev_amt_finance_chair_win = sum(amount[recipient_role_for_deal == "finance_chair"], na.rm = TRUE),
    isbe_dev_amt_zoning_chair_win = sum(amount[recipient_role_for_deal == "zoning_chair"], na.rm = TRUE),
    isbe_dev_amt_other_ald_win = sum(amount[recipient_role_for_deal == "other_alderman"], na.rm = TRUE),
    isbe_dev_amt_mayor_win = sum(amount[recipient_role_for_deal == "mayor"], na.rm = TRUE),
    isbe_dev_amt_own_ald_direct_only = sum(amount[recipient_role_for_deal == "own_ward_alderman" & is_direct_dev_no_parent], na.rm = TRUE),
    .groups = "drop"
  )

isbe_by_matter_adv <- isbe_hc |>
  filter(is_personal_or_affil, is_advisor_side) |>
  distinct(matter_id, receipt_id, recipient_role_for_deal, amount) |>
  group_by(matter_id) |>
  summarise(
    isbe_adv_gave_own_ald_win = any(recipient_role_for_deal == "own_ward_alderman"),
    isbe_adv_amt_own_ald_win = sum(amount[recipient_role_for_deal == "own_ward_alderman"], na.rm = TRUE),
    isbe_adv_amt_finance_chair_win = sum(amount[recipient_role_for_deal == "finance_chair"], na.rm = TRUE),
    isbe_adv_amt_mayor_win = sum(amount[recipient_role_for_deal == "mayor"], na.rm = TRUE),
    .groups = "drop"
  )

isbe_by_matter_worg <- isbe_hc |>
  filter(committee_role == "ward_organization", recipient_role_for_deal == "own_ward_org") |>
  distinct(matter_id, receipt_id, amount) |>
  group_by(matter_id) |>
  summarise(isbe_any_amt_own_ward_org_win = sum(amount, na.rm = TRUE), .groups = "drop")

deal_conn <- deals |>
  mutate(in_active_lobbyist_window = file_year >= 2014L) |>
  left_join(lob_reg_by_matter, by = "matter_id", relationship = "one-to-one") |>
  left_join(act_by_matter, by = "matter_id", relationship = "one-to-one") |>
  left_join(comp_by_matter, by = "matter_id", relationship = "one-to-one") |>
  left_join(boec_by_matter, by = "matter_id", relationship = "one-to-one") |>
  left_join(isbe_by_matter_all, by = "matter_id", relationship = "one-to-one") |>
  left_join(isbe_by_matter_dev, by = "matter_id", relationship = "one-to-one") |>
  left_join(isbe_by_matter_adv, by = "matter_id", relationship = "one-to-one") |>
  left_join(isbe_by_matter_worg, by = "matter_id", relationship = "one-to-one") |>
  mutate(
    across(where(is.logical), ~ coalesce(.x, FALSE)),
    across(
      c(
        starts_with("n_lobby"), starts_with("n_direct_"), starts_with("n_activity_"),
        isbe_any_n_receipts_win
      ),
      ~ coalesce(as.integer(.x), 0L)
    ),
    across(
      c(starts_with("lobby_comp_"), starts_with("boec_lob_amt_"), starts_with("isbe_any_amt_"),
        starts_with("isbe_dev_amt_"), starts_with("isbe_adv_amt_")),
      ~ coalesce(.x, 0)
    ),
    # Set own-ward donation booleans to NA when ward/alderman is unknown so we never treat missing ward as "did not give"!
    across(
      c(boec_lob_gave_own_ald_win, boec_lob_gave_own_ald_pre24m,
        isbe_any_gave_own_ald_win, isbe_dev_gave_own_ald_win,
        isbe_dev_gave_own_ald_pre24m, isbe_adv_gave_own_ald_win),
      ~ if_else(is.na(ward) | is.na(alderman), NA, .x)
    ),
    # Set 2014+ Board of Ethics activity/comp/contrib to NA for 2010-2013 RDAs so they aren't misread as zeros!
    # (ISBE covers 2005-2026, so isbe_* columns are fully observed for all 2010-2026 RDAs.)
    across(
      c(starts_with("n_activity_"), starts_with("lobbied_"), starts_with("lobby_comp_"),
        starts_with("boec_lob_")),
      ~ if_else(in_active_lobbyist_window, .x, NA)
    )
  )

stopifnot(nrow(deal_conn) == nrow(deals), !anyDuplicated(deal_conn$matter_id))
SaveData(deal_conn, "matter_id", "../output/tif_deal_political_connections.parquet", compression = "zstd")

# --- 4. Descriptive Table A: Lobbying & Own-Ward Giving by Alderman (Passed-Only, Known Ward) ---
passed_ward <- deal_conn |> filter(passed_flag, !is.na(alderman), !is.na(ward))

top_firm_by_ald <- client_links |>
  filter(passed_flag, in_deal_window_pm2y, !is.na(alderman), !is.na(employer_std)) |>
  distinct(alderman, matter_id, portal_project_name, employer_std) |>
  group_by(alderman, employer_std) |>
  summarise(
    n_rdas = n_distinct(matter_id),
    n_projects = n_distinct(coalesce(portal_project_name, matter_id)),
    .groups = "drop"
  ) |>
  arrange(alderman, desc(n_projects), desc(n_rdas), employer_std) |>
  group_by(alderman) |>
  summarise(
    top_lobbying_firm = first(employer_std),
    top_firm_rdas = first(n_rdas),
    top_firm_projects = first(n_projects),
    .groups = "drop"
  )

top_lob_by_ald <- client_links |>
  filter(passed_flag, in_deal_window_pm2y, !is.na(alderman), nzchar(lobbyist_person_norm)) |>
  distinct(alderman, matter_id, portal_project_name, lobbyist_person_norm) |>
  group_by(alderman, lobbyist_person_norm) |>
  summarise(
    n_rdas = n_distinct(matter_id),
    n_projects = n_distinct(coalesce(portal_project_name, matter_id)),
    .groups = "drop"
  ) |>
  arrange(alderman, desc(n_projects), desc(n_rdas), lobbyist_person_norm) |>
  group_by(alderman) |>
  summarise(
    top_individual_lobbyist = str_to_title(first(lobbyist_person_norm)),
    top_lobbyist_rdas = first(n_rdas),
    top_lobbyist_projects = first(n_projects),
    .groups = "drop"
  )

desc_ald <- passed_ward |>
  group_by(alderman) |>
  summarise(
    wards = paste(sort(unique(ward)), collapse = ","),
    n_passed_rdas = n(),
    n_distinct_projects = n_distinct(coalesce(portal_project_name, record_number)),
    n_passed_rdas_2014p = sum(in_active_lobbyist_window),
    total_tif_m = round(sum(tif_amount, na.rm = TRUE) / 1e6, 2),
    n_with_lobbyist_pm2y = sum(has_registered_lobbyist_pm2y),
    pct_with_lobbyist_pm2y = round(100 * mean(has_registered_lobbyist_pm2y), 1),
    n_with_direct_lobbyist_pm2y = sum(has_direct_lobbyist_pm2y),
    n_with_explicit_tif_act_2014p = sum(coalesce(n_activity_tif_mention_pm2y, 0L) > 0L & in_active_lobbyist_window),
    n_dev_gave_own_ald_win = sum(isbe_dev_gave_own_ald_win, na.rm = TRUE),
    pct_dev_gave_own_ald_win = round(100 * mean(isbe_dev_gave_own_ald_win, na.rm = TRUE), 1),
    n_adv_gave_own_ald_win = sum(isbe_adv_gave_own_ald_win, na.rm = TRUE),
    pct_adv_gave_own_ald_win = round(100 * mean(isbe_adv_gave_own_ald_win, na.rm = TRUE), 1),
    n_any_gave_own_ald_win = sum(isbe_any_gave_own_ald_win, na.rm = TRUE),
    pct_any_gave_own_ald_win = round(100 * mean(isbe_any_gave_own_ald_win, na.rm = TRUE), 1),
    .groups = "drop"
  ) |>
  left_join(top_firm_by_ald, by = "alderman", relationship = "one-to-one") |>
  left_join(top_lob_by_ald, by = "alderman", relationship = "one-to-one") |>
  arrange(desc(n_passed_rdas), desc(total_tif_m))

SaveData(desc_ald, "alderman", "../output/desc_tif_lobbying_by_alderman.csv")

# --- 5. Descriptive Table B: Deduplicated Receipt-Level Donation Summary (Passed-Only) ---
# For each unique (source, donor_channel, recipient_role_for_deal, timing_window), deduplicate on
# receipt_id / contrib_record_key so repeat firms aren't counted 20 times!
isbe_sum <- isbe_links |>
  filter(
    passed_flag,
    is_high_confidence,
    !is_tax_credit_syndicator_or_bank,
    in_deal_window_entity
  ) |>
  distinct(donor_channel, recipient_role_for_deal, timing_window, receipt_id, amount) |>
  group_by(donor_channel, recipient_role_for_deal, timing_window) |>
  summarise(
    source = "ISBE",
    n_unique_receipts = n(),
    total_dollars = round(sum(amount, na.rm = TRUE), 2),
    median_dollars = round(median(amount, na.rm = TRUE), 2),
    .groups = "drop"
  )

boec_sum <- lob_contrib |>
  filter(passed_flag, lob_in_deal_window_pm2y) |>
  distinct(recipient_role_for_deal, timing_window, boec_firm_dedup_key, amount) |>
  group_by(recipient_role_for_deal, timing_window) |>
  summarise(
    source = "BoardOfEthics_Lobbyists",
    donor_channel = "hired_lobbyist_person",
    n_unique_receipts = n(),
    total_dollars = round(sum(amount, na.rm = TRUE), 2),
    median_dollars = round(median(amount, na.rm = TRUE), 2),
    .groups = "drop"
  )

desc_don <- bind_rows(isbe_sum, boec_sum) |>
  select(source, donor_channel, recipient_role_for_deal, timing_window, n_unique_receipts, total_dollars, median_dollars) |>
  arrange(source, donor_channel, desc(total_dollars))

SaveData(
  desc_don,
  c("source", "donor_channel", "recipient_role_for_deal", "timing_window"),
  "../output/desc_tif_donations_summary.csv"
)

cat(sprintf(
  "Built deal-level political connections (%d rows), alderman summary (%d aldermen), and donation summary (%d cells).\n",
  nrow(deal_conn), nrow(desc_ald), nrow(desc_don)
))
