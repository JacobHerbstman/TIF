# setwd("tasks/describe_tif_phase1/code")
# Phase 1 strictly descriptive summary tables and audit diagnostics across the four core TIF Parquet tables
# and their links to Chicago rezoning filings and aldermanic zoning strictness measures.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

matters <- arrow::read_parquet("../input/elms_tif_matters.parquet")
actions <- arrow::read_parquet("../input/elms_tif_actions.parquet")
parsed <- arrow::read_parquet("../input/elms_tif_amendment_parsed.parquet")
journals <- arrow::read_parquet("../input/journal_tif_ordinances.parquet")
portal <- arrow::read_parquet("../input/portal_tif_crosswalk.parquet")
elms_portal <- arrow::read_parquet("../input/tif_elms_portal_links.parquet")
journal_portal <- arrow::read_parquet("../input/tif_journal_portal_links.parquet")
cross_era_parents <- arrow::read_parquet("../input/tif_elms_to_journal_parent_links.parquet")
tif_rez <- arrow::read_parquet("../input/tif_rezoning_links.parquet")
dist_ward <- arrow::read_parquet("../input/tif_district_ward_overlap.parquet")
proj_timelines <- arrow::read_parquet("../input/tif_project_timelines.parquet")
sweeps_dy <- arrow::read_parquet("../input/tif_sweeps_district_year.parquet")
alderman_terms <- read_csv("../input/chicago_alderman_terms.csv", show_col_types = FALSE)
zoning_measures <- read_csv("../input/alderman_zoning_measures.csv", show_col_types = FALSE)
rezoning_filings <- read_csv("../input/rezoning_filings.csv",
  col_types = cols(id = col_character(), introduction_date = col_date(), .default = col_character()))

# --- 1. Master coverage & match-rate audit table ---
rda_iga_portal <- filter(portal, portal_source == "funded_rda_iga")
rda_iga_post2010 <- filter(rda_iga_portal, era == "2010_present_elms")
rda_iga_1990_2010 <- filter(rda_iga_portal, era == "1990_2010_pre_elms")
rda_iga_pre1990 <- filter(rda_iga_portal, era == "pre_1990")
econ_portal <- filter(portal, portal_source == "economic_development")
sbif_portal <- filter(portal, portal_source == "sbif")

audit_rows <- tribble(
  ~section, ~metric, ~value, ~denominator, ~share,
  "eLMS", "total_tif_matters", nrow(matters), NA_integer_, NA_real_,
  "eLMS", "tif_ordinances", sum(matters$type == "Ordinance"), nrow(matters), mean(matters$type == "Ordinance"),
  "eLMS", "private_rda_matters", sum(matters$spending_channel == "private_rda"), nrow(matters), mean(matters$spending_channel == "private_rda"),
  "eLMS", "public_iga_matters", sum(matters$spending_channel == "public_iga"), nrow(matters), mean(matters$spending_channel == "public_iga"),
  "eLMS", "sbif_matters", sum(matters$spending_channel == "sbif"), nrow(matters), mean(matters$spending_channel == "sbif"),
  "eLMS", "tif_admin_or_plan_matters", sum(matters$spending_channel == "tif_admin_or_plan"), nrow(matters), mean(matters$spending_channel == "tif_admin_or_plan"),
  "eLMS", "total_legislative_actions", nrow(actions), NA_integer_, NA_real_,
  "eLMS", "in_flight_substitutes_all", sum(matters$is_substitute), nrow(matters), mean(matters$is_substitute),
  "eLMS", "in_flight_substitutes_private_rda", sum(matters$is_substitute & matters$spending_channel == "private_rda"),
    sum(matters$spending_channel == "private_rda"),
    mean(matters$is_substitute[matters$spending_channel == "private_rda"]),
  "RDA_Parser", "rda_ordinances_parsed", nrow(parsed), NA_integer_, NA_real_,
  "RDA_Parser", "parsed_with_embedded_text", sum(startsWith(parsed$text_method, "embedded_")), nrow(parsed), mean(startsWith(parsed$text_method, "embedded_")),
  "RDA_Parser", "parsed_with_ocr", sum(startsWith(parsed$text_method, "ocr_")), nrow(parsed), mean(startsWith(parsed$text_method, "ocr_")),
  "RDA_Parser", "rda_with_scheduled_completion_date", sum(!is.na(parsed$scheduled_completion_date)), nrow(parsed), mean(!is.na(parsed$scheduled_completion_date)),
  "RDA_Parser", "rda_originals_with_scheduled_completion_date", sum(!parsed$is_rda_amendment & !is.na(parsed$scheduled_completion_date)),
    sum(!parsed$is_rda_amendment), mean(!is.na(parsed$scheduled_completion_date[!parsed$is_rda_amendment])),
  "RDA_Parser", "rda_amendments_identified", sum(parsed$is_rda_amendment), nrow(parsed), mean(parsed$is_rda_amendment),
  "RDA_Parser", "rda_amendments_resolved_to_elms_parent", sum(parsed$is_rda_amendment & !is.na(parsed$parent_matter_id)),
    sum(parsed$is_rda_amendment), mean(!is.na(parsed$parent_matter_id[parsed$is_rda_amendment])),
  "RDA_Parser", "rda_amendments_with_pre2010_parent", sum(parsed$parent_match_method %in% "predates_elms_2010"),
    sum(parsed$is_rda_amendment), mean(parsed$parent_match_method[parsed$is_rda_amendment] %in% "predates_elms_2010"),
  "RDA_Parser", "rda_parsed_with_addresses", sum(lengths(parsed$property_addresses) > 0L), nrow(parsed), mean(lengths(parsed$property_addresses) > 0L),
  "RDA_Parser", "rda_parsed_with_pins", sum(lengths(parsed$pins) > 0L), nrow(parsed), mean(lengths(parsed$pins) > 0L),
  "RDA_Parser", "rda_amendments_with_old_and_new_cap", sum(parsed$is_rda_amendment & !is.na(parsed$old_tif_cap) & !is.na(parsed$new_tif_cap)),
    sum(parsed$is_rda_amendment), mean(!is.na(parsed$old_tif_cap[parsed$is_rda_amendment]) & !is.na(parsed$new_tif_cap[parsed$is_rda_amendment])),
  "RDA_Parser", "rda_amendments_with_cap_change_vs_parent", sum(parsed$is_rda_amendment & !is.na(parsed$cap_change_vs_parent)),
    sum(parsed$is_rda_amendment), mean(!is.na(parsed$cap_change_vs_parent[parsed$is_rda_amendment])),
  "RDA_Parser", "rda_amendments_with_new_completion_date", sum(parsed$is_rda_amendment & !is.na(parsed$new_completion_date)),
    sum(parsed$is_rda_amendment), mean(!is.na(parsed$new_completion_date[parsed$is_rda_amendment])),
  "RDA_Parser", "rda_amendments_with_ext_days_vs_parent", sum(parsed$is_rda_amendment & !is.na(parsed$ext_days_vs_parent)),
    sum(parsed$is_rda_amendment), mean(!is.na(parsed$ext_days_vs_parent[parsed$is_rda_amendment])),
  "RDA_Parser", "rda_amendments_deferring_to_exhibit", sum(parsed$defers_terms_to_exhibit),
    sum(parsed$is_rda_amendment), mean(parsed$defers_terms_to_exhibit[parsed$is_rda_amendment]),
  "Portal", "funded_rda_iga_total", nrow(rda_iga_portal), NA_integer_, NA_real_,
  "Portal", "funded_rda_iga_pre1990", nrow(rda_iga_pre1990), nrow(rda_iga_portal), nrow(rda_iga_pre1990) / nrow(rda_iga_portal),
  "Portal", "funded_rda_iga_1990_2010", nrow(rda_iga_1990_2010), nrow(rda_iga_portal), nrow(rda_iga_1990_2010) / nrow(rda_iga_portal),
  "Portal", "funded_rda_iga_2010_present", nrow(rda_iga_post2010), nrow(rda_iga_portal), nrow(rda_iga_post2010) / nrow(rda_iga_portal),
  "Portal", "funded_rda_iga_2010_linked_to_elms", sum(rda_iga_post2010$n_linked_elms_matters > 0L),
    nrow(rda_iga_post2010), mean(rda_iga_post2010$n_linked_elms_matters > 0L),
  "Portal", "economic_development_linked_to_elms", sum(econ_portal$n_linked_elms_matters > 0L),
    nrow(econ_portal), mean(econ_portal$n_linked_elms_matters > 0L),
  "Portal", "funded_rda_iga_linked_to_rezoning_any", sum(rda_iga_portal$n_linked_rezonings_all > 0L),
    nrow(rda_iga_portal), mean(rda_iga_portal$n_linked_rezonings_all > 0L),
  "Portal", "funded_rda_iga_linked_to_rezoning_3yr", sum(rda_iga_portal$n_linked_rezonings_3yr > 0L),
    nrow(rda_iga_portal), mean(rda_iga_portal$n_linked_rezonings_3yr > 0L),
  "Portal", "funded_private_rda_linked_to_rezoning_3yr",
    sum(rda_iga_portal$spending_channel == "private_rda" & rda_iga_portal$n_linked_rezonings_3yr > 0L),
    sum(rda_iga_portal$spending_channel == "private_rda"),
    mean(rda_iga_portal$n_linked_rezonings_3yr[rda_iga_portal$spending_channel == "private_rda"] > 0L),
  "Portal", "elms_rda_linked_to_rezoning_3yr",
    n_distinct(tif_rez$tif_id[tif_rez$tif_source == "elms_rda" & tif_rez$within_3yr_window]),
    nrow(parsed),
    n_distinct(tif_rez$tif_id[tif_rez$tif_source == "elms_rda" & tif_rez$within_3yr_window]) / nrow(parsed),
  "Portal", "sbif_grants_total", nrow(sbif_portal), NA_integer_, NA_real_,
  "Portal", "sbif_grants_linked_to_rezoning_3yr", sum(sbif_portal$n_linked_rezonings_3yr > 0L),
    nrow(sbif_portal), mean(sbif_portal$n_linked_rezonings_3yr > 0L),
  "Ward_TIF", "tif_districts_single_ward_2015_map",
    sum(dist_ward$is_single_ward_tif[dist_ward$map_year == 2015L]),
    sum(dist_ward$map_year == 2015L),
    mean(dist_ward$is_single_ward_tif[dist_ward$map_year == 2015L]),
  "Ward_TIF", "tif_districts_multi_ward_2015_map",
    sum(!dist_ward$is_single_ward_tif[dist_ward$map_year == 2015L]),
    sum(dist_ward$map_year == 2015L),
    mean(!dist_ward$is_single_ward_tif[dist_ward$map_year == 2015L]),
  "Pre2010_Journals", "journal_tif_items_total_1984_2010_excl_dec2010", sum(!(journals$overlaps_elms_window %in% TRUE)), NA_integer_, NA_real_,
  "Timelines", "unique_projects_total", nrow(proj_timelines), NA_integer_, NA_real_,
  "Timelines", "projects_with_prospective_scheduled_completion",
    sum(!is.na(proj_timelines$implied_scheduled_completion_date) & !(proj_timelines$is_retroactive_pre_approval_completion %in% TRUE)),
    nrow(proj_timelines),
    mean(!is.na(proj_timelines$implied_scheduled_completion_date) & !(proj_timelines$is_retroactive_pre_approval_completion %in% TRUE)),
  "Timelines", "projects_retroactive_pre_approval_completion",
    sum(proj_timelines$is_retroactive_pre_approval_completion %in% TRUE),
    nrow(proj_timelines), mean(proj_timelines$is_retroactive_pre_approval_completion %in% TRUE),
  "Timelines", "projects_with_valid_portal_coc", sum(!is.na(proj_timelines$actual_completion_date)),
    nrow(proj_timelines), mean(!is.na(proj_timelines$actual_completion_date)),
  "Timelines", "projects_with_implausible_coc_flagged", sum(!is.na(proj_timelines$coc_date_implausible_flag)),
    nrow(proj_timelines), mean(!is.na(proj_timelines$coc_date_implausible_flag)),
  "Timelines", "projects_with_both_sched_and_coc", sum(!is.na(proj_timelines$delay_days_actual_vs_scheduled)),
    nrow(proj_timelines), mean(!is.na(proj_timelines$delay_days_actual_vs_scheduled)),
  "Timelines", "projects_clean_single_phase_timeline", sum(proj_timelines$clean_single_phase_timeline, na.rm = TRUE),
    nrow(proj_timelines), mean(proj_timelines$clean_single_phase_timeline, na.rm = TRUE),
  "Timelines", "projects_with_payout_closeout_2017_2025", sum(!is.na(proj_timelines$payout_closeout_transition_year)),
    nrow(proj_timelines), mean(!is.na(proj_timelines$payout_closeout_transition_year)),
  "Sweeps", "sweeps_district_years_total_panel_2001_2025", nrow(sweeps_dy), NA_integer_, NA_real_,
  "Sweeps", "sweeps_district_years_recorded_2008_2025", sum(!is.na(sweeps_dy$surplus_distributed)),
    nrow(sweeps_dy), mean(!is.na(sweeps_dy$surplus_distributed)),
  "Sweeps", "sweeps_district_years_discretionary_nonzero", sum(sweeps_dy$is_discretionary_swept %in% TRUE),
    sum(!is.na(sweeps_dy$surplus_distributed)),
    mean(sweeps_dy$is_discretionary_swept[!is.na(sweeps_dy$surplus_distributed)] %in% TRUE),
  "Sweeps", "sweeps_district_years_closeout_nonzero", sum(sweeps_dy$is_expiration_or_termination_closeout %in% TRUE),
    sum(!is.na(sweeps_dy$surplus_distributed)),
    mean(sweeps_dy$is_expiration_or_termination_closeout[!is.na(sweeps_dy$surplus_distributed)] %in% TRUE),
  "Annual_Payments", "annual_report_site_rows_located",
    sum(portal$portal_source == "annual_report_project" & !portal$is_district_level & !is.na(portal$ward)),
    sum(portal$portal_source == "annual_report_project" & !portal$is_district_level),
    mean(!is.na(portal$ward[portal$portal_source == "annual_report_project" & !portal$is_district_level])),
  "Annual_Payments", "annual_report_site_dollars_located",
    round(sum(portal$current_year_payments[portal$portal_source == "annual_report_project" & !portal$is_district_level & !is.na(portal$ward)], na.rm = TRUE)),
    round(sum(portal$current_year_payments[portal$portal_source == "annual_report_project" & !portal$is_district_level], na.rm = TRUE)),
    sum(portal$current_year_payments[portal$portal_source == "annual_report_project" & !portal$is_district_level & !is.na(portal$ward)], na.rm = TRUE) /
      sum(portal$current_year_payments[portal$portal_source == "annual_report_project" & !portal$is_district_level], na.rm = TRUE),
  "Annual_Payments", "annual_report_transit_corridor_dollars",
    round(sum(portal$current_year_payments[portal$portal_source == "annual_report_project" & portal$ward_source == "multi_ward_transit_corridor"], na.rm = TRUE)),
    round(sum(portal$current_year_payments[portal$portal_source == "annual_report_project"], na.rm = TRUE)),
    sum(portal$current_year_payments[portal$portal_source == "annual_report_project" & portal$ward_source == "multi_ward_transit_corridor"], na.rm = TRUE) /
      sum(portal$current_year_payments[portal$portal_source == "annual_report_project"], na.rm = TRUE),
  "Pre2010_Journals", "journal_committee_passages", sum(journals$legislative_stage == "committee_passage"),
    nrow(journals), mean(journals$legislative_stage == "committee_passage"),
  "Pre2010_Journals", "journal_introductions_referrals", sum(journals$legislative_stage == "introduction_referral"),
    nrow(journals), mean(journals$legislative_stage == "introduction_referral"),
  "Pre2010_Journals", "journal_private_rda_passages", sum(journals$legislative_stage == "committee_passage" & journals$spending_channel == "private_rda"),
    sum(journals$legislative_stage == "committee_passage"),
    mean(journals$spending_channel[journals$legislative_stage == "committee_passage"] == "private_rda"),
  "Pre2010_Journals", "journal_private_rda_substitutes", sum(journals$legislative_stage == "committee_passage" & journals$spending_channel == "private_rda" & journals$is_substitute),
    sum(journals$legislative_stage == "committee_passage" & journals$spending_channel == "private_rda"),
    mean(journals$is_substitute[journals$legislative_stage == "committee_passage" & journals$spending_channel == "private_rda"]),
  "Pre2010_Journals", "journal_rda_amendments", sum(journals$legislative_stage == "committee_passage" & journals$is_rda_amendment),
    sum(journals$legislative_stage == "committee_passage" & journals$spending_channel == "private_rda"),
    mean(journals$is_rda_amendment[journals$legislative_stage == "committee_passage" & journals$spending_channel == "private_rda"]),
  "Pre2010_Journals", "journal_passages_matched_to_intro", sum(journals$legislative_stage == "committee_passage" & !is.na(journals$days_intro_to_passage)),
    sum(journals$legislative_stage == "committee_passage"),
    mean(!is.na(journals$days_intro_to_passage[journals$legislative_stage == "committee_passage"])),
  "Pre2010_Journals", "pre2010_portal_projects_linked_to_journal",
    sum((rda_iga_portal$era %in% c("pre_1990", "1990_2010_pre_elms")) & rda_iga_portal$n_linked_journal_items > 0L),
    sum(rda_iga_portal$era %in% c("pre_1990", "1990_2010_pre_elms")),
    mean(rda_iga_portal$n_linked_journal_items[rda_iga_portal$era %in% c("pre_1990", "1990_2010_pre_elms")] > 0L),
  "Pre2010_Journals", "post2010_amendments_resolved_to_journal_parent",
    sum(!is.na(cross_era_parents$parent_journal_item_id)),
    nrow(cross_era_parents),
    mean(!is.na(cross_era_parents$parent_journal_item_id)),
  "Pre2010_Journals", "journal_rda_linked_to_rezoning_3yr",
    n_distinct(tif_rez$tif_id[tif_rez$tif_source == "journal_rda" & tif_rez$within_3yr_window]),
    sum(journals$legislative_stage == "committee_passage" & journals$spending_channel == "private_rda"),
    n_distinct(tif_rez$tif_id[tif_rez$tif_source == "journal_rda" & tif_rez$within_3yr_window]) /
      sum(journals$legislative_stage == "committee_passage" & journals$spending_channel == "private_rda")
)

SaveData(audit_rows, c("section", "metric"), "../output/desc_coverage_audit.csv")

# --- 2. Spending mix by year (eLMS ordinance counts + Portal site-level approved dollars & annual report payments) ---
elms_by_yr <- matters |>
  filter(type == "Ordinance", !is.na(file_year)) |>
  mutate(year = file_year) |>
  summarise(
    elms_ordinances = n(),
    elms_passed = sum(passed_flag, na.rm = TRUE),
    elms_substitutes = sum(is_substitute, na.rm = TRUE),
    .by = c(year, spending_channel)
  )

portal_site_by_yr <- portal |>
  filter(portal_source %in% c("funded_rda_iga", "sbif", "tifworks"), !is.na(report_year)) |>
  mutate(year = report_year) |>
  summarise(
    portal_site_projects = n(),
    portal_approved_dollars = sum(approved_amount, na.rm = TRUE),
    portal_total_project_cost = sum(total_project_cost, na.rm = TRUE),
    portal_affordable_units = sum(affordable_units, na.rm = TRUE),
    .by = c(year, spending_channel)
  )

annual_pay_by_yr <- portal |>
  filter(portal_source == "annual_report_project", !is.na(report_year)) |>
  mutate(year = report_year) |>
  summarise(
    annual_report_rows = n(),
    annual_report_current_payments = sum(current_year_payments, na.rm = TRUE),
    .by = c(year, spending_channel)
  )

journal_by_yr <- journals |>
  filter(legislative_stage == "committee_passage", !(overlaps_elms_window %in% TRUE), !is.na(year)) |>
  summarise(
    journal_passages = n(),
    journal_substitutes = sum(is_substitute, na.rm = TRUE),
    journal_rda_amendments = sum(is_rda_amendment, na.rm = TRUE),
    journal_rule14_recusals = sum(has_rule14_recusal, na.rm = TRUE),
    journal_med_lag_days = median(days_intro_to_passage, na.rm = TRUE),
    .by = c(year, spending_channel)
  )

spending_by_year <- full_join(journal_by_yr, elms_by_yr, by = c("year", "spending_channel"), relationship = "one-to-one") |>
  full_join(portal_site_by_yr, by = c("year", "spending_channel"), relationship = "one-to-one") |>
  full_join(annual_pay_by_yr, by = c("year", "spending_channel"), relationship = "one-to-one") |>
  filter(!is.na(year), year >= 1984L) |>
  arrange(year, spending_channel)

SaveData(spending_by_year, c("year", "spending_channel"), "../output/desc_spending_mix_by_year.csv")

# --- 3. Spending mix by alderman (parcel/site-level Portal projects & grants 1984-2026 + located annual payments) ---
alderman_site <- portal |>
  filter(portal_source %in% c("funded_rda_iga", "sbif", "tifworks"), !is_district_level, !is.na(alderman))

alderman_annual_pay <- portal |>
  filter(portal_source == "annual_report_project", !is.na(alderman)) |>
  summarise(
    annual_report_located_rows = n(),
    annual_report_actual_payments_2017_2025 = sum(current_year_payments, na.rm = TRUE),
    .by = alderman
  )

alderman_mix <- alderman_site |>
  summarise(
    n_total_projects = n(),
    n_private_rda = sum(spending_channel == "private_rda"),
    n_public_iga = sum(spending_channel == "public_iga"),
    n_sbif = sum(spending_channel == "sbif"),
    n_tifworks = sum(spending_channel == "tifworks"),
    dollars_total = sum(approved_amount, na.rm = TRUE),
    dollars_private_rda = sum(approved_amount[spending_channel == "private_rda"], na.rm = TRUE),
    dollars_public_iga = sum(approved_amount[spending_channel == "public_iga"], na.rm = TRUE),
    dollars_sbif = sum(approved_amount[spending_channel == "sbif"], na.rm = TRUE),
    dollars_tifworks = sum(approved_amount[spending_channel == "tifworks"], na.rm = TRUE),
    affordable_units_total = sum(affordable_units, na.rm = TRUE),
    first_project_year = min(report_year, na.rm = TRUE),
    last_project_year = max(report_year, na.rm = TRUE),
    wards_served = paste(sort(unique(ward)), collapse = ";"),
    .by = alderman
  ) |>
  left_join(alderman_annual_pay, by = "alderman", relationship = "one-to-one") |>
  mutate(
    share_dollars_private_rda = if_else(dollars_total > 0, dollars_private_rda / dollars_total, NA_real_),
    share_dollars_public_iga = if_else(dollars_total > 0, dollars_public_iga / dollars_total, NA_real_),
    share_dollars_sbif = if_else(dollars_total > 0, dollars_sbif / dollars_total, NA_real_)
  ) |>
  left_join(
    select(zoning_measures, alderman, years_in_office, applications_decided,
      stall_shrunk, delay_shrunk, downzoning_rate_shrunk),
    by = "alderman", relationship = "one-to-one"
  ) |>
  arrange(desc(dollars_total), alderman)

SaveData(alderman_mix, "alderman", "../output/desc_spending_mix_by_alderman.csv")

# --- 4. Legislative delays by spending channel & substitute / amendment status ---
q_safe <- function(x, p) {
  x <- x[is.finite(x) & x >= 0]
  if (length(x) == 0L) NA_real_ else as.numeric(quantile(x, probs = p, names = FALSE))
}
mean_safe <- function(x) {
  x <- x[is.finite(x) & x >= 0]
  if (length(x) == 0L) NA_real_ else mean(x)
}

ord_delays <- matters |>
  filter(type == "Ordinance") |>
  left_join(select(parsed, matter_id, is_rda_amendment), by = "matter_id", relationship = "one-to-one") |>
  mutate(
    subgroup = case_when(
      spending_channel == "private_rda" & is_rda_amendment %in% TRUE ~ "private_rda_amendment",
      spending_channel == "private_rda" ~ "private_rda_original",
      TRUE ~ spending_channel
    )
  ) |>
  summarise(
    n_ordinances = n(),
    n_passed = sum(passed_flag, na.rm = TRUE),
    n_failed = sum(failed_flag, na.rm = TRUE),
    share_passed = mean(passed_flag, na.rm = TRUE),
    share_substitute = mean(is_substitute, na.rm = TRUE),
    share_any_deferral_or_hold = mean(n_deferrals_or_holds > 0L, na.rm = TRUE),
    med_days_intro_to_comm = q_safe(days_intro_to_committee_rec[passed_flag], 0.5),
    p75_days_intro_to_comm = q_safe(days_intro_to_committee_rec[passed_flag], 0.75),
    med_days_intro_to_final = q_safe(days_intro_to_final[passed_flag], 0.5),
    mean_days_intro_to_final = mean_safe(days_intro_to_final[passed_flag]),
    p75_days_intro_to_final = q_safe(days_intro_to_final[passed_flag], 0.75),
    p90_days_intro_to_final = q_safe(days_intro_to_final[passed_flag], 0.9),
    .by = c(subgroup, is_substitute)
  ) |>
  arrange(subgroup, is_substitute)

SaveData(ord_delays, c("subgroup", "is_substitute"), "../output/desc_legislative_delays.csv")

# --- 5. Amendment sequence & change-type breakdown ---
amend_change_counts <- parsed |>
  filter(is_rda_amendment) |>
  select(matter_id, amendment_sequence, is_substitute, passed_flag, change_types,
    old_tif_cap, new_tif_cap, cap_change_vs_parent, old_completion_date, new_completion_date,
    ext_days_vs_parent, defers_terms_to_exhibit) |>
  mutate(
    has_deadline_extension = vapply(change_types, function(x) "deadline_extension" %in% x, logical(1)),
    has_cap_increase = vapply(change_types, function(x) "subsidy_cap_increase" %in% x, logical(1)),
    has_cap_decrease = vapply(change_types, function(x) "subsidy_cap_decrease" %in% x, logical(1)),
    has_scope_or_unit_change = vapply(change_types, function(x) "scope_or_unit_change" %in% x, logical(1)),
    has_transfer_or_assignment = vapply(change_types, function(x) "transfer_or_assignment" %in% x, logical(1)),
    has_default_or_termination = vapply(change_types, function(x) "default_or_termination" %in% x, logical(1))
  ) |>
  summarise(
    n_ordinances = n(),
    n_passed = sum(passed_flag, na.rm = TRUE),
    n_in_flight_substitute = sum(is_substitute, na.rm = TRUE),
    n_deadline_extension = sum(has_deadline_extension),
    n_subsidy_cap_increase = sum(has_cap_increase),
    n_subsidy_cap_decrease = sum(has_cap_decrease),
    n_scope_or_unit_change = sum(has_scope_or_unit_change),
    n_transfer_or_assignment = sum(has_transfer_or_assignment),
    n_default_or_termination = sum(has_default_or_termination),
    n_parsed_old_new_cap = sum(!is.na(old_tif_cap) & !is.na(new_tif_cap)),
    n_cap_change_vs_parent = sum(!is.na(cap_change_vs_parent)),
    n_parsed_new_completion_date = sum(!is.na(new_completion_date)),
    n_ext_days_vs_parent = sum(!is.na(ext_days_vs_parent)),
    n_defers_to_exhibit = sum(defers_terms_to_exhibit),
    .by = amendment_sequence
  ) |>
  arrange(desc(n_ordinances))

SaveData(amend_change_counts, "amendment_sequence", "../output/desc_amendments_summary.csv")

# --- 6. Zoning + TIF overlap summary (within 3-year window & overall) ---
overlap_summary <- tif_rez |>
  left_join(
    select(portal, tif_id = portal_record_id, approved_amount, total_project_cost, affordable_units),
    by = "tif_id", relationship = "many-to-one"
  ) |>
  mutate(window = if_else(within_3yr_window, "within_3yr", "outside_3yr")) |>
  summarise(
    n_links = n(),
    n_unique_tif_records = n_distinct(tif_id),
    n_unique_rezonings = n_distinct(rezoning_id),
    share_pd = mean(!is.na(rezoning_planned_development)),
    share_upzone = mean(rezoning_direction == "up", na.rm = TRUE),
    share_to_pd = mean(rezoning_direction == "to_planned_development", na.rm = TRUE),
    share_passed_rezoning = mean(rezoning_outcome == "passed", na.rm = TRUE),
    n_with_aro_answer = sum(aro_answer %in% c("yes", "no")),
    share_aro_yes = mean(aro_answer == "yes", na.rm = TRUE),
    med_days_rezoning_intro_to_tif = median(days_rezoning_intro_to_tif, na.rm = TRUE),
    med_rezoning_days_to_passage = median(rezoning_days_to_passage, na.rm = TRUE),
    med_dwelling_units = median(rezoning_dwelling_units, na.rm = TRUE),
    mean_alderman_stall_shrunk = mean(alderman_stall_shrunk, na.rm = TRUE),
    mean_alderman_downzoning_shrunk = mean(alderman_downzoning_rate_shrunk, na.rm = TRUE),
    .by = c(tif_source, tif_spending_channel, window)
  ) |>
  arrange(tif_source, tif_spending_channel, window)

SaveData(overlap_summary, c("tif_source", "tif_spending_channel", "window"), "../output/desc_tif_rezoning_overlap.csv")

# --- 7. Pre-2010 Council Journals legislative summary (1984-2010, strictly excluding >= Dec 1, 2010 eLMS overlap) ---
pre2010_summary <- journals |>
  filter(!(overlaps_elms_window %in% TRUE)) |>
  summarise(
    n_passages = sum(legislative_stage == "committee_passage"),
    n_introductions = sum(legislative_stage == "introduction_referral"),
    n_city_land_sales = sum(legislative_stage == "committee_passage" & is_city_land_sale),
    n_substitutes = sum(legislative_stage == "committee_passage" & is_substitute),
    share_substitute = mean(is_substitute[legislative_stage == "committee_passage"]),
    n_rda_amendments = sum(legislative_stage == "committee_passage" & is_rda_amendment),
    n_passed_floor_vote = sum(legislative_stage == "committee_passage" & passed_flag %in% TRUE),
    n_committee_rec_only = sum(legislative_stage == "committee_passage" & council_action_status == "committee_rec_only"),
    n_with_yeas = sum(legislative_stage == "committee_passage" & !is.na(yeas_count)),
    n_contested_votes = sum(legislative_stage == "committee_passage" & !is.na(nays_count) & nays_count > 0L),
    n_rule14_recusals = sum(legislative_stage == "committee_passage" & has_rule14_recusal),
    n_matched_intro = sum(legislative_stage == "committee_passage" & !is.na(days_intro_to_passage)),
    med_days_intro_to_passage = median(days_intro_to_passage[legislative_stage == "committee_passage"], na.rm = TRUE),
    mean_days_intro_to_passage = mean(days_intro_to_passage[legislative_stage == "committee_passage"], na.rm = TRUE),
    p75_days_intro_to_passage = as.numeric(quantile(days_intro_to_passage[legislative_stage == "committee_passage"], 0.75, na.rm = TRUE)),
    n_stated_cap = sum(legislative_stage == "committee_passage" & !is.na(stated_tif_cap)),
    n_scheduled_comp_date = sum(legislative_stage == "committee_passage" & !is.na(scheduled_completion_date)),
    .by = spending_channel
  ) |>
  arrange(desc(n_passages))

SaveData(pre2010_summary, "spending_channel", "../output/desc_pre2010_journals_summary.csv")

# --- 8. Proposed vs. Actual Project Timelines Summary (1984-2026; strictly 1 row per unique project, Portal COC only) ---
timelines_summary <- proj_timelines |>
  summarise(
    n_projects = n(),
    n_with_proposal_review = sum(!is.na(proposal_review_date)),
    n_with_prospective_sched = sum(!is.na(implied_scheduled_completion_date) & !(is_retroactive_pre_approval_completion %in% TRUE)),
    n_retroactive_pre_approval = sum(is_retroactive_pre_approval_completion %in% TRUE),
    n_with_explicit_sched_date = sum(scheduled_completion_source %in% c("explicit_rda_calendar_date", "explicit_rda_month_end") & !(is_retroactive_pre_approval_completion %in% TRUE)),
    n_with_valid_portal_coc = sum(!is.na(actual_completion_date)),
    n_with_implausible_coc_flagged = sum(!is.na(coc_date_implausible_flag)),
    n_with_payout_closeout_2017_2025 = sum(!is.na(payout_closeout_transition_year)),
    n_with_both_sched_and_coc = sum(!is.na(delay_days_actual_vs_scheduled)),
    n_multiphase_or_prior_done_with_both = sum(!is.na(delay_days_actual_vs_scheduled) & !(clean_single_phase_timeline %in% TRUE)),
    share_ontime_all_coc = mean(completed_on_time, na.rm = TRUE),
    med_delay_mo_all_coc = median(delay_months_actual_vs_scheduled, na.rm = TRUE),
    mean_delay_mo_all_coc = mean(delay_months_actual_vs_scheduled, na.rm = TRUE),
    p75_delay_mo_all_coc = as.numeric(quantile(delay_months_actual_vs_scheduled, 0.75, na.rm = TRUE)),
    n_clean_single_phase = sum(clean_single_phase_timeline %in% TRUE),
    share_ontime_clean_single_phase = mean(completed_on_time[clean_single_phase_timeline %in% TRUE], na.rm = TRUE),
    med_delay_mo_clean_single_phase = median(delay_months_actual_vs_scheduled[clean_single_phase_timeline %in% TRUE], na.rm = TRUE),
    mean_delay_mo_clean_single_phase = mean(delay_months_actual_vs_scheduled[clean_single_phase_timeline %in% TRUE], na.rm = TRUE),
    p75_delay_mo_clean_single_phase = as.numeric(quantile(delay_months_actual_vs_scheduled[clean_single_phase_timeline %in% TRUE], 0.75, na.rm = TRUE)),
    n_with_deadline_ext_amendment = sum(has_deadline_extension, na.rm = TRUE),
    .by = c(era, spending_channel)
  ) |>
  arrange(era, spending_channel)

SaveData(timelines_summary, c("era", "spending_channel"), "../output/desc_project_timelines_summary.csv")

# --- 9. Timeline Sample-Selection Diagnostic (all unique private RDAs across 4 coverage cells) ---
priv_unique <- proj_timelines |> filter(spending_channel == "private_rda")
timeline_selection <- priv_unique |>
  mutate(
    has_sched = !is.na(implied_scheduled_completion_date) & !(is_retroactive_pre_approval_completion %in% TRUE),
    has_coc = !is.na(actual_completion_date),
    approval_year = as.integer(format(coalesce(council_passed_date, cdc_date), "%Y")),
    coverage_group = case_when(
      has_sched & has_coc ~ "1_both_sched_and_coc",
      has_sched & !has_coc ~ "2_sched_only_no_coc",
      !has_sched & has_coc ~ "3_coc_only_no_sched",
      TRUE ~ "4_neither_sched_nor_coc"
    )
  ) |>
  summarise(
    n_projects = n(),
    share_of_private_rdas = n() / nrow(priv_unique),
    med_approval_year = median(approval_year, na.rm = TRUE),
    p25_approval_year = as.numeric(quantile(approval_year, 0.25, na.rm = TRUE)),
    p75_approval_year = as.numeric(quantile(approval_year, 0.75, na.rm = TRUE)),
    share_pre2010 = mean(era %in% c("pre_1990", "1990_2010_pre_elms")),
    share_post2010 = mean(era == "2010_present_elms"),
    share_post2021 = mean(approval_year >= 2021L, na.rm = TRUE),
    med_approved_tif_amount = median(approved_amount, na.rm = TRUE),
    mean_approved_tif_amount = mean(approved_amount, na.rm = TRUE),
    share_has_affordable_units = mean(!is.na(affordable_units_covenant) & affordable_units_covenant > 0L),
    share_linked_to_legislation = mean(!is.na(linked_elms_record_number) | !is.na(linked_journal_item_id)),
    share_linked_to_rezoning_3yr = mean(n_linked_rezonings_3yr > 0L, na.rm = TRUE),
    n_distinct_aldermen = n_distinct(alderman[!is.na(alderman)]),
    mean_alderman_stall_shrunk = mean(alderman_stall_shrunk, na.rm = TRUE),
    .by = coverage_group
  ) |>
  arrange(coverage_group)

SaveData(timeline_selection, "coverage_group", "../output/desc_timeline_selection_audit.csv")
cat("Phase 1 descriptive summary tables complete.\n")
