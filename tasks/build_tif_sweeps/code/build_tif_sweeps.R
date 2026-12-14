# setwd("tasks/build_tif_sweeps/code")
# Harmonizes Chicago annual TIF surplus distributions ("TIF sweeps") and fund balances across
# 2001-2014 (Socrata pner-h2in + hz8p-ewk5) and 2017-2025 (Socrata qm7s-3ctt), linking each
# district-year to contemporaneous historical ward overlaps (1998/2003/2015/2023) and aldermen.
#
# Key institutional safeguards:
#   - 2001-2007: pner-h2in records zero "Distributions to Taxing Districts" rows (balances and
#     revenues only). Surplus columns are explicitly NA (never coded as 0 or "complete").
#   - 2008-2010: pner-h2in has sparse pre-systematic distribution records (1 row in 2008=$0,
#     1 row in 2009=$76,395, 0 rows in 2010); flagged separately from 2011+ systematic sweeps.
#   - 2015-2016: Chicago Data Portal omits these two annual-report years. Kept explicitly NA with
#     ZERO hard-coded numbers in code (visible provenance only).
#   - Expiration/termination closeouts vs. discretionary active-TIF sweeps are separated explicitly
#     using fund zero-out (ending_balance <= $1,000 & >= 99% of available balance distributed) plus
#     2012-2014 termination/expiration dates from tif_status_eligibility + tif_boundaries_inactive.
#   - Dual mayoral attribution: mayor_declaring_budget (fall t-1 budget cycle that declares FY t
#     surplus: FY2019 = Emanuel budget, FY2023 = Lightfoot budget, FY2011 = Daley/Emanuel transition)
#     alongside mayor_in_office_july1.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

norm_tif_ref <- function(x) {
  m <- str_extract(toupper(coalesce(as.character(x), "")), "[0-9]{1,3}")
  if_else(!is.na(m), sprintf("T-%03d", as.integer(m)), NA_character_)
}

# Chicago declares annual TIF surpluses in the autumn (Oct-Nov) budget of year t-1 for fiscal year t.
# FY2011 ($263.2M) reflects both Mayor Daley's Fall 2010 FY2011 budget ($180M) and Mayor Emanuel's
# May-Oct 2011 actions (Calumet/Cermak + supplemental 2011 surplus). FY2019 was declared in Emanuel's
# Nov 2018 budget; FY2023 was declared in Lightfoot's Nov 2022 budget.
mayor_declaring_budget_for_fy <- function(yr) {
  case_when(
    yr <= 2010L ~ "Daley (<=FY2010)",
    yr == 2011L ~ "Daley/Emanuel Transition (FY2011)",
    yr <= 2019L ~ "Emanuel (FY2012-FY2019)",
    yr <= 2023L ~ "Lightfoot (FY2020-FY2023)",
    TRUE ~ "Johnson (FY2024-FY2025)"
  )
}

mayor_in_office_july1_for_fy <- function(yr) {
  case_when(
    yr <= 2010L ~ "Daley",
    yr <= 2018L ~ "Emanuel",
    yr <= 2022L ~ "Lightfoot",
    TRUE ~ "Johnson"
  )
}

# --- 1. Historical 2001-2014 TIF Sources/Uses (pner-h2in) + Balances (hz8p-ewk5) ---
su_raw <- read_csv("../input/tif_funding_sources_uses_1998_2014.csv", col_types = cols(.default = col_character()), show_col_types = FALSE) |>
  janitor::clean_names() |>
  transmute(
    tif_number = norm_tif_ref(tif_number),
    tif_district_su = trimws(tifnamel),
    report_year = suppressWarnings(as.integer(fy)),
    type = trimws(type),
    amount = suppressWarnings(as.numeric(amount))
  ) |>
  filter(!is.na(tif_number), !is.na(report_year), report_year >= 2001L, report_year <= 2014L)

su_wide <- su_raw |>
  group_by(tif_number, report_year) |>
  summarise(
    tif_district_su = first(na.omit(tif_district_su)),
    # Distributions to Taxing Districts are stored as negative outflows in pner-h2in -> flip to positive dollars swept
    surplus_distributed_raw = sum(-amount[type == "Distributions to Taxing Districts"], na.rm = TRUE),
    total_revenues = sum(amount[type %in% c("Revenues", "Other Funding Sources")], na.rm = TRUE),
    total_expenditures = sum(-amount[type %in% c("Expenditures", "Other Uses")], na.rm = TRUE),
    transfers_net = sum(amount[type == "Transfers"], na.rm = TRUE),
    .groups = "drop"
  )

bal_wide <- read_csv("../input/tif_balances_2001_2014.csv", col_types = cols(.default = col_character()), show_col_types = FALSE) |>
  janitor::clean_names() |>
  transmute(
    tif_number = norm_tif_ref(tif_ref),
    tif_district_bal = trimws(tif_name),
    report_year = suppressWarnings(as.integer(fiscal_year)),
    balance = trimws(balance),
    amount = suppressWarnings(as.numeric(amount))
  ) |>
  filter(!is.na(tif_number), !is.na(report_year)) |>
  group_by(tif_number, report_year) |>
  summarise(
    tif_district_bal = first(na.omit(tif_district_bal)),
    beginning_balance = sum(amount[balance == "Beginning Balance"], na.rm = TRUE),
    ending_balance = sum(amount[balance == "Ending Balance"], na.rm = TRUE),
    .groups = "drop"
  )

panel_01_14 <- full_join(bal_wide, su_wide, by = c("tif_number", "report_year"), relationship = "one-to-one") |>
  transmute(
    tif_number,
    report_year,
    tif_district = coalesce(tif_district_bal, tif_district_su),
    source_dataset = "portal_pner_hz8p_2001_2014",
    sweep_data_status = case_when(
      report_year <= 2007L ~ "balances_only_sweeps_not_recorded",
      report_year <= 2010L ~ "pre_systematic_sweeps_sparse_reporting",
      TRUE ~ "complete_portal_district_panel"
    ),
    beginning_balance = coalesce(beginning_balance, NA_real_),
    property_tax_increment = NA_real_,
    total_revenues = coalesce(total_revenues, 0),
    total_expenditures = coalesce(total_expenditures, 0),
    transfers_net = coalesce(transfers_net, 0),
    # 2001-2007 have zero "Distributions to Taxing Districts" rows in pner-h2in -> explicitly NA (not 0)
    surplus_distributed = if_else(report_year <= 2007L, NA_real_, pmax(0, coalesce(surplus_distributed_raw, 0))),
    ending_balance = coalesce(ending_balance, NA_real_),
    designated_project_costs = NA_real_,
    undesignated_surplus_deficit = NA_real_
  )

# --- 2. Modern 2017-2025 Special Tax Allocation Fund (qm7s-3ctt) ---
panel_17_25 <- read_csv("../input/tif_special_tax_allocation_fund.csv", col_types = cols(.default = col_character()), show_col_types = FALSE) |>
  janitor::clean_names() |>
  transmute(
    tif_number = norm_tif_ref(tif_number),
    report_year = suppressWarnings(as.integer(report_year)),
    tif_district = trimws(tif_district),
    source_dataset = "portal_qm7s_2017_2025",
    sweep_data_status = "complete_portal_district_panel",
    beginning_balance = suppressWarnings(as.numeric(tax_allocation_fund_balance)),
    property_tax_increment = suppressWarnings(as.numeric(property_tax_increment_current)),
    total_revenues = coalesce(suppressWarnings(as.numeric(property_tax_increment_current)), 0) +
      coalesce(suppressWarnings(as.numeric(interest_current)), 0) +
      coalesce(suppressWarnings(as.numeric(land_building_current)), 0) +
      coalesce(suppressWarnings(as.numeric(bond_current)), 0) +
      coalesce(suppressWarnings(as.numeric(note_current)), 0) +
      coalesce(suppressWarnings(as.numeric(municipal_current)), 0) +
      coalesce(suppressWarnings(as.numeric(revenue_from_other_sources)), 0) +
      coalesce(suppressWarnings(as.numeric(revenue_from_private_sources)), 0),
    total_expenditures = coalesce(suppressWarnings(as.numeric(cash_expenses)), 0),
    transfers_net = coalesce(suppressWarnings(as.numeric(transfers_municipal)), 0),
    surplus_distributed = pmax(0, coalesce(suppressWarnings(as.numeric(distribution_of_surplus)), 0)),
    ending_balance = suppressWarnings(as.numeric(fund_balance)),
    designated_project_costs = suppressWarnings(as.numeric(amount_designated_project_costs)),
    undesignated_surplus_deficit = suppressWarnings(as.numeric(surplus_deficit))
  ) |>
  filter(!is.na(tif_number), !is.na(report_year)) |>
  group_by(tif_number, report_year) |>
  summarise(
    tif_district = first(tif_district),
    source_dataset = first(source_dataset),
    sweep_data_status = first(sweep_data_status),
    beginning_balance = first(beginning_balance),
    property_tax_increment = sum(property_tax_increment, na.rm = TRUE),
    total_revenues = sum(total_revenues, na.rm = TRUE),
    total_expenditures = sum(total_expenditures, na.rm = TRUE),
    transfers_net = sum(transfers_net, na.rm = TRUE),
    surplus_distributed = sum(surplus_distributed, na.rm = TRUE),
    ending_balance = last(ending_balance),
    designated_project_costs = last(designated_project_costs),
    undesignated_surplus_deficit = last(undesignated_surplus_deficit),
    .groups = "drop"
  )

# --- 3. Combine & enrich with TIF metadata (incl. inactive repeal/termination dates), ward overlaps, aldermen ---
tif_status <- read_csv("../input/tif_status_eligibility.csv", col_types = cols(.default = col_character()), show_col_types = FALSE) |>
  janitor::clean_names() |>
  transmute(
    tif_number = norm_tif_ref(ref_number),
    tif_status = status,
    designation_year = suppressWarnings(as.integer(substr(designation_date, 1L, 4L))),
    expiration_year = suppressWarnings(as.integer(substr(end_expiration_date, 1L, 4L)))
  ) |>
  filter(!is.na(tif_number)) |>
  distinct(tif_number, .keep_all = TRUE)

tif_inact_meta <- sf::st_read("../input/tif_boundaries_inactive.geojson", quiet = TRUE) |>
  sf::st_drop_geometry() |>
  janitor::clean_names() |>
  transmute(
    tif_number = norm_tif_ref(ref),
    inactive_type = as.character(type),
    inact_exp_yr = suppressWarnings(as.integer(substr(as.character(expiration), 1L, 4L))),
    inact_rep_yr = suppressWarnings(as.integer(substr(as.character(repealed_d), 1L, 4L))),
    inact_term_yr = suppressWarnings(as.integer(substr(as.character(terminate), 1L, 4L)))
  ) |>
  filter(!is.na(tif_number)) |>
  group_by(tif_number) |>
  summarise(
    inactive_type = first(na.omit(inactive_type)),
    inactive_expiration_year = if (all(is.na(inact_exp_yr))) NA_integer_ else min(inact_exp_yr, na.rm = TRUE),
    termination_or_repeal_year = {
      vals <- na.omit(c(inact_rep_yr, inact_term_yr))
      if (length(vals) == 0L) NA_integer_ else min(vals)
    },
    .groups = "drop"
  )

ward_overlap <- arrow::read_parquet("../input/tif_district_ward_overlap.parquet") |>
  rename(tif_number = tif_ref, ward_map_year = map_year)

alderman_terms <- read_csv(
  "../input/chicago_alderman_terms.csv",
  col_types = cols(ward = col_integer(), alderman = col_character(), start_date = col_date(), end_date = col_date())
)
alderman_strictness <- read_csv("../input/alderman_zoning_measures.csv", show_col_types = FALSE) |>
  select(alderman, alderman_stall_shrunk = stall_shrunk, alderman_delay_shrunk = delay_shrunk,
    alderman_downzoning_rate_shrunk = downzoning_rate_shrunk)

sweeps_dy <- bind_rows(panel_01_14, panel_17_25) |>
  left_join(tif_status, by = "tif_number", relationship = "many-to-one") |>
  left_join(tif_inact_meta, by = "tif_number", relationship = "many-to-one") |>
  mutate(
    tif_status = coalesce(tif_status, inactive_type),
    expiration_year = coalesce(expiration_year, inactive_expiration_year),
    mayor_declaring_budget = mayor_declaring_budget_for_fy(report_year),
    mayor_in_office_july1 = mayor_in_office_july1_for_fy(report_year),
    # Exact ward-map effective years evaluated at July 1 of FY (after May Council inaugurations)
    ward_map_year = case_when(
      is.na(report_year) ~ NA_integer_,
      report_year < 1987L ~ 1981L,
      report_year < 1995L ~ 1986L,
      report_year < 1999L ~ 1992L,
      report_year < 2003L ~ 1998L,
      report_year < 2015L ~ 2003L,
      report_year < 2023L ~ 2015L,
      TRUE ~ 2023L
    ),
    mid_year_date = as.Date(paste0(report_year, "-07-01")),
    is_swept = if_else(is.na(surplus_distributed), NA, surplus_distributed > 0),
    available_balance_pre_sweep = if_else(
      is.na(surplus_distributed),
      ending_balance,
      coalesce(ending_balance, 0) + surplus_distributed
    ),
    sweep_share_of_available_balance = if_else(
      !is.na(surplus_distributed) & !is.na(ending_balance) & available_balance_pre_sweep > 0,
      pmin(1, surplus_distributed / available_balance_pre_sweep),
      NA_real_
    ),
    # Closeout classification:
    #   (1) Full zero-balance closeout (2017-2025 qm7s-3ctt): ending_balance <= $1,000 AND >= 99% swept
    #       (Cleanly distinguishes true expirations/terminations from 35-year extended TIFs like Kinzie
    #        whose tif_status_eligibility end_expiration_date was never updated past 2022).
    #   (2) 2012-2014 final-year expiring/terminated district distribution (pner-h2in).
    is_zero_balance_closeout = (is_swept %in% TRUE) &
      !is.na(ending_balance) & ending_balance <= 1000 &
      !is.na(sweep_share_of_available_balance) & sweep_share_of_available_balance >= 0.99,
    earliest_inactive_end_yr = pmin(
      coalesce(termination_or_repeal_year, 9999L),
      coalesce(expiration_year, 9999L)
    ),
    is_final_year_expiring_2012_2014 = (report_year <= 2014L) & (is_swept %in% TRUE) &
      (tolower(coalesce(tif_status, "active")) != "active" | !is.na(termination_or_repeal_year)) &
      report_year >= earliest_inactive_end_yr,
    is_expiration_or_termination_closeout = case_when(
      is.na(surplus_distributed) ~ NA,
      is_zero_balance_closeout | is_final_year_expiring_2012_2014 ~ TRUE,
      TRUE ~ FALSE
    ),
    sweep_type = case_when(
      is.na(surplus_distributed) ~ NA_character_,
      surplus_distributed == 0 ~ "none",
      is_zero_balance_closeout ~ "expiration_or_termination_full_closeout",
      is_final_year_expiring_2012_2014 ~ "final_year_expiring_partial_distribution",
      TRUE ~ "discretionary_active_tif_sweep"
    ),
    surplus_discretionary = case_when(
      is.na(surplus_distributed) ~ NA_real_,
      sweep_type == "discretionary_active_tif_sweep" ~ surplus_distributed,
      TRUE ~ 0
    ),
    surplus_closeout = case_when(
      is.na(surplus_distributed) ~ NA_real_,
      is_expiration_or_termination_closeout %in% TRUE ~ surplus_distributed,
      TRUE ~ 0
    ),
    is_discretionary_swept = if_else(is.na(surplus_discretionary), NA, surplus_discretionary > 0),
    tif_age_years = if_else(!is.na(designation_year), report_year - designation_year, NA_integer_)
  ) |>
  select(-inactive_type, -inactive_expiration_year, -earliest_inactive_end_yr,
    -is_zero_balance_closeout, -is_final_year_expiring_2012_2014) |>
  left_join(
    select(ward_overlap, tif_number, ward_map_year, n_wards_overlapping, wards_list,
      ward_shares_list, primary_ward, primary_ward_area_share, is_single_ward_tif),
    by = c("tif_number", "ward_map_year"), relationship = "many-to-one"
  )

# Lookup primary alderman serving on July 1 of each report_year
prim_ald <- sweeps_dy |>
  filter(!is.na(primary_ward)) |>
  select(tif_number, report_year, ward = primary_ward, mid_year_date) |>
  inner_join(
    alderman_terms,
    by = join_by(ward, between(mid_year_date, start_date, end_date)),
    relationship = "many-to-one"
  ) |>
  select(tif_number, report_year, primary_alderman = alderman)

sweeps_dy <- sweeps_dy |>
  left_join(prim_ald, by = c("tif_number", "report_year"), relationship = "one-to-one") |>
  left_join(
    rename(alderman_strictness, primary_alderman = alderman),
    by = "primary_alderman", relationship = "many-to-one"
  ) |>
  select(-mid_year_date) |>
  arrange(report_year, tif_number)

stopifnot(!anyDuplicated(sweeps_dy[, c("tif_number", "report_year")]))
SaveData(sweeps_dy, c("tif_number", "report_year"), "../output/tif_sweeps_district_year.parquet")

# --- 4. Ward x Year & Alderman x Year Sweep Allocation (Area-Share + Single-Ward Robustness) ---
# Computes BOTH total distributions AND discretionary active-TIF sweeps (excluding expiration closeouts).
ward_share_rows <- sweeps_dy |>
  filter(!is.na(ward_shares_list), nzchar(ward_shares_list)) |>
  select(tif_number, report_year, sweep_data_status, mayor_declaring_budget, mayor_in_office_july1,
    ward_map_year, is_single_ward_tif,
    surplus_distributed, surplus_discretionary, surplus_closeout,
    ending_balance, available_balance_pre_sweep, property_tax_increment,
    total_revenues, total_expenditures, is_swept, is_discretionary_swept, ward_shares_list) |>
  tidyr::separate_rows(ward_shares_list, sep = ";") |>
  tidyr::separate_wider_delim(ward_shares_list, delim = ":", names = c("ward", "area_share")) |>
  mutate(
    ward = as.integer(ward),
    area_share = as.numeric(area_share),
    mid_year_date = as.Date(paste0(report_year, "-07-01"))
  )

sum_or_na <- function(x) if (all(is.na(x))) NA_real_ else sum(x, na.rm = TRUE)

sweeps_wy <- ward_share_rows |>
  group_by(ward, report_year, sweep_data_status, mayor_declaring_budget, mayor_in_office_july1, ward_map_year) |>
  summarise(
    n_tifs_overlapping = n_distinct(tif_number),
    n_tifs_swept_all = if (all(is.na(is_swept))) NA_integer_ else n_distinct(tif_number[is_swept %in% TRUE]),
    n_tifs_swept_discretionary = if (all(is.na(is_discretionary_swept))) NA_integer_ else n_distinct(tif_number[is_discretionary_swept %in% TRUE]),
    n_single_ward_tifs = n_distinct(tif_number[(is_single_ward_tif %in% TRUE) & area_share >= 0.95]),
    n_single_ward_tifs_swept_discretionary = if (all(is.na(is_discretionary_swept))) NA_integer_ else n_distinct(tif_number[(is_single_ward_tif %in% TRUE) & area_share >= 0.95 & (is_discretionary_swept %in% TRUE)]),
    surplus_swept_total_apportioned = sum_or_na(surplus_distributed * area_share),
    surplus_swept_discretionary_apportioned = sum_or_na(surplus_discretionary * area_share),
    surplus_closeout_apportioned = sum_or_na(surplus_closeout * area_share),
    available_balance_apportioned = sum(available_balance_pre_sweep * area_share, na.rm = TRUE),
    ending_balance_apportioned = sum(coalesce(ending_balance, 0) * area_share, na.rm = TRUE),
    surplus_swept_discretionary_single_ward = sum_or_na(surplus_discretionary[(is_single_ward_tif %in% TRUE) & area_share >= 0.95]),
    available_balance_single_ward = sum(available_balance_pre_sweep[(is_single_ward_tif %in% TRUE) & area_share >= 0.95], na.rm = TRUE),
    .groups = "drop"
  ) |>
  mutate(
    sweep_share_total_apportioned = if_else(!is.na(surplus_swept_total_apportioned) & available_balance_apportioned > 0,
      surplus_swept_total_apportioned / available_balance_apportioned, NA_real_),
    sweep_share_discretionary_apportioned = if_else(!is.na(surplus_swept_discretionary_apportioned) & available_balance_apportioned > 0,
      surplus_swept_discretionary_apportioned / available_balance_apportioned, NA_real_),
    sweep_share_discretionary_single_ward = if_else(!is.na(surplus_swept_discretionary_single_ward) & available_balance_single_ward > 0,
      surplus_swept_discretionary_single_ward / available_balance_single_ward, NA_real_),
    mid_year_date = as.Date(paste0(report_year, "-07-01"))
  ) |>
  left_join(
    alderman_terms,
    by = join_by(ward, between(mid_year_date, start_date, end_date)),
    relationship = "many-to-one"
  ) |>
  left_join(alderman_strictness, by = "alderman", relationship = "many-to-one") |>
  select(-mid_year_date, -start_date, -end_date) |>
  arrange(report_year, ward)

stopifnot(!anyDuplicated(sweeps_wy[, c("ward", "report_year")]))
SaveData(sweeps_wy, c("ward", "report_year"), "../output/tif_sweeps_ward_alderman_year.parquet")

# --- 5. Descriptive Summary Tables (Annual & By Alderman) ---
desc_sweeps_yr <- sweeps_dy |>
  group_by(report_year, mayor_declaring_budget, mayor_in_office_july1, source_dataset, sweep_data_status) |>
  summarise(
    n_districts_reporting = n(),
    n_districts_swept_total = if (all(is.na(is_swept))) NA_integer_ else sum(is_swept, na.rm = TRUE),
    n_districts_swept_discretionary = if (all(is.na(is_discretionary_swept))) NA_integer_ else sum(is_discretionary_swept, na.rm = TRUE),
    n_districts_closeout = if (all(is.na(is_expiration_or_termination_closeout))) NA_integer_ else sum(is_expiration_or_termination_closeout, na.rm = TRUE),
    total_surplus_distributed = sum_or_na(surplus_distributed),
    discretionary_active_sweeps = sum_or_na(surplus_discretionary),
    expiration_closeout_distributions = sum_or_na(surplus_closeout),
    total_ending_balance = sum(ending_balance, na.rm = TRUE),
    total_available_pre_sweep = sum(available_balance_pre_sweep, na.rm = TRUE),
    discretionary_sweep_rate_pct = if_else(
      !is.na(discretionary_active_sweeps) & total_available_pre_sweep > 0,
      round(100 * discretionary_active_sweeps / total_available_pre_sweep, 2),
      NA_real_
    ),
    median_nonzero_discretionary = if (any(is_discretionary_swept %in% TRUE)) median(surplus_discretionary[is_discretionary_swept %in% TRUE], na.rm = TRUE) else NA_real_,
    top_discretionary_district = if (any(is_discretionary_swept %in% TRUE)) tif_district[which.max(replace_na(surplus_discretionary, -1))] else NA_character_,
    top_discretionary_amount = if (any(is_discretionary_swept %in% TRUE)) max(surplus_discretionary, na.rm = TRUE) else NA_real_,
    .groups = "drop"
  )

# Explicitly document the 2015-2016 Portal gap with NA values (zero hard-coded totals!)
gap_rows <- tibble(
  report_year = c(2015L, 2016L),
  mayor_declaring_budget = mayor_declaring_budget_for_fy(c(2015L, 2016L)),
  mayor_in_office_july1 = mayor_in_office_july1_for_fy(c(2015L, 2016L)),
  source_dataset = "none_portal_gap",
  sweep_data_status = "missing_portal_gap_2015_2016",
  n_districts_reporting = NA_integer_,
  n_districts_swept_total = NA_integer_,
  n_districts_swept_discretionary = NA_integer_,
  n_districts_closeout = NA_integer_,
  total_surplus_distributed = NA_real_,
  discretionary_active_sweeps = NA_real_,
  expiration_closeout_distributions = NA_real_,
  total_ending_balance = NA_real_,
  total_available_pre_sweep = NA_real_,
  discretionary_sweep_rate_pct = NA_real_,
  median_nonzero_discretionary = NA_real_,
  top_discretionary_district = NA_character_,
  top_discretionary_amount = NA_real_
)

desc_sweeps_yr <- bind_rows(desc_sweeps_yr, gap_rows) |>
  arrange(report_year)
SaveData(desc_sweeps_yr, "report_year", "../output/desc_tif_sweeps_by_year.csv")

# By-alderman summary over the systematic sweep panel (2011-2014 & 2017-2025; excludes 2001-2010 unrecorded/sparse)
desc_sweeps_ald <- sweeps_wy |>
  filter(!is.na(alderman), sweep_data_status == "complete_portal_district_panel") |>
  group_by(alderman) |>
  summarise(
    wards_served = paste(sort(unique(ward)), collapse = ";"),
    n_years_observed_post2011 = n_distinct(report_year),
    first_year = min(report_year),
    last_year = max(report_year),
    total_surplus_distributed_apportioned = sum(surplus_swept_total_apportioned, na.rm = TRUE),
    discretionary_sweeps_apportioned = sum(surplus_swept_discretionary_apportioned, na.rm = TRUE),
    closeout_distributions_apportioned = sum(surplus_closeout_apportioned, na.rm = TRUE),
    total_available_balance_apportioned = sum(available_balance_apportioned, na.rm = TRUE),
    discretionary_sweep_rate_apportioned_pct = round(100 * discretionary_sweeps_apportioned / pmax(1, total_available_balance_apportioned), 2),
    discretionary_sweeps_single_ward_only = sum(surplus_swept_discretionary_single_ward, na.rm = TRUE),
    available_balance_single_ward_only = sum(available_balance_single_ward, na.rm = TRUE),
    discretionary_sweep_rate_single_ward_pct = round(100 * discretionary_sweeps_single_ward_only / pmax(1, available_balance_single_ward_only), 2),
    n_ward_years_discretionary_swept = sum(surplus_swept_discretionary_apportioned > 0, na.rm = TRUE),
    alderman_stall_shrunk = first(alderman_stall_shrunk),
    alderman_delay_shrunk = first(alderman_delay_shrunk),
    alderman_downzoning_rate_shrunk = first(alderman_downzoning_rate_shrunk),
    .groups = "drop"
  ) |>
  arrange(desc(discretionary_sweeps_apportioned))

SaveData(desc_sweeps_ald, "alderman", "../output/desc_tif_sweeps_by_alderman.csv")

cat(sprintf(
  "Built TIF sweeps panel: %d district-years (2001-2007 NA sweeps, 2008-2010 sparse, 2011-2014 & 2017-2025 complete).\n",
  nrow(sweeps_dy)
))
cat(sprintf(
  "  Total distributions (2008-2025): $%.2fB (%d rows) = $%.2fB discretionary active (%d rows) + $%.2fB closeouts (%d rows).\n",
  sum(sweeps_dy$surplus_distributed, na.rm = TRUE) / 1e9,
  sum(sweeps_dy$is_swept %in% TRUE),
  sum(sweeps_dy$surplus_discretionary, na.rm = TRUE) / 1e9,
  sum(sweeps_dy$is_discretionary_swept %in% TRUE),
  sum(sweeps_dy$surplus_closeout, na.rm = TRUE) / 1e9,
  sum(sweeps_dy$is_expiration_or_termination_closeout %in% TRUE)
))
