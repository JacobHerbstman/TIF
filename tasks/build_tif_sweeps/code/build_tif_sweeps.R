# setwd("tasks/build_tif_sweeps/code")
# Harmonizes Chicago annual TIF surplus distributions ("TIF sweeps") and fund balances across
# 2001-2014 (Socrata pner-h2in + hz8p-ewk5) and 2017-2025 (Socrata qm7s-3ctt), linking each
# district-year to contemporaneous historical ward overlaps (1998/2003/2015/2023) and aldermen.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

norm_tif_ref <- function(x) {
  m <- str_extract(toupper(coalesce(as.character(x), "")), "[0-9]{1,3}")
  if_else(!is.na(m), sprintf("T-%03d", as.integer(m)), NA_character_)
}

map_year_for_fy <- function(yr) {
  case_when(
    is.na(yr) ~ NA_integer_,
    yr < 1986L ~ 1981L,
    yr < 1992L ~ 1986L,
    yr < 1998L ~ 1992L,
    yr < 2003L ~ 1998L,
    yr < 2015L ~ 2003L,
    yr < 2023L ~ 2015L,
    TRUE ~ 2023L
  )
}

mayoral_era_for_fy <- function(yr) {
  case_when(
    yr <= 2010L ~ "Daley (<=2010)",
    yr <= 2018L ~ "Emanuel (2011-2018)",
    yr <= 2022L ~ "Lightfoot (2019-2022)",
    TRUE ~ "Johnson (2023-2025)"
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
    surplus_distributed = sum(-amount[type == "Distributions to Taxing Districts"], na.rm = TRUE),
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
    beginning_balance = coalesce(beginning_balance, NA_real_),
    property_tax_increment = NA_real_,
    total_revenues = coalesce(total_revenues, 0),
    total_expenditures = coalesce(total_expenditures, 0),
    transfers_net = coalesce(transfers_net, 0),
    surplus_distributed = pmax(0, coalesce(surplus_distributed, 0)),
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
  # Deduplicate any duplicate district-year filings by summing/keeping clean primary row
  group_by(tif_number, report_year) |>
  summarise(
    tif_district = first(tif_district),
    source_dataset = first(source_dataset),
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

# --- 3. Combine & enrich with TIF metadata, contemporaneous ward overlaps, and aldermen ---
tif_status <- read_csv("../input/tif_status_eligibility.csv", col_types = cols(.default = col_character()), show_col_types = FALSE) |>
  janitor::clean_names() |>
  transmute(
    tif_number = norm_tif_ref(ref_number),
    tif_status = status,
    designation_year = as.integer(substr(designation_date, 1L, 4L)),
    expiration_year = as.integer(substr(end_expiration_date, 1L, 4L))
  ) |>
  filter(!is.na(tif_number)) |>
  distinct(tif_number, .keep_all = TRUE)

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
  mutate(
    mayoral_era = mayoral_era_for_fy(report_year),
    ward_map_year = map_year_for_fy(report_year),
    mid_year_date = as.Date(paste0(report_year, "-07-01")),
    is_swept = surplus_distributed > 0,
    available_balance_pre_sweep = coalesce(ending_balance, 0) + surplus_distributed,
    sweep_share_of_available_balance = if_else(
      !is.na(ending_balance) & available_balance_pre_sweep > 0,
      pmin(1, surplus_distributed / available_balance_pre_sweep),
      NA_real_
    )
  ) |>
  left_join(tif_status, by = "tif_number", relationship = "many-to-one") |>
  left_join(
    select(ward_overlap, tif_number, ward_map_year, n_wards_overlapping, wards_list,
      ward_shares_list, primary_ward, primary_ward_area_share, is_single_ward_tif),
    by = c("tif_number", "ward_map_year"), relationship = "many-to-one"
  ) |>
  mutate(tif_age_years = if_else(!is.na(designation_year), report_year - designation_year, NA_integer_))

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
ward_share_rows <- sweeps_dy |>
  filter(!is.na(ward_shares_list), nzchar(ward_shares_list)) |>
  select(tif_number, report_year, mayoral_era, ward_map_year, is_single_ward_tif,
    surplus_distributed, ending_balance, available_balance_pre_sweep, property_tax_increment,
    total_revenues, total_expenditures, is_swept, ward_shares_list) |>
  tidyr::separate_rows(ward_shares_list, sep = ";") |>
  tidyr::separate_wider_delim(ward_shares_list, delim = ":", names = c("ward", "area_share")) |>
  mutate(
    ward = as.integer(ward),
    area_share = as.numeric(area_share),
    mid_year_date = as.Date(paste0(report_year, "-07-01"))
  )

sweeps_wy <- ward_share_rows |>
  group_by(ward, report_year, mayoral_era, ward_map_year) |>
  summarise(
    n_tifs_overlapping = n_distinct(tif_number),
    n_tifs_swept = n_distinct(tif_number[is_swept]),
    n_single_ward_tifs = n_distinct(tif_number[(is_single_ward_tif %in% TRUE) & area_share >= 0.95]),
    n_single_ward_tifs_swept = n_distinct(tif_number[(is_single_ward_tif %in% TRUE) & area_share >= 0.95 & is_swept]),
    surplus_swept_apportioned = sum(surplus_distributed * area_share, na.rm = TRUE),
    available_balance_apportioned = sum(available_balance_pre_sweep * area_share, na.rm = TRUE),
    ending_balance_apportioned = sum(coalesce(ending_balance, 0) * area_share, na.rm = TRUE),
    surplus_swept_single_ward_only = sum(surplus_distributed[(is_single_ward_tif %in% TRUE) & area_share >= 0.95], na.rm = TRUE),
    available_balance_single_ward_only = sum(available_balance_pre_sweep[(is_single_ward_tif %in% TRUE) & area_share >= 0.95], na.rm = TRUE),
    .groups = "drop"
  ) |>
  mutate(
    sweep_share_apportioned = if_else(available_balance_apportioned > 0, surplus_swept_apportioned / available_balance_apportioned, NA_real_),
    sweep_share_single_ward_only = if_else(available_balance_single_ward_only > 0, surplus_swept_single_ward_only / available_balance_single_ward_only, NA_real_),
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
  group_by(report_year, mayoral_era, source_dataset) |>
  summarise(
    n_districts_reporting = n(),
    n_districts_swept = sum(is_swept, na.rm = TRUE),
    pct_districts_swept = round(100 * mean(is_swept, na.rm = TRUE), 1),
    total_surplus_swept = sum(surplus_distributed, na.rm = TRUE),
    total_ending_balance = sum(ending_balance, na.rm = TRUE),
    total_available_pre_sweep = sum(available_balance_pre_sweep, na.rm = TRUE),
    citywide_sweep_rate_pct = round(100 * total_surplus_swept / pmax(1, total_available_pre_sweep), 2),
    median_nonzero_sweep = if (any(is_swept)) median(surplus_distributed[is_swept], na.rm = TRUE) else NA_real_,
    top_swept_district = if (any(is_swept)) tif_district[which.max(surplus_distributed)] else NA_character_,
    top_swept_amount = if (any(is_swept)) max(surplus_distributed, na.rm = TRUE) else 0,
    data_status = "complete_portal_district_panel",
    .groups = "drop"
  )

# Explicitly document the 2015-2016 Portal gap with official City TIF Program Guide citywide totals
gap_rows <- tibble(
  report_year = c(2015L, 2016L),
  mayoral_era = "Emanuel (2011-2018)",
  source_dataset = "city_tif_program_guide_citywide_total_only",
  n_districts_reporting = NA_integer_,
  n_districts_swept = NA_integer_,
  pct_districts_swept = NA_real_,
  total_surplus_swept = c(84390765, 113163520),
  total_ending_balance = NA_real_,
  total_available_pre_sweep = NA_real_,
  citywide_sweep_rate_pct = NA_real_,
  median_nonzero_sweep = NA_real_,
  top_swept_district = NA_character_,
  top_swept_amount = NA_real_,
  data_status = "portal_gap_2015_2016_citywide_total_only"
)

desc_sweeps_yr <- bind_rows(desc_sweeps_yr, gap_rows) |>
  arrange(report_year)
SaveData(desc_sweeps_yr, "report_year", "../output/desc_tif_sweeps_by_year.csv")

desc_sweeps_ald <- sweeps_wy |>
  filter(!is.na(alderman), report_year >= 2011L) |>
  group_by(alderman) |>
  summarise(
    wards_served = paste(sort(unique(ward)), collapse = ";"),
    n_years_observed_post2011 = n_distinct(report_year),
    first_year = min(report_year),
    last_year = max(report_year),
    total_surplus_swept_apportioned = sum(surplus_swept_apportioned, na.rm = TRUE),
    total_available_balance_apportioned = sum(available_balance_apportioned, na.rm = TRUE),
    overall_sweep_rate_apportioned_pct = round(100 * total_surplus_swept_apportioned / pmax(1, total_available_balance_apportioned), 2),
    total_surplus_swept_single_ward_only = sum(surplus_swept_single_ward_only, na.rm = TRUE),
    total_available_balance_single_ward_only = sum(available_balance_single_ward_only, na.rm = TRUE),
    overall_sweep_rate_single_ward_pct = round(100 * total_surplus_swept_single_ward_only / pmax(1, total_available_balance_single_ward_only), 2),
    n_ward_years_with_sweep = sum(surplus_swept_apportioned > 0, na.rm = TRUE),
    alderman_stall_shrunk = first(alderman_stall_shrunk),
    alderman_delay_shrunk = first(alderman_delay_shrunk),
    alderman_downzoning_rate_shrunk = first(alderman_downzoning_rate_shrunk),
    .groups = "drop"
  ) |>
  arrange(desc(total_surplus_swept_apportioned))

SaveData(desc_sweeps_ald, "alderman", "../output/desc_tif_sweeps_by_alderman.csv")

cat(sprintf(
  "Built TIF sweeps panel: %d district-years (2001-2014 & 2017-2025; %d swept totaling $%.2fB).\n",
  nrow(sweeps_dy), sum(sweeps_dy$is_swept), sum(sweeps_dy$surplus_distributed) / 1e9
))
