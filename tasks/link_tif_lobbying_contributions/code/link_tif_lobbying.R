# setwd("tasks/link_tif_lobbying_contributions/code")
# Links post-2010 private TIF Redevelopment Agreements (2010-2026) and their EDS-disclosed
# developer entities/groups to Chicago Board of Ethics Lobbyist Data:
#   - 2010-2013 historical lobbyist registries (client-lobbyist registrations only)
#   - 2014-2026 active relational tables (registrations, quarterly lobbying activity,
#     lobbyist compensation, political contributions, gifts)
#
# Strict tiered matching (no blind fuzzy matching). Tax-credit syndicators and banks are
# excluded from developer-to-client joins so bank-wide lobbying is not attributed to LIHTC deals.
# Outputs:
#   1. tif_lobbyist_client_links.parquet       - Unique (matter_id, year, lobbyist, client) links
#   2. tif_lobbying_activity_links.parquet     - Quarterly lobbying activity linked to TIF deals
#   3. tif_lobbyist_compensation_links.parquet - Quarterly lobbyist compensation linked to TIF deals
#   4. tif_lobbyist_contribution_links.parquet - Political contributions by TIF-linked lobbyists
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

# --- 1. Normalization Helpers ---
norm_org <- function(x) {
  s <- tolower(coalesce(as.character(x), ""))
  s <- gsub("&", " and ", s, fixed = TRUE)
  s <- gsub("['’`]", "", s, perl = TRUE)
  s <- gsub("[^a-z0-9]+", " ", s, perl = TRUE)
  s <- str_squish(s)
  # Strip repeated trailing legal-form suffixes while leaving distinctive words intact.
  suf_re <- "\\s+(?:limited liability company|limited liability partnership|limited partnership|l\\s*l\\s*c|l\\s*l\\s*p|l\\s*3\\s*c|p\\s*l\\s*l\\s*c|l\\s*p|l\\s*t\\s*d|p\\s*c|p\\s*a|n\\s*f\\s*p|n\\s*a|inc|incorporated|corp|corporation|limited|ltd|llc|llp|pllc|lp|co|company|not for profit|et al|us|usa)$"
  for (k in 1:4) {
    s_new <- sub(suf_re, "", s, perl = TRUE)
    if (identical(s_new, s)) break
    s <- str_squish(s_new)
  }
  s <- sub("^(?:the|a|an)\\s+", "", s, perl = TRUE)
  str_squish(s)
}

norm_person <- function(x) {
  s <- tolower(coalesce(as.character(x), ""))
  s <- gsub("\\bd/b/a\\b.*$|\\bdba\\b.*$", " ", s, perl = TRUE)
  s <- gsub("['’`]", "", s, perl = TRUE)
  s <- gsub("[^a-z ]+", " ", s, perl = TRUE)
  s <- gsub("\\b(?:jr|sr|ii|iii|iv|v|esq|cpa|md|phd|jd|aia|pe|mr|mrs|ms|dr|hon)\\b", " ", s, perl = TRUE)
  s <- str_squish(s)
  vapply(strsplit(s, " ", fixed = TRUE), function(toks) {
    toks <- toks[nchar(toks) >= 2L]
    if (length(toks) >= 2L && length(toks) <= 5L) paste(toks[1], toks[length(toks)]) else paste(toks, collapse = " ")
  }, character(1))
}

generic_org_blocklist <- c(
  "", "none", "n a", "na", "chicago", "city of chicago", "illinois", "state of illinois",
  "cook county", "development", "developers", "developer", "partners", "partnership",
  "housing", "associates", "properties", "real estate", "management", "services", "group",
  "holdings", "ventures", "capital", "fund", "trust", "foundation", "center", "community",
  "construction", "building", "design", "consulting", "investments", "enterprises",
  "american", "national", "united", "midwest", "chicago housing authority", "cha",
  "chicago park district", "chicago public schools", "chicago transit authority",
  "public building commission", "department of planning and development", "dpd",
  "united states", "federal", "board of education", "university of chicago",
  "illinois institute of technology", "northwestern university", "loyola university"
)

bank_synd_re <- paste(
  "bank of america|citibank|citigroup|citicorp|jpmorgan|jp morgan|chase\\b|royal bank|\\brbc\\b",
  "u\\.?\\s*s\\.?\\s*bancorp|u\\.?\\s*s\\.?\\s*bank\\b|\\bbmo\\b|harris n\\.?a\\.?|wells fargo",
  "national equity fund|\\bnef\\b|nefac|enterprise community|raymond james|stratford capital",
  "richman group|hudson housing|\\bcibc\\b|northern trust|wintrust|fifth third|\\bpnc\\b",
  "goldman sachs|keybank|\\bcrea\\b|alliant capital|aegon|boston capital|cinnaire|stifel",
  "zions bancorp|seaway bank|associated bank|huntington national|\\blisc\\b",
  "local initiative support|first midwest|byline bank|old national|mufg|capital one",
  "regions bank|morgan stanley|barclays|credit suisse|ubs\\b|truist|td bank|citi community",
  "chicago community loan fund|cclf|illinois facilities fund|\\biff\\b|benefit chicago",
  "merrill lynch|freddie mac|fannie mae|berkadia|walker and dunlop|greystone|bellwether",
  # Passive insurance-company LIHTC investors and bond underwriters/counsel filing separate EDS packets
  "aetna life|cvs health|prudential|metlife|nationwide|allstate|state farm|liberty mutual",
  "massmutual|new york life|travelers|john hancock|lincoln national|aflac|chubb|hartford",
  "duncan[-\\s]williams|cabrera capital markets|loop capital|mesirow|robert w\\.? baird|piper sandler",
  "stern brothers|rice financial|siebert|samuel a\\.? ramirez|ice miller|chapman and cutler",
  sep = "|"
)

std_lobbyist_employer <- function(x) {
  raw <- str_squish(coalesce(as.character(x), ""))
  low <- tolower(raw)
  out <- rep(NA_character_, length(raw))
  rules <- tribble(
    ~pat, ~std,
    "dla\\s+piper", "DLA Piper",
    "s\\.?\\s*b\\.?\\s*friedman", "SB Friedman",
    "elrod\\s+friedman", "Elrod Friedman",
    "taft[,\\s]+stettinius|shefsky\\s*&\\s*froelich|shefsky\\s+and\\s+froelich", "Taft Stettinius & Hollister",
    "johnson\\s+research", "Johnson Research Group",
    "laube\\s+(?:consulting|companies|group)", "Laube Companies",
    "dykema\\s+gossett", "Dykema Gossett",
    "neal\\s*(?:&|and)\\s*leroy", "Neal & Leroy",
    "applegate\\s*(?:&|and)\\s*thorne", "Applegate & Thorne-Thomsen",
    "charity\\s*(?:&|and)\\s*associates", "Charity & Associates",
    "acosta\\s+ezgur|rolando\\s+(?:r\\.?\\s*)?acosta", "Acosta Ezgur",
    "chico\\s*(?:&|and)\\s*nunes", "Chico & Nunes",
    "lighten[-\\s]?gale", "Lightengale Group",
    "schain[,\\s]+(?:banks|burney)", "Schain Banks",
    "thompson\\s+coburn", "Thompson Coburn",
    "croke\\s+fairchild", "Croke Fairchild Duarte & Beres",
    "macrostie\\s+historic", "MacRostie Historic Advisors",
    "katten\\s+muchin", "Katten Muchin Rosenman",
    "vedder\\s+price", "Vedder Price",
    "polsky\\s*(?:&|and)\\s*associates", "Polsky & Associates",
    "pilewski", "Pilewski & Associates",
    "foley\\s*(?:&|and)\\s*lardner", "Foley & Lardner",
    "reyes\\s+kurson", "Reyes Kurson",
    "cozen\\s+o'?connor", "Cozen O'Connor Public Strategies",
    "cornerstone\\s+gov", "Cornerstone Government Affairs",
    "mcguirewoods", "McGuireWoods Consulting",
    "quarles\\s*(?:&|and)\\s*brady", "Quarles & Brady",
    "barnes\\s*(?:&|and)\\s*thornburg", "Barnes & Thornburg",
    "mayer\\s+brown", "Mayer Brown",
    "greenberg\\s+traurig", "Greenberg Traurig",
    "akerman\\b", "Akerman",
    "schuyler[,\\s]+roche", "Schuyler Roche & Crisham",
    "samuel\\s+v\\.?\\s*p\\.?\\s*banks", "Law Offices of Samuel V.P. Banks",
    "daley\\s*(?:&|and)\\s*georges", "Daley & Georges",
    "dentons", "Dentons",
    "perkins\\s+coie", "Perkins Coie",
    "nixon\\s+peabody", "Nixon Peabody",
    "honigman", "Honigman",
    "holland\\s*(?:&|and)\\s*knight", "Holland & Knight",
    "reed\\s+smith", "Reed Smith",
    "ice\\s+miller", "Ice Miller",
    "ginsberg\\s+jacobs", "Ginsberg Jacobs",
    "kutak\\s+rock", "Kutak Rock",
    "slj\\s+consulting", "SLJ Consulting",
    "alexander[,\\s]+borovicka", "Alexander, Borovicka & O'Shea",
    "howard\\s+piggee", "Howard Piggee",
    "michael\\s+alvarez", "Michael Alvarez",
    "related\\s+midwest", "Related Midwest (in-house)",
    "sterling\\s+bay", "Sterling Bay (in-house)",
    "fulton\\s+street", "Fulton Street Companies (in-house)",
    "farpoint\\s+dev", "Farpoint Development (in-house)",
    "fisher\\s+cohen|sugar[,\\s]+felsenthal|\\bswk\\s+attorneys", "Sugar Felsenthal / Fisher Cohen (SWK)",
    "k\\s*&\\s*l\\s+gates", "K&L Gates",
    "loeb\\s*(?:&|and)\\s*loeb", "Loeb & Loeb",
    "kirkland\\s*(?:&|and)\\s*ellis", "Kirkland & Ellis",
    "sidley\\s+austin", "Sidley Austin",
    "winston\\s*(?:&|and)\\s*strawn", "Winston & Strawn",
    "jenner\\s*(?:&|and)\\s*block", "Jenner & Block",
    "saul\\s+ewing|arnstein\\s*(?:&|and)\\s*lehr", "Saul Ewing Arnstein & Lehr",
    "polsinelli", "Polsinelli",
    "ryan\\s+law\\s+group|ryan,\\s*llc", "Ryan LLC",
    "burke[,\\s]+warren", "Burke Warren MacKay & Serritella",
    "much\\s+shelist", "Much Shelist",
    "meltzer[,\\s]+purtill", "Meltzer Purtill & Stelle",
    "government\\s+navigation", "Government Navigation Group",
    "res\\s+publica", "Res Publica Group",
    "all\\s+circo", "All Circo",
    "serafin\\s*(?:&|and)\\s*associates", "Serafin & Associates",
    "duff\\s*(?:&|and)\\s*phelps", "Duff & Phelps",
    "deloitte", "Deloitte",
    "pricewaterhouse|\\bpwc\\b", "PwC",
    "ernst\\s*(?:&|and)\\s*young", "EY",
    "kpmg", "KPMG",
    "grant\\s+thornton", "Grant Thornton",
    "baker\\s+tilly", "Baker Tilly",
    "cohnreznick", "CohnReznick",
    "novogradac", "Novogradac"
  )
  for (r in seq_len(nrow(rules))) {
    hit <- is.na(out) & grepl(rules$pat[r], low, perl = TRUE)
    if (any(hit)) out[hit] <- rules$std[r]
  }
  # Fallback: clean title case of suffix-stripped raw employer
  miss <- is.na(out)
  if (any(miss)) {
    fb <- str_to_title(norm_org(raw[miss]))
    fb[fb == ""] <- NA_character_
    out[miss] <- fb
  }
  out
}

parse_iso_date <- function(x) {
  s <- substr(trimws(coalesce(as.character(x), "")), 1L, 10L)
  out <- rep(as.Date(NA), length(s))
  ok <- grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", s)
  if (any(ok)) out[ok] <- suppressWarnings(as.Date(s[ok], format = "%Y-%m-%d"))
  out
}

# --- 2. Read Upstream TIF Deal & EDS Tables ---
deals <- arrow::read_parquet("../input/rda_eds_deal_network.parquet")
entities <- arrow::read_parquet("../input/rda_eds_entities_standardized.parquet")
filings <- arrow::read_parquet("../input/rda_eds_filings.parquet")
matters <- arrow::read_parquet("../input/elms_tif_matters.parquet") |>
  select(matter_id, title)
alderman_terms <- readr::read_csv("../input/chicago_alderman_terms.csv", show_col_types = FALSE) |>
  mutate(
    start_date = as.Date(start_date),
    end_date = as.Date(end_date),
    # Treat current-vintage max end_date (2026-09-27) as open-ended through year end 2026.
    end_date_eff = if_else(end_date == max(end_date, na.rm = TRUE), as.Date("2026-12-31"), end_date)
  )
leadership_terms <- readr::read_csv("../input/chicago_leadership_terms.csv", show_col_types = FALSE) |>
  mutate(start_date = as.Date(start_date), end_date = as.Date(end_date))

# --- 3. Read & Stack 2010-2026 Chicago Board of Ethics Lobbyist Tables ---
read_chr_csv <- function(path) {
  readr::read_csv(path, col_types = readr::cols(.default = readr::col_character()),
    show_col_types = FALSE, progress = FALSE)
}

lob_2010 <- read_chr_csv("../input/lobbyist_registry_2010_hist.csv") |>
  transmute(
    year = 2010L,
    reg_source = "hist_2010",
    lobbyist_id = NA_character_,
    employer_id = NA_character_,
    client_id = NA_character_,
    lobbyist_name = str_squish(paste(coalesce(lobbyist_first_name, ""), coalesce(lobbyist_last_name, ""))),
    employer_name = str_squish(coalesce(registered_employers_names, "")),
    client_name = str_squish(coalesce(lobbying_clients_names, ""))
  )

lob_2011 <- read_chr_csv("../input/lobbyist_registry_2011_hist.csv") |>
  filter(trimws(coalesce(filing_year, "")) == "2011") |>
  transmute(
    year = 2011L,
    reg_source = "hist_2011",
    lobbyist_id = NA_character_,
    employer_id = NA_character_,
    client_id = NA_character_,
    lobbyist_name = str_squish(paste(coalesce(lobbyist_first_name, ""), coalesce(lobbyist_last_name, ""))),
    employer_name = str_squish(coalesce(registered_employers_names, "")),
    client_name = str_squish(coalesce(lobbying_clients_name, ""))
  )

# Note: Socrata vf9u-9xcm ("Registry - 2012") also contains 2013-2016 rows; keep strictly 2012.
lob_2012 <- read_chr_csv("../input/lobbyist_registry_2012_hist.csv") |>
  filter(trimws(coalesce(filing_year, "")) == "2012") |>
  transmute(
    year = 2012L,
    reg_source = "hist_2012",
    lobbyist_id = NA_character_,
    employer_id = NA_character_,
    client_id = NA_character_,
    lobbyist_name = str_squish(paste(coalesce(lobbyist_first_name, ""), coalesce(lobbyist_last_name, ""))),
    employer_name = str_squish(coalesce(employer_name, "")),
    client_name = str_squish(coalesce(client_name, ""))
  )

# Note: 2013 registry repeats rows per department/version; deduplicate to unique lobbyist-employer-client.
lob_2013 <- read_chr_csv("../input/lobbyist_registry_2013_hist.csv") |>
  filter(trimws(coalesce(filing_year, "")) == "2013") |>
  transmute(
    year = 2013L,
    reg_source = "hist_2013",
    lobbyist_id = na_if(trimws(coalesce(lobbyist_id, "")), ""),
    employer_id = NA_character_,
    client_id = NA_character_,
    lobbyist_name = str_squish(paste(coalesce(lobbyist_first_name, ""), coalesce(lobbyist_last_name, ""))),
    employer_name = str_squish(coalesce(employer_name, "")),
    client_name = str_squish(coalesce(client_name, ""))
  )

lob_2014p <- read_chr_csv("../input/lobbyist_employer_client_combo.csv") |>
  transmute(
    year = as.integer(year),
    reg_source = "active_2014_2026",
    lobbyist_id = na_if(trimws(coalesce(lobbyist_id, "")), ""),
    employer_id = na_if(trimws(coalesce(employer_id, "")), ""),
    client_id = na_if(trimws(coalesce(client_id, "")), ""),
    lobbyist_name = str_squish(paste(coalesce(lobbyist_first_name, ""), coalesce(lobbyist_last_name, ""))),
    employer_name = str_squish(coalesce(employer_name, "")),
    client_name = str_squish(coalesce(client_name, ""))
  ) |>
  filter(year >= 2014L)

reg_all <- bind_rows(lob_2010, lob_2011, lob_2012, lob_2013, lob_2014p) |>
  mutate(
    lobbyist_person_norm = norm_person(lobbyist_name),
    employer_norm = norm_org(employer_name),
    employer_std = std_lobbyist_employer(employer_name),
    client_norm = norm_org(client_name)
  ) |>
  filter(nzchar(lobbyist_person_norm), nzchar(client_norm)) |>
  arrange(year, reg_source, desc(!is.na(client_id)), lobbyist_person_norm, client_norm) |>
  distinct(year, lobbyist_person_norm, employer_std, client_norm, .keep_all = TRUE)

cat(sprintf(
  "Unified lobbyist registrations (2010-2026): %d unique (year, lobbyist, employer_std, client) rows; %d distinct lobbyist names; %d distinct client_norm.\n",
  nrow(reg_all), n_distinct(reg_all$lobbyist_person_norm), n_distinct(reg_all$client_norm)
))

# Also map every (year, lobbyist_id) -> primary employer_std from lobbyists.csv for compensation/contributions.
lob_roster <- read_chr_csv("../input/lobbyists.csv") |>
  transmute(
    year = as.integer(year),
    lobbyist_id = trimws(lobbyist_id),
    lobbyist_name = str_squish(paste(coalesce(first_name, ""), coalesce(last_name, ""))),
    lobbyist_person_norm = norm_person(lobbyist_name),
    employer_std = std_lobbyist_employer(employer_name)
  ) |>
  filter(!is.na(year), nzchar(lobbyist_id)) |>
  group_by(year, lobbyist_id) |>
  summarise(
    lobbyist_name = first(lobbyist_name),
    lobbyist_person_norm = first(lobbyist_person_norm),
    employer_std = first(employer_std[!is.na(employer_std)]),
    all_employers_std = paste(sort(unique(na.omit(employer_std))), collapse = " | "),
    .groups = "drop"
  )

lob_id_to_person <- lob_roster |>
  arrange(desc(year)) |>
  distinct(lobbyist_id, .keep_all = TRUE) |>
  select(lobbyist_id, lobbyist_person_norm, latest_employer_std = employer_std)

# Unique client lookup table (for matching)
clients_uniq <- reg_all |>
  group_by(client_norm) |>
  summarise(
    sample_client_name = first(client_name),
    client_ids = paste(sort(unique(na.omit(client_id))), collapse = ";"),
    n_reg_years = n_distinct(year),
    min_reg_year = min(year),
    max_reg_year = max(year),
    .groups = "drop"
  ) |>
  filter((nchar(client_norm) >= 5L | client_norm %in% c("mhub", "sram", "ucan", "gogo")), !(client_norm %in% generic_org_blocklist))

# --- 4. Build Non-Bank TIF Query Entities per Matter ---
# Split joint developer strings on ";", ", and ", or " and " only when splitting around distinct legal entities.
split_dev_string <- function(x) {
  if (is.na(x) || !nzchar(trimws(x))) return(character())
  parts <- unlist(strsplit(x, ";|\\s+and\\s+(?=(?:[A-Z0-9]))", perl = TRUE))
  parts <- str_squish(gsub(
    "(?i)^(?:redevelopment agreement with|amended and restated|loan and redevelopment agreement with|neighborhood opportunity funds to|provision of .*? to|associated intergovernmental agreement with|city financial assistance .*? to)\\s+",
    "", parts, perl = TRUE
  ))
  # Fix verified OCR digit confusion on Park Boulevard 3B LLC ("38 LLC").
  parts_ocr <- gsub("\\bpark boulevard 38\\b", "Park Boulevard 3B", parts, ignore.case = TRUE)
  unique(c(parts, parts_ocr))
}

q_dev <- deals |>
  select(matter_id, developer_entity) |>
  mutate(parts = lapply(developer_entity, split_dev_string)) |>
  unnest_longer(parts, values_to = "query_raw", keep_empty = FALSE) |>
  transmute(matter_id, query_source = "developer_entity", query_raw)

q_fil <- filings |>
  select(matter_id, disclosing_party_name) |>
  filter(!is.na(disclosing_party_name), nzchar(trimws(disclosing_party_name))) |>
  transmute(matter_id, query_source = "eds_disclosing_party", query_raw = disclosing_party_name)

q_own_ent <- entities |>
  filter(
    entity_source == "beneficial_owner_or_officer",
    role_category %in% c("beneficial_owner_entity", "controlling_entity"),
    !coalesce(is_tax_credit_syndicator_or_bank, FALSE)
  ) |>
  transmute(matter_id, query_source = paste0("eds_", role_category), query_raw = canonical_name)

q_proj <- deals |>
  filter(!is.na(portal_project_name), nzchar(trimws(portal_project_name))) |>
  mutate(
    pn_clean = str_squish(gsub("(?i)\\b(?:tif|rda|amendment(?:\\s+number)?\\s*[0-9ivx]*|redevelopment|phase\\s*[0-9a-z-]+)\\b", " ", portal_project_name, perl = TRUE))
  ) |>
  transmute(matter_id, query_source = "portal_project_name", query_raw = pn_clean)

queries_exact <- bind_rows(q_dev, q_fil, q_own_ent) |>
  mutate(
    is_bank = grepl(bank_synd_re, query_raw, ignore.case = TRUE, perl = TRUE),
    query_norm = norm_org(query_raw),
    n_tok = lengths(strsplit(query_norm, " ", fixed = TRUE))
  )

n_bank_excluded <- sum(queries_exact$is_bank)
queries_exact <- queries_exact |>
  filter(!is_bank, nchar(query_norm) >= 6L, !(query_norm %in% generic_org_blocklist)) |>
  # Guard single-word entity queries to >= 10 chars (avoids generic collisions like "bridge", "summit", "beacon").
  filter(n_tok >= 2L | nchar(query_norm) >= 10L) |>
  distinct(matter_id, query_source, query_norm, .keep_all = TRUE)

# Tier 1: Exact normalized match between deal/EDS entity and Board of Ethics client_name
m_tier1 <- queries_exact |>
  inner_join(clients_uniq |> select(client_norm), by = c("query_norm" = "client_norm"), relationship = "many-to-one") |>
  mutate(
    match_tier = "tier1_exact_deal_or_eds_entity",
    is_parent_group_match = FALSE,
    matched_group = NA_character_,
    match_evidence = paste0(query_source, ": ", query_raw)
  ) |>
  select(matter_id, client_norm = query_norm, match_tier, is_parent_group_match, matched_group, match_evidence)

# Tier 2: Verified parent developer group aliases (flags is_parent_group_match = TRUE!)
parent_alias_rules <- tribble(
  ~developer_group, ~client_pat, ~exclude_pat,
  "Brinshore Development (Sciortino/Brint)", "\\bbrinshore\\b", "",
  "The Community Builders (TCB)", "\\bcommunity builders\\b", "westside|austin|north lawndale",
  "The Michaels Organization (Levitt)", "\\bmichaels (?:development|organization|chicago|management|communities|affordable|student)\\b|brinshore michaels", "stores|arts|crafts|micheal",
  "Holsten Real Estate (Peter Holsten)", "\\bholsten (?:real estate|management|human capital|development)\\b", "",
  "Hispanic Housing Dev Corp (HHDC)", "\\bhispanic housing\\b", "",
  "Related Midwest", "\\brelated (?:midwest|chicago|companies|development|affordable|urban|548)\\b|\\broosevelt clark partners\\b", "",
  "Full Circle Communities (Wilmoth)", "\\bfull circle communities\\b", "",
  "Bickerdike Redevelopment Corp", "\\bbickerdike\\b", "",
  "Sterling Bay", "\\bsterling bay\\b", "",
  "Chicago Neighborhood Initiatives (CNI)", "\\bchicago neighborhood initiatives\\b", "",
  "Preservation of Affordable Housing (POAH)", "\\bpreservation of affordable housing\\b|\\bpoah\\b", "",
  "Celadon Partners", "\\bceladon (?:partners|construction|holdings|development)\\b|^celadon$", "",
  "LUCHA", "\\blatin united community housing\\b|^lucha$", "",
  "DL3 Realty (Leon Walker)", "\\bdl3\\b|\\bdl 3\\b", "",
  "Interfaith Housing Dev Corp", "\\binterfaith housing development\\b", "",
  "Evergreen Real Estate Group", "\\bevergreen real estate\\b", "",
  "Gorman & Company", "^gorman and company$|^gorman company$|\\bgorman and company\\b", "",
  "Heartland Housing", "\\bheartland housing\\b", "",
  "Pennrose", "\\bpennrose\\b", "",
  "The Prime Group (Reschke)", "^prime group$|\\bprime group (?:realty|development|hotels|chicago|partners|holdings)\\b", "prime group insurance|prime group travel",
  "KMW Communities", "\\bkmw communities\\b", "",
  "Mercy Housing Lakefront", "\\bmercy housing\\b", "",
  "548 Development (AJ Patton)", "\\b548 (?:development|capital|enterprise|humboldt|energy|solar)\\b", "",
  "Matanky Realty Group", "\\bmatanky\\b", "",
  "Urban Juncture (Bernard Loyd)", "\\burban juncture\\b", "",
  "Lawndale Christian Dev Corp", "\\blawndale christian development\\b", "",
  "Fulton Street Companies", "\\bfulton street (?:companies|development|partners)\\b|^fulton street$", "",
  "Shapack Partners", "\\bshapack\\b", "",
  "Marquette Companies", "\\bmarquette companies\\b|\\bmarquette development\\b", "university|bank|park",
  "The Habitat Company", "^habitat company$|\\bhabitat company\\b", "for humanity",
  "Farpoint Development", "\\bfarpoint\\b", "",
  "Cabrera Capital", "\\bcabrera capital\\b", "",
  "R2 Companies", "^r2 companies$|^r 2 companies$|\\br2 companies\\b|\\br2 partners\\b", "",
  "Senior Lifestyle / Senior Suites", "\\bsenior lifestyle\\b|\\bsenior suites\\b", "",
  "Yellow Banana", "\\byellow banana\\b", "",
  "Turnstone Development", "\\bturnstone development\\b", "",
  "Baum Revision / Revision Group", "\\bbaum revision\\b|\\bbaum development\\b|\\brevision group\\b|\\bcongress theater nfp\\b", "",
  "Keleman Capital (Israel Idonije)", "\\bkeleman capital\\b|\\bkeleman development\\b", ""
)

matter_groups <- entities |>
  filter(entity_source == "parent_developer_group") |>
  distinct(matter_id, developer_group = canonical_name)

group_client_hits <- lapply(seq_len(nrow(parent_alias_rules)), function(r) {
  hit <- grepl(parent_alias_rules$client_pat[r], clients_uniq$client_norm, perl = TRUE)
  if (nzchar(parent_alias_rules$exclude_pat[r])) {
    hit <- hit & !grepl(parent_alias_rules$exclude_pat[r], clients_uniq$client_norm, perl = TRUE)
  }
  if (!any(hit)) return(tibble())
  tibble(
    developer_group = parent_alias_rules$developer_group[r],
    client_norm = clients_uniq$client_norm[hit]
  )
}) |>
  bind_rows()

m_tier2 <- matter_groups |>
  inner_join(group_client_hits, by = "developer_group", relationship = "many-to-many") |>
  transmute(
    matter_id,
    client_norm,
    match_tier = "tier2_parent_developer_group",
    is_parent_group_match = TRUE,
    matched_group = developer_group,
    match_evidence = paste0("parent_group: ", developer_group)
  )

# Tier 3: Exact normalized Portal project name (>= 2 words, >= 12 chars) matching client_name
m_tier3 <- q_proj |>
  mutate(
    query_norm = norm_org(query_raw),
    n_tok = lengths(strsplit(query_norm, " ", fixed = TRUE))
  ) |>
  filter(n_tok >= 2L, nchar(query_norm) >= 12L, !(query_norm %in% generic_org_blocklist)) |>
  inner_join(clients_uniq |> select(client_norm), by = c("query_norm" = "client_norm"), relationship = "many-to-one") |>
  transmute(
    matter_id,
    client_norm = query_norm,
    match_tier = "tier3_exact_portal_project_name",
    is_parent_group_match = FALSE,
    matched_group = NA_character_,
    match_evidence = paste0("portal_project_name: ", query_raw)
  )

# Tier 4: Direct project-level alias for major non-repeated-group TIF projects whose Portal name
# differs slightly from the Board of Ethics LLC/client name (e.g., Rosenwald singular/plural, Stateway).
curated_project_aliases <- tribble(
  ~deal_pat, ~client_pat, ~exclude_pat, ~label,
  "rosenwald court", "\\brosenwald courts?(?:\\s+(?:apartments|developers))?$", "", "Rosenwald Courts",
  "stateway gardens|park boulevard", "^stateway (?:associates|services)$|^park boulevard 3b$", "", "Stateway / Park Boulevard",
  "casa queretaro", "^resurrection project$|^casa queretaro$", "", "Casa Queretaro / Resurrection Project",
  "xs tennis", "^xs tennis(?: village)?$", "", "XS Tennis Village",
  "chicago perishable", "^chicago perishable center$", "", "Chicago Perishable Center",
  "imani village", "^imani village$|^trinity united church", "", "Imani Village / Trinity UCC",
  "ramova theater|our revival", "^ramova\\b|^our revival$", "", "Ramova Theater / Our Revival",
  "morton salt|salt shed", "^morton salt|^salt shed", "", "Morton Salt / Salt Shed",
  "congress theater", "^congress theater", "", "Congress Theater",
  "43 green|calumet phase i", "^43 green\\b|^calumet phase", "", "43 Green",
  "foundry park", "^foundry park\\b|^jdl development$", "", "Foundry Park / JDL",
  "111 w monroe|monroe residences|monroe hotel", "^111 (?:w )?monroe|^monroe hotel|^monroe residences", "", "111 W Monroe",
  "135 s lasalle|field building", "^135 (?:s )?lasalle|^field building", "", "135 S LaSalle",
  "30 n lasalle", "^30 (?:n )?lasalle", "", "30 N LaSalle",
  "105 w adams", "^105 (?:w )?adams", "", "105 W Adams",
  "208 s lasalle", "^208 (?:s )?lasalle", "", "208 S LaSalle",
  "wabash y|renaissance partners", "^renaissance partners$|^renaissance social services$", "", "Wabash Y / Renaissance",
  "armour building|armour institute", "^armour institute$", "", "Armour Institute",
  "gospel music|policy kings", "^policy kings$", "", "Policy Kings",
  "united yards|celadon partners", "^united yards|^celadon (?:partners|holdings)$", "", "United Yards / Celadon",
  "chicago neighborhood initiatives", "^chicago neighborhood initiatives(?: program)?$", "", "CNI (from title)",
  "\\bmhub\\b", "^mhub$", "", "mHUB",
  "\\bcircesteem\\b", "^circesteem$", "", "CircEsteem",
  "presence health", "^presence health(?: system)?$", "", "Presence Health",
  "austin united alliance", "^austin united alliance", "", "Austin United Alliance",
  "montrose clarendon", "^montrose clarendon|^jdl development$", "jdl", "Montrose Clarendon",
  "ui labs|mxd", "^ui labs(?: d b a mxd usa)?$|^mxd usa$", "", "UI Labs / MxD",
  "the 78|78 infrastructure", "^roosevelt clark partners$|^related midwest$", "", "The 78",
  "lincoln yards", "^alloy property|^sterling bay$", "", "Lincoln Yards",
  "vienna beef", "^vienna beef$", "", "Vienna Beef",
  "buona beef", "^buona\\b", "", "Buona Beef",
  "home run inn", "^home run inn$", "", "Home Run Inn",
  "testa produce", "^testa produce$", "", "Testa Produce",
  "method products", "^method products$", "", "Method Products",
  "gotham greens", "^gotham greens$", "", "Gotham Greens",
  "swedish covenant", "^swedish covenant", "", "Swedish Covenant Hospital",
  "sinai tomorrow|mount sinai|sinai health", "^sinai health system$|^mount sinai hospital", "", "Sinai Health",
  "loretto hospital", "^loretto hospital$", "", "Loretto Hospital",
  "rush university", "^rush university", "", "Rush University",
  "st\\. bernard|saint bernard hospital", "^saint bernard hospital$|^st bernard hospital$", "", "St. Bernard Hospital",
  "comer foundation|gary comer", "^gary comer youth center$|^comer foundation$", "", "Gary Comer",
  "ucan", "^uhlich childrens advantage network$|^ucan$", "", "UCAN",
  "by the hand", "^by the hand club for kids$", "", "By The Hand Club",
  "harper court", "^harper court\\b|^vermillion development$", "", "Harper Court",
  "hillshire brands", "^hillshire brands$|^tyson foods$", "", "Hillshire Brands",
  "chicago mercantile|cme group", "^cme group$|^chicago mercantile exchange$", "", "CME Group",
  "united airlines", "^united airlines$", "", "United Airlines",
  "motorola", "^motorola mobility$|^motorola solutions$", "", "Motorola",
  "conagra", "^conagra", "", "ConAgra",
  "walgreens", "^walgreens$|^walgreen$", "", "Walgreens",
  "whole foods", "^whole foods market$", "", "Whole Foods",
  "coca cola|great lakes coca", "^great lakes coca cola$|^coca cola", "", "Coca-Cola",
  "pepsico|pepsi", "^pepsico$", "", "PepsiCo",
  "ford motor", "^ford motor$", "", "Ford Motor",
  "mariano|roundy", "^roundys\\b|^marianos\\b", "", "Mariano's / Roundy's",
  "hyatt place", "^hyatt place", "", "Hyatt Place",
  "tribune|freedom center", "^tribune (?:publishing|media|real estate|chicago)$", "", "Tribune",
  "logan theater", "^logan theater$", "", "Logan Theater",
  "uptake", "^uptake technologies$", "", "Uptake",
  "glassdoor", "^glassdoor$", "", "Glassdoor",
  "gogo", "^gogo\\b", "", "Gogo",
  "sram", "^sram$", "", "SRAM",
  "uber", "^uber technologies$", "", "Uber",
  "amazon", "^amazon com$|^amazon$", "", "Amazon",
  "caterpillar", "^caterpillar$", "", "Caterpillar",
  "navistar", "^navistar$", "", "Navistar",
  "abbvie", "^abbvie$", "", "AbbVie",
  "baxter", "^baxter international$", "", "Baxter",
  "old post office|601w", "^601w\\b|^old post office$", "", "Old Post Office / 601W",
  "167\\s+(?:n\\.?\\s*)?green", "^167 green$", "", "167 N Green",
  "320\\s+(?:n\\.?\\s*)?sangamon", "^320 n sangamon$", "", "320 N Sangamon",
  "1000\\s+(?:w\\.?\\s*)?fulton", "^1000 w fulton$", "", "1000 W Fulton",
  "1200\\s+(?:w\\.?\\s*)?carroll", "^1200 w carroll$", "", "1200 W Carroll"
)

deal_blobs <- deals |>
  left_join(matters, by = "matter_id", relationship = "one-to-one") |>
  mutate(blob = tolower(paste(coalesce(portal_project_name, ""), coalesce(developer_entity, ""), coalesce(title, ""), sep = " | ")))

m_tier4 <- lapply(seq_len(nrow(curated_project_aliases)), function(r) {
  d_hit <- grepl(curated_project_aliases$deal_pat[r], deal_blobs$blob, perl = TRUE)
  c_hit <- grepl(curated_project_aliases$client_pat[r], clients_uniq$client_norm, perl = TRUE)
  if (nzchar(curated_project_aliases$exclude_pat[r])) {
    c_hit <- c_hit & !grepl(curated_project_aliases$exclude_pat[r], clients_uniq$client_norm, perl = TRUE)
  }
  if (!any(d_hit) || !any(c_hit)) return(tibble())
  tidyr::crossing(
    matter_id = deal_blobs$matter_id[d_hit],
    client_norm = clients_uniq$client_norm[c_hit]
  ) |>
    mutate(
      match_tier = "tier4_curated_project_alias",
      is_parent_group_match = curated_project_aliases$label[r] %in% c("The 78", "Lincoln Yards", "Casa Queretaro / Resurrection Project", "Imani Village / Trinity UCC", "Foundry Park / JDL", "Old Post Office / 601W"),
      matched_group = curated_project_aliases$label[r],
      match_evidence = paste0("curated_alias: ", curated_project_aliases$label[r])
    )
}) |>
  bind_rows()

# Deduplicate (matter_id, client_norm) keeping highest-priority match tier.
tier_rank <- c(
  tier1_exact_deal_or_eds_entity = 1L,
  tier3_exact_portal_project_name = 2L,
  tier4_curated_project_alias = 3L,
  tier2_parent_developer_group = 4L
)

matter_client_pairs <- bind_rows(m_tier1, m_tier2, m_tier3, m_tier4) |>
  mutate(t_rank = unname(tier_rank[match_tier])) |>
  arrange(matter_id, client_norm, t_rank, match_evidence) |>
  group_by(matter_id, client_norm) |>
  summarise(
    match_tier = first(match_tier),
    is_parent_group_match = all(is_parent_group_match),
    matched_group = first(matched_group[!is.na(matched_group)]),
    match_evidence = paste(unique(match_evidence), collapse = " ; "),
    .groups = "drop"
  )

cat(sprintf(
  "Matched (matter_id, client_norm) pairs: %d across %d unique matters (%d passed) and %d unique client_norm (excluded %d bank/syndicator queries).\n",
  nrow(matter_client_pairs),
  n_distinct(matter_client_pairs$matter_id),
  sum(unique(matter_client_pairs$matter_id) %in% deals$matter_id[deals$passed_flag]),
  n_distinct(matter_client_pairs$client_norm),
  n_bank_excluded
))

# Expand to full registration rows (2010-2026) and tag deal-window (+/- 2 years around introduction/file year).
deal_meta <- deals |>
  select(
    matter_id, record_number, file_year, passed_flag, is_rda_amendment,
    introduction_date, final_action_date, ward, alderman, tif_district,
    portal_project_name, developer_entity, developer_group, tif_amount
  )

client_links <- matter_client_pairs |>
  inner_join(deal_meta, by = "matter_id", relationship = "many-to-one") |>
  inner_join(reg_all, by = "client_norm", relationship = "many-to-many") |>
  mutate(
    year_diff_from_file = year - file_year,
    in_deal_window_pm2y = abs(year_diff_from_file) <= 2L,
    in_active_lobbyist_window = file_year >= 2014L,
    client_link_id = sprintf("cl_%06d", row_number())
  ) |>
  select(
    client_link_id, matter_id, record_number, file_year, passed_flag, is_rda_amendment,
    ward, alderman, tif_district, portal_project_name, developer_group, tif_amount,
    match_tier, is_parent_group_match, matched_group, match_evidence,
    reg_year = year, reg_source, year_diff_from_file, in_deal_window_pm2y, in_active_lobbyist_window,
    lobbyist_id, lobbyist_name, lobbyist_person_norm, employer_name, employer_std,
    client_id, client_name, client_norm
  )

SaveData(client_links, "client_link_id", "../output/tif_lobbyist_client_links.parquet", compression = "zstd")

# --- 5. Link Quarterly Lobbying Activity (2014-2026) ---
classify_agency <- function(dept) {
  d <- toupper(trimws(coalesce(dept, "")))
  case_when(
    grepl("CITY COUNCIL|ALDERM|ALDERP", d) ~ "City Council / Aldermen",
    grepl("PLANNING AND DEV", d) ~ "DPD (Planning & Dev)",
    grepl("HOUSING AND ECONOMIC|DEPT OF HOUSING|\\bDOH\\b", d) ~ "HED / Dept of Housing",
    grepl("MAYOR", d) ~ "Mayor's Office",
    grepl("ZONING COMMITTEE", d) ~ "Zoning Committee",
    grepl("ZONING BOARD", d) ~ "Zoning Board of Appeals",
    grepl("PLANNING COMMISSION|PLAN COMMISSION", d) ~ "Plan Commission",
    grepl("LAW DEPARTMENT", d) ~ "Law Department",
    grepl("^FINANCE|FINANCE COMMITTEE|COMPTROLLER|BUDGET", d) ~ "Finance / Budget",
    grepl("COMMITTEES OF THE CITY COUNCIL", d) ~ "City Council Committees",
    grepl("TRANSPORTATION|\\bCDOT\\b", d) ~ "CDOT (Transportation)",
    grepl("BUILDINGS", d) ~ "Dept of Buildings",
    grepl("LANDMARKS", d) ~ "Landmarks Commission",
    grepl("HOUSING AUTHORITY|\\bCHA\\b", d) ~ "CHA",
    grepl("PARK DISTRICT", d) ~ "Park District",
    grepl("ASSETS, INFORMATION|FLEET|2FM|AIS", d) ~ "AIS / Fleet",
    TRUE ~ "Other City Agency"
  )
}

act_raw <- read_chr_csv("../input/lobbying_activity.csv") |>
  transmute(
    lobbying_activity_id,
    period_start = parse_iso_date(period_start),
    period_end = parse_iso_date(period_end),
    created_date = parse_iso_date(created_date),
    act_year = as.integer(format(period_start, "%Y")),
    action = str_squish(coalesce(action, "")),
    action_sought = str_squish(coalesce(action_sought, "")),
    department = str_squish(coalesce(department, "")),
    client_id = trimws(coalesce(client_id, "")),
    client_name = str_squish(coalesce(client_name, "")),
    client_norm = norm_org(client_name),
    lobbyist_id = trimws(coalesce(lobbyist_id, "")),
    lobbyist_name = str_squish(paste(coalesce(lobbyist_first_name, ""), coalesce(lobbyist_last_name, ""))),
    lobbyist_person_norm = norm_person(lobbyist_name)
  ) |>
  # Deduplicate identical re-submitted rows (same filing tuple differing only by created_date), keeping latest.
  arrange(desc(created_date)) |>
  distinct(period_start, lobbyist_id, client_id, department, action, action_sought, .keep_all = TRUE) |>
  left_join(lob_roster |> select(year, lobbyist_id, employer_std), by = c("act_year" = "year", "lobbyist_id"), relationship = "many-to-one") |>
  left_join(lob_id_to_person |> select(lobbyist_id, latest_employer_std), by = "lobbyist_id", relationship = "many-to-one") |>
  mutate(
    employer_std = coalesce(employer_std, latest_employer_std),
    agency_group = classify_agency(department),
    is_dev_agency = agency_group %in% c(
      "City Council / Aldermen", "DPD (Planning & Dev)", "HED / Dept of Housing",
      "Mayor's Office", "Zoning Committee", "Zoning Board of Appeals", "Plan Commission",
      "Law Department", "Finance / Budget", "City Council Committees", "CDOT (Transportation)",
      "Dept of Buildings", "Landmarks Commission"
    ),
    is_explicit_tif_mention = grepl(
      "\\btif\\b|tax increment|redevelopment agreement|\\brda\\b|\\btif\\s+district",
      tolower(action_sought), perl = TRUE
    ),
    is_zoning_or_financing_mention = grepl(
      "zoning|planned development|\\bpd\\b|lihtc|tax credit|low income housing|affordable housing|multifamily|multi-family|housing loan|city loan|city financing|nof|neighborhood opportunity|bond|land sale|negotiated sale|anlap|vacat|alley|dedication|landmark|class [6789abc]",
      tolower(action_sought), perl = TRUE
    )
  ) |>
  select(-latest_employer_std)

act_links <- matter_client_pairs |>
  inner_join(deal_meta, by = "matter_id", relationship = "many-to-one") |>
  inner_join(act_raw, by = "client_norm", relationship = "many-to-many") |>
  mutate(
    days_from_intro = as.integer(period_start - introduction_date),
    in_deal_window_pm2y = abs(act_year - file_year) <= 2L,
    # For parent-group matches (e.g. Related Midwest), flag rows that are plausibly development/TIF-related in the deal window.
    is_project_relevant_activity = in_deal_window_pm2y & (
      !is_parent_group_match | is_explicit_tif_mention | is_zoning_or_financing_mention | is_dev_agency
    ),
    activity_link_id = sprintf("al_%07d", row_number())
  ) |>
  select(
    activity_link_id, matter_id, record_number, file_year, passed_flag, ward, alderman,
    portal_project_name, developer_group, tif_amount,
    match_tier, is_parent_group_match, matched_group,
    period_start, period_end, act_year, days_from_intro, in_deal_window_pm2y,
    lobbyist_id, lobbyist_name, lobbyist_person_norm, employer_std,
    client_id, client_name, client_norm,
    department, agency_group, is_dev_agency, action, action_sought,
    is_explicit_tif_mention, is_zoning_or_financing_mention, is_project_relevant_activity,
    created_date
  )

cat(sprintf(
  "Linked lobbying activity rows (2014-2026): %d total (%d explicit TIF/RDA mentions; %d distinct matters; %d distinct matters with explicit TIF/RDA mention).\n",
  nrow(act_links),
  sum(act_links$is_explicit_tif_mention),
  n_distinct(act_links$matter_id),
  n_distinct(act_links$matter_id[act_links$is_explicit_tif_mention])
))
SaveData(act_links, "activity_link_id", "../output/tif_lobbying_activity_links.parquet", compression = "zstd")

# --- 6. Link Quarterly Lobbyist Compensation (2014-2026) ---
comp_raw <- read_chr_csv("../input/lobbyist_compensation.csv") |>
  transmute(
    period_start = parse_iso_date(period_start),
    period_end = parse_iso_date(period_end),
    created_date = parse_iso_date(created_date),
    comp_year = as.integer(format(period_start, "%Y")),
    lobbyist_id = trimws(coalesce(lobbyist_id, "")),
    lobbyist_name = str_squish(paste(coalesce(lobbyist_first_name, ""), coalesce(lobbyist_last_name, ""))),
    lobbyist_person_norm = norm_person(lobbyist_name),
    client_id = trimws(coalesce(client_id, "")),
    client_name = str_squish(coalesce(client_name, "")),
    client_norm = norm_org(client_name),
    compensation_amount = suppressWarnings(as.numeric(gsub("[$, ]", "", compensation_amount)))
  ) |>
  filter(is.finite(compensation_amount)) |>
  arrange(desc(created_date)) |>
  distinct(period_start, lobbyist_id, client_id, .keep_all = TRUE) |>
  left_join(lob_roster |> select(year, lobbyist_id, employer_std), by = c("comp_year" = "year", "lobbyist_id"), relationship = "many-to-one") |>
  left_join(lob_id_to_person |> select(lobbyist_id, latest_employer_std), by = "lobbyist_id", relationship = "many-to-one") |>
  mutate(employer_std = coalesce(employer_std, latest_employer_std)) |>
  select(-latest_employer_std)

comp_links <- matter_client_pairs |>
  inner_join(deal_meta, by = "matter_id", relationship = "many-to-one") |>
  inner_join(comp_raw, by = "client_norm", relationship = "many-to-many") |>
  mutate(
    in_deal_window_pm2y = abs(comp_year - file_year) <= 2L,
    comp_record_key = paste(period_start, lobbyist_id, client_id, sep = "|"),
    comp_link_id = sprintf("cp_%07d", row_number())
  ) |>
  select(
    comp_link_id, comp_record_key, matter_id, record_number, file_year, passed_flag, ward, alderman,
    portal_project_name, developer_group, tif_amount,
    match_tier, is_parent_group_match, matched_group,
    period_start, period_end, comp_year, in_deal_window_pm2y,
    lobbyist_id, lobbyist_name, lobbyist_person_norm, employer_std,
    client_id, client_name, client_norm, compensation_amount, created_date
  )

SaveData(comp_links, "comp_link_id", "../output/tif_lobbyist_compensation_links.parquet", compression = "zstd")

# --- 7. Clean & Classify Lobbyist Political Contributions (2014-2026) ---
# Match all 9,315 Board of Ethics contribution recipients to Chicago aldermen, mayors, citywide
# officials, and ward organizations (keeping federal/state races and ward orgs clearly flagged!).
contrib_raw <- read_chr_csv("../input/lobbyist_contributions.csv") |>
  transmute(
    period_start = parse_iso_date(period_start),
    period_end = parse_iso_date(period_end),
    created_date = parse_iso_date(created_date),
    contribution_date_raw = trimws(coalesce(contribution_date, "")),
    recipient_raw = str_squish(coalesce(recipient, "")),
    amount = suppressWarnings(as.numeric(gsub("[$, ]", "", amount))),
    lobbyist_id = trimws(coalesce(lobbyist_id, "")),
    lobbyist_name = str_squish(paste(coalesce(lobbyist_first_name, ""), coalesce(lobbyist_last_name, ""))),
    lobbyist_person_norm = norm_person(lobbyist_name)
  ) |>
  filter(is.finite(amount), amount != 0) |>
  mutate(
    # Repair two-digit year typos (e.g. 0026-09-08 inside Q3 2026 -> 2026-09-08).
    raw_yr = suppressWarnings(as.integer(substr(contribution_date_raw, 1L, 4L))),
    raw_md = substr(contribution_date_raw, 5L, 10L),
    pd_yr = as.integer(format(period_start, "%Y")),
    date_was_two_digit_typo = !is.na(raw_yr) & raw_yr >= 10L & raw_yr <= 30L & abs((2000L + raw_yr) - pd_yr) <= 1L,
    fixed_str = if_else(date_was_two_digit_typo, sprintf("%04d%s", 2000L + raw_yr, raw_md), substr(contribution_date_raw, 1L, 10L)),
    contribution_date = suppressWarnings(as.Date(fixed_str, format = "%Y-%m-%d")),
    # If date is still implausible (<2008 or >2027), set NA and track flag; keep period_start for year fallback.
    date_implausible = is.na(contribution_date) | contribution_date < as.Date("2008-01-01") | contribution_date > as.Date("2027-01-31"),
    contribution_date = if_else(date_implausible, as.Date(NA), contribution_date),
    contrib_date_eff = coalesce(contribution_date, period_start),
    contrib_year = as.integer(format(contrib_date_eff, "%Y")),
    recipient_low = tolower(recipient_raw),
    recipient_norm = str_squish(gsub("[^a-z0-9]+", " ", gsub("['’`]", "", recipient_low)))
  ) |>
  arrange(desc(created_date)) |>
  distinct(period_start, lobbyist_id, contrib_date_eff, recipient_norm, amount, .keep_all = TRUE) |>
  left_join(lob_roster |> select(year, lobbyist_id, employer_std), by = c("contrib_year" = "year", "lobbyist_id"), relationship = "many-to-one") |>
  left_join(lob_id_to_person |> select(lobbyist_id, latest_employer_std), by = "lobbyist_id", relationship = "many-to-one") |>
  mutate(employer_std = coalesce(employer_std, latest_employer_std)) |>
  select(-latest_employer_std, -raw_yr, -raw_md, -pd_yr, -fixed_str)

# Count how many lobbyists at the SAME standardized employer reported the exact same (date, recipient, amount).
# Cross-check against ISBE confirmed that same-day same-firm duplicates (e.g., two Cozen O'Connor lobbyists
# both reporting $500 to Citizens for Waguespack on 2026-08-13) reflect ONE firm check, not two separate gifts.
contrib_raw <- contrib_raw |>
  group_by(contrib_date_eff, recipient_norm, amount, employer_std) |>
  mutate(n_same_day_same_firm = if_else(is.na(employer_std), 1L, n())) |>
  ungroup() |>
  mutate(
    boec_firm_dedup_key = if_else(
      !is.na(employer_std) & n_same_day_same_firm > 1L,
      paste("FIRM", contrib_date_eff, recipient_norm, sprintf("%.2f", amount), employer_std, sep = "|"),
      paste("IND", period_start, lobbyist_id, contrib_date_eff, recipient_norm, sprintf("%.2f", amount), sep = "|")
    ),
    is_firm_or_pac_note = grepl(
      "made by|sponsored by|from .*?(?:llc|llp|pc|inc|pac|committee)|on behalf of|firm check|pac check|corporate",
      recipient_low, perl = TRUE
    ),
    is_federal_or_non_city_office = grepl(
      "\\bfor congress\\b|congressional|\\bu\\.?s\\.?\\s*(?:house|senate|rep)\\b|\\bfor (?:u\\.?s\\.?\\s*)?senate\\b|\\bfor state (?:rep|senate)|\\bstate rep|\\bstate senate|\\bfor governor\\b|\\bfor president\\b|\\bfor attorney general\\b|\\bfor secretary of state\\b|\\bfor comptroller\\b|\\bfor county\\b|\\bcook county\\b|\\bfor assessor\\b|\\bfor state'?s attorney\\b|\\bfor sheriff\\b|\\bfor judge\\b|\\bcircuit court\\b|\\bappellate\\b|\\bsupreme court\\b|\\bfor water reclamation\\b|\\bmwrd\\b|\\bfor coroner\\b|\\bfor recorder\\b|\\bfor board of review\\b|\\billinois house\\b|\\billinois senate\\b|\\bactblue\\b|\\bwinred\\b|\\bdccc\\b|\\bdscc\\b|\\bdnc\\b|democratic party of illinois|campaign for congress",
      recipient_low, perl = TRUE
    ) & !grepl("\\b(?:for alderm|for alderw|for alderp|for mayor|city clerk|city treasurer)\\b", recipient_low, perl = TRUE)
  )

# Classify each distinct recipient_norm cleanly against Chicago aldermen (serving >= 2006), Mayors,
# City Clerk/Treasurer, and Ward Democratic/Independent organizations.
ald_2006 <- alderman_terms |>
  filter(end_date >= as.Date("2006-01-01")) |>
  group_by(alderman) |>
  summarise(wards = paste(sort(unique(ward)), collapse = ","), primary_ward = last(ward), .groups = "drop")

# Ordered exact/regex rules for Chicago Mayors, Citywide officers, nicknames, and disambiguated aldermen.
# IMPORTANT: Disambiguate shared surnames (Smith, Moore, Burke, O'Connor, Burnett, Mell, Scott,
# Coleman, Jackson, Thompson, Rodriguez, Lopez, Harris, Daley, Taylor, Brown, Williams, Hall, Lee,
# Murphy, Ramirez, Robinson, Martin, Stone, Thomas, Rush, Evans, Austin, Jones, Brooks, Green, King,
# Allen, Shaw, Baker, Rice, Cruz, Flores, Fuentes, Gutierrez, Gardner/Gardiner, Ervin vs Conyears-Ervin).
recipient_rules <- tribble(
  ~pat, ~official_name, ~recipient_type, ~official_ward,
  # Citywide non-mayor (must precede Jason Ervin, etc.)
  "conyears[- ]?ervin|\\bmelissa for chicago\\b|\\bmelissa conyears\\b", "Melissa Conyears-Ervin", "citywide_other", NA_integer_,
  "\\banna valencia\\b|\\bvalencia for chicago\\b|\\bfriends for valencia\\b", "Anna Valencia", "citywide_other", NA_integer_,
  "\\bkurt summers\\b|\\bsummers for chicago\\b", "Kurt Summers", "citywide_other", NA_integer_,
  "\\bsusana mendoza\\b", "Susana Mendoza", "citywide_other", NA_integer_,
  "\\bstephanie neely\\b", "Stephanie Neely", "citywide_other", NA_integer_,
  "\\bmiguel del valle\\b", "Miguel del Valle", "citywide_other", NA_integer_,
  # Mayors (before alderman surname matches like Vi Daley or Patrick Daley Thompson)
  "\\brichard\\s*(?:m\\s*)?daley\\b", "Richard M. Daley", "mayor", NA_integer_,
  "\\brahm\\s*emanuel\\b|\\bemanuel for chicago\\b|\\bchicago forward\\b", "Rahm Emanuel", "mayor", NA_integer_,
  "\\blori\\s*lightfoot\\b|\\blightfoot for chicago\\b|\\bfriends of lightfoot\\b", "Lori Lightfoot", "mayor", NA_integer_,
  "\\bbrandon\\s*johnson\\b|\\bfriends of brandon johnson\\b", "Brandon Johnson", "mayor", NA_integer_,
  # Notable non-alderman Chicago figures to avoid mis-attribution
  "\\btoni\\s*preckwinkle\\b|\\bpreckwinkle for\\b|\\btoni for chicago\\b", "Toni Preckwinkle", "county_or_other", NA_integer_,
  "\\bgery\\s*chico\\b", "Gery Chico", "other_candidate", NA_integer_,
  "\\bkim(?:berly)?\\s*walz\\b|\\bmichael\\s*negron\\b|\\bjessica\\s*gutierrez\\b|\\baida\\s*flores\\b|\\brobert\\s*murphy\\b|\\bjoe\\s*dunne\\b|\\bheather\\s*way\\s*kitzes\\b|\\bbill\\s*thanoukos\\b", "Other Aldermanic Candidate", "other_candidate", NA_integer_,
  "\\b(?:aldermanic )?black caucus\\b|\\blatino caucus\\b|\\bchicago progressive(?: reform)?(?: caucus)?\\b|\\bchicago reform caucus\\b", "City Council Caucus PAC", "caucus_pac", NA_integer_,
  "\\b(?:paul\\s*)?vallas\\b|\\bchico for mayor\\b", "Other Mayoral Candidate", "other_candidate", NA_integer_,
  "\\bchuy\\s*garcia\\b|\\bjesus\\s*garcia\\b", "Jesus Chuy Garcia", "other_candidate", NA_integer_,
  "\\bwillie\\s*wilson\\b", "Willie Wilson", "other_candidate", NA_integer_,
  "\\bja\\s*mal\\s*green\\b", "Ja'Mal Green", "other_candidate", NA_integer_,
  "\\bkam\\s*buckner\\b", "Kam Buckner", "other_candidate", NA_integer_,
  "\\bkim\\s*foxx\\b", "Kim Foxx", "county_or_other", NA_integer_,
  "\\bfritz\\s*kaegi\\b", "Fritz Kaegi", "county_or_other", NA_integer_,
  "\\bmaria\\s*pappas\\b", "Maria Pappas", "county_or_other", NA_integer_,
  "\\bmichael\\s*(?:j\\s*)?madigan\\b", "Michael Madigan", "state_or_other", NA_integer_,
  "\\bjohn\\s*(?:j\\s*)?cullerton\\b", "John Cullerton", "state_or_other", NA_integer_,
  "\\bthomas\\s*cullerton\\b|\\btom\\s*cullerton\\b", "Tom Cullerton", "state_or_other", NA_integer_,
  "\\bdon\\s*harmon\\b", "Don Harmon", "state_or_other", NA_integer_,
  "\\bchris\\s*welch\\b", "Emanuel Chris Welch", "state_or_other", NA_integer_,
  "\\bjb\\s*pritzker\\b|\\bpritzker\\b", "JB Pritzker", "state_or_other", NA_integer_,
  "\\bmichael\\s*zalewski\\b.*\\bstate\\b|\\bmike\\s*j\\s*zalewski\\b", "Michael J. Zalewski (State Rep)", "state_or_other", NA_integer_,
  "\\byesenia\\s*lopez\\b", "Yesenia Lopez", "other_candidate", NA_integer_,
  "\\bpatrick\\s*burke\\b|\\bdan\\s*burke\\b|\\bkelly\\s*burke\\b|\\bmichael\\s*burke\\b|\\banne\\s*burke\\b|\\bthomas\\s*burke\\b", "Other Burke", "other_candidate", NA_integer_,
  "\\bdavid\\s*orr\\b|\\bkaren\\s*yarbrough\\b|\\bmonica\\s*gordon\\b|\\bgarfield\\b", "Other County", "county_or_other", NA_integer_,
  "\\btodd\\s*stroger\\b", "Todd Stroger", "county_or_other", NA_integer_,
  "\\bbobby\\s*rush\\b", "Bobby Rush", "other_candidate", NA_integer_,
  "\\bjesse\\s*jackson\\b", "Jesse Jackson Jr.", "other_candidate", NA_integer_,
  "\\brobert\\s*martwick\\b|\\brob\\s*martwick\\b|\\bsara\\s*feigenholtz\\b|\\bgreg\\s*harris\\b|\\bkam\\s*buckner\\b|\\blamont\\s*williams\\b|\\blindsay\\s*lapointe\\b|\\blindsey\\s*lapointe\\b|\\bcurtis\\s*tarver\\b|\\bmargaret\\s*croke\\b|\\bann\\s*williams\\b|\\bkelly\\s*cassidy\\b|\\bjaime\\s*andrade\\b|\\bwill\\s*guzzardi\\b|\\baaron\\s*ortiz\\b|\\belizabeth\\s*hernandez\\b|\\bangelica\\s*guerrero\\b|\\btheresa\\s*mah\\b|\\bmary\\s*flowers\\b|\\bmarcus\\s*evans\\b|\\bwill\\s*davis\\b|\\bjustin\\s*slaughter\\b|\\bkimberly\\s*dubuclet\\b|\\byehiel\\s*kalish\\b|\\bjonathan\\s*jackson\\b|\\bdelia\\s*ramirez\\b|\\bsean\\s*casten\\b|\\bmike\\s*quigley\\b|\\bjan\\s*schakowsky\\b|\\brobin\\s*kelly\\b|\\bdanny\\s*davis\\b|\\braja\\s*krishnamoorthi\\b", "Other State/Federal", "state_or_other", NA_integer_,
  "\\bmike\\s*o\\s*connor\\b|\\bjohn\\s*o\\s*connor\\b", "Other O'Connor", "other_candidate", NA_integer_,
  # Special alderman nicknames / committees / typos
  "\\bneighbors for andre\\b|\\bandre vasquez\\b", "Andre Vasquez", "alderman", 40L,
  "\\bmaria for the 49th\\b|\\bmaria hadd?en\\b|\\bfriends of hadd?en\\b", "Maria Hadden", "alderman", 49L,
  "\\brossana for 33rd\\b|\\brossana rodriguez\\b|\\brodriguez sanchez\\b|\\bpeople for rossana\\b|\\brossana for committeeperson\\b", "Rossana Rodriguez-Sanchez", "alderman", 33L,
  "\\bnew day bill conway\\b|\\bbill conway\\b|\\bwilliam conway\\b|\\bfriends of conway\\b|\\bconway for (?:democratic )?committeeman\\b", "Bill Conway", "alderman", 34L,
  "\\bwalter red(?:mond)?\\s*burnett\\b|\\bred burnett\\b", "Walter Redmond Burnett", "alderman", 27L,
  "\\bwalter\\s*burnett\\b|\\bfriends of burnett\\b", "Walter Burnett, Jr.", "alderman", 27L,
  # "Citizens for Pat McDowell" (2015-06-12, Jeanette Sublett, $1,000) verified against ISBE committee 16892
  # (Citizens for Pat Dowell, 2015-06-23, Jeanette Sublett, $1,000) as a lobbyist-filing typo for Pat Dowell.
  "\\b(?:pat|pot)\\s*(?:mc)?dowell\\b|\\bciti?r?izens? for dowell\\b|\\balderman dowell\\b|\\bfriends of dowell\\b", "Pat Dowell", "alderman", 3L,
  "\\bjoe\\s*moore\\b|\\bjoseph\\s*(?:a\\s*)?moore\\b", "Joe Moore", "alderman", 49L,
  "\\bdavid\\s*(?:h\\s*)?moore\\b", "David Moore", "alderman", 17L,
  "\\bmichele\\s*smith\\b|\\bmichelle\\s*smith\\b", "Michele Smith", "alderman", 43L,
  "\\bmary\\s*ann\\s*smith\\b", "Mary Ann Smith", "alderman", 48L,
  "\\bed(?:ward)?\\s*smith\\b", "Ed Smith", "alderman", 28L,
  "\\bed(?:ward)?\\s*(?:m\\s*)?burke\\b|\\balderman\\s*burke\\b|\\bald\\s*burke\\b|\\b(?:the\\s*)?burnham\\s*committee\\b", "Ed Burke", "alderman", 14L,
  "\\bpat(?:rick)?\\s*(?:j\\s*)?o\\s*connor\\b|\\bcitizens for o\\s*connor\\b", "Patrick O'Connor", "alderman", 40L,
  "\\bmary\\s*(?:m\\s*)?oconnor\\b|\\bmary\\s*(?:m\\s*)?o connor\\b", "Mary O'Connor", "alderman", 41L,
  "\\bmatt(?:hew)?\\s*(?:j\\s*)?oshea\\b|\\bmatt(?:hew)?\\s*(?:j\\s*)?o shea\\b|\\bfriends of oshea\\b|\\bcitizens for oshea\\b", "Matthew O'Shea", "alderman", 19L,
  "\\bdeb(?:orah|ra)?\\s*mell\\b", "Deb Mell", "alderman", 33L,
  "\\bdick\\s*mell\\b|\\brichard\\s*(?:f\\s*)?mell\\b", "Dick Mell", "alderman", 33L,
  "\\bmonique\\s*(?:l\\s*)?scott\\b", "Monique Scott", "alderman", 24L,
  "\\bmichael\\s*(?:d\\s*)?scott\\b|\\bmike\\s*scott\\b", "Michael Scott Jr.", "alderman", 24L,
  "\\bstephanie\\s*(?:d\\s*)?coleman\\b", "Stephanie Coleman", "alderman", 16L,
  "\\bshirley\\s*(?:a\\s*)?coleman\\b", "Shirley Coleman", "alderman", 16L,
  "\\bpatrick\\s*(?:d(?:aley)?\\s*)?thompson\\b|\\bdaley thompson\\b", "Patrick Daley Thompson", "alderman", 11L,
  "\\bjo\\s*ann\\s*thompson\\b", "JoAnn Thompson", "alderman", 16L,
  "\\bvi\\s*daley\\b", "Vi Daley", "alderman", 43L,
  "\\bmichael\\s*(?:d\\s*)?rodri[gq]uez\\b|\\bmike\\s*rodri[gq]uez\\b|\\bfriends of rodri[gq]uez\\b", "Michael Rodriguez", "alderman", 22L,
  "\\bray(?:mond)?\\s*(?:a\\s*)?lopez\\b|\\bfriends of lopez\\b", "Raymond Lopez", "alderman", 15L,
  "\\bmichell?e\\s*(?:a\\s*)?harris\\b|\\bfriends of michell?e harris\\b|\\bcitizens for michell?e harris\\b", "Michelle A. Harris", "alderman", 8L,
  "\\bjason\\s*(?:c\\s*)?ervin\\b|\\bcitizens for ervin\\b|\\bfriends of ervin\\b|\\balderman ervin\\b|\\bervin for committeeman\\b", "Jason Ervin", "alderman", 28L,
  "\\bproco\\s*(?:joe\\s*)?moreno\\b|\\bjoe\\s*moreno\\b|\\bcitizens for moreno\\b", "Proco Joe Moreno", "alderman", 1L,
  "\\bdan(?:iel)?\\s*la\\s*spata\\b|\\blaspata\\b", "Daniel La Spata", "alderman", 1L,
  "\\bbrian\\s*(?:k\\s*)?hopkins\\b|\\bhopkins for chicago\\b|\\bcitizens for hopkins\\b|\\bfriends of hopkins\\b|\\bald(?:erman)?\\s*hopkins\\b", "Brian Hopkins", "alderman", 2L,
  "\\bbob\\s*fioretti\\b|\\brobert\\s*(?:w\\s*)?fioretti\\b|\\bfioretti\\b", "Robert Fioretti", "alderman", 2L,
  "\\bwill(?:iam)?\\s*(?:d\\s*)?burns\\b|\\bfriends of burns\\b", "William D. Burns", "alderman", 4L,
  "\\bsophia\\s*(?:d\\s*)?king\\b|\\bsophia for chicago\\b", "Sophia King", "alderman", 4L,
  "\\blamont\\s*(?:j\\s*)?robinson\\b", "Lamont Robinson", "alderman", 4L,
  "\\bleslie\\s*(?:a\\s*)?hairston\\b|\\bhairston\\b", "Leslie Hairston", "alderman", 5L,
  "\\bdesmon\\s*(?:c\\s*)?yancy\\b|\\byancy\\b", "Desmon Yancy", "alderman", 5L,
  "\\brod(?:erick)?\\s*(?:t\\s*)?sawyer\\b|\\bsawyer for chicago\\b", "Roderick Sawyer", "alderman", 6L,
  "\\bwilliam\\s*(?:e\\s*)?hall\\b|\\bwill\\s*hall\\b", "William Hall", "alderman", 6L,
  "\\bfredrenna\\s*lyle\\b", "Fredrenna Lyle", "alderman", 6L,
  "\\bsandi\\s*jackson\\b", "Sandi Jackson", "alderman", 7L,
  "\\bnatashia\\s*holmes\\b", "Natashia Holmes", "alderman", 7L,
  "\\bgreg(?:ory)?\\s*(?:i\\s*)?mitchell\\b|\\bcitizens for mitchell\\b", "Gregory Mitchell", "alderman", 7L,
  "\\banthony\\s*(?:a\\s*)?beale?\\b|\\bbeale\\b", "Anthony Beale", "alderman", 9L,
  "\\bjohn\\s*(?:a\\s*)?pope\\b", "John Pope", "alderman", 10L,
  "\\bsusan\\s*(?:sadlowski\\s*)?garza\\b|\\bsadlowski garza\\b", "Susan Sadlowski Garza", "alderman", 10L,
  "\\bpeter\\s*(?:m\\s*)?chico\\b", "Peter Chico", "alderman", 10L,
  "\\bjames\\s*(?:a\\s*)?balcer\\b|\\bjim\\s*balcer\\b|\\bbalcer\\b", "James Balcer", "alderman", 11L,
  "\\bnich?ole\\s*(?:t\\s*)?lee\\b", "Nicole Lee", "alderman", 11L,
  "\\bgeorge\\s*(?:a\\s*)?cardenas\\b|\\bcardenas\\b", "George Cardenas", "alderman", 12L,
  "\\banabel\\s*abarca\\b|\\babarca\\b", "Anabel Abarca", "alderman", 12L,
  "\\bjulia\\s*(?:m\\s*)?ramirez\\b|\\bramirez for 12(?:th)?\\b", "Julia Ramirez", "alderman", 12L,
  "\\bmarty\\s*quinn\\b|\\bmartin\\s*(?:j\\s*)?quinn\\b", "Marty Quinn", "alderman", 13L,
  "\\bjeylu\\s*(?:b\\s*)?gutierrez\\b|\\bgutierrez for 14th\\b", "Jeylu Gutierrez", "alderman", 14L,
  "\\btoni\\s*(?:l\\s*)?foulkes\\b|\\bfoulkes\\b", "Toni Foulkes", "alderman", 16L,
  "\\blatasha\\s*(?:r\\s*)?thomas\\b", "Latasha Thomas", "alderman", 17L,
  "\\blona\\s*lane\\b", "Lona Lane", "alderman", 18L,
  "\\bderrick\\s*(?:g\\s*)?curtis\\b", "Derrick Curtis", "alderman", 18L,
  "\\bwillie\\s*(?:b\\s*)?cochran\\b|\\bcochran\\b", "Willie Cochran", "alderman", 20L,
  "\\bjeanette\\s*(?:b\\s*)?taylor\\b|\\bjeanette taylor\\b", "Jeanette Taylor", "alderman", 20L,
  "\\bhoward\\s*(?:b\\s*)?brookins\\b|\\bbrookins\\b", "Howard Brookins", "alderman", 21L,
  "\\bronnie\\s*(?:l\\s*)?mosley\\b|\\bmosley\\b", "Ronnie Mosley", "alderman", 21L,
  "\\bricardo\\s*(?:a\\s*)?munoz\\b|\\bmunoz\\b", "Ricardo Munoz", "alderman", 22L,
  "\\bmichael\\s*(?:r\\s*)?zalewski\\b|\\bmike\\s*zalewski\\b|\\balderman zalewski\\b|\\bcitizens for zalewski\\b", "Michael Zalewski", "alderman", 23L,
  "\\bsilvana\\s*tabares\\b|\\btabares\\b", "Silvana Tabares", "alderman", 23L,
  "\\bmichael\\s*(?:d\\s*)?chandler\\b|\\bmike\\s*chandler\\b", "Michael Chandler", "alderman", 24L,
  "\\bsharon\\s*(?:denise\\s*)?dixon\\b", "Sharon Denise Dixon", "alderman", 24L,
  "\\bdann?y\\s*(?:s\\s*)?solis\\b|\\bdaniel\\s*(?:s\\s*)?solis\\b|\\bcitizens for solis\\b|\\bsolis for\\b", "Daniel Solis", "alderman", 25L,
  "\\bbyron\\s*sigcho\\b|\\bsigcho\\s*lopez\\b", "Byron Sigcho-Lopez", "alderman", 25L,
  "\\broberto\\s*maldonado\\b|\\bmaldonado\\b", "Roberto Maldonado", "alderman", 26L,
  "\\bjessie\\s*fuentes\\b|\\bfriends of fuentes\\b", "Jessie Fuentes", "alderman", 26L,
  "\\bdeborah\\s*(?:l\\s*)?graham\\b|\\bdeb\\s*graham\\b", "Deborah Graham", "alderman", 29L,
  "\\bchris\\s*(?:e\\s*)?taliaferr?o\\b|\\btaliaferr?o\\b", "Chris Taliaferro", "alderman", 29L,
  "\\bariel\\s*(?:e\\s*)?reboyras\\b|\\breboyras\\b", "Ariel Reboyras", "alderman", 30L,
  "\\bruth\\s*cruz\\b", "Ruth Cruz", "alderman", 30L,
  "\\bray(?:mond)?\\s*(?:a\\s*)?suarez\\b|\\bcitizens for suarez\\b", "Ray Suarez", "alderman", 31L,
  "\\bmilagros\\s*(?:m\\s*)?santiago\\b|\\bmilly\\s*santiago\\b", "Milagros Santiago", "alderman", 31L,
  "\\bfelix\\s*cardona\\b|\\bcardona\\b", "Felix Cardona Jr.", "alderman", 31L,
  "\\bscott\\s*waguespac?k\\b|\\bwaguespac?k\\b", "Scott Waguespack", "alderman", 32L,
  "\\bcarrie\\s*(?:m\\s*)?austin\\b|\\baustin for 34\\b|\\bcitizens for austin\\b", "Carrie Austin", "alderman", 34L,
  "\\brey\\s*colon\\b|\\bcolon for 35\\b", "Rey Colon", "alderman", 35L,
  "\\bcarlos\\s*ramirez\\s*rosa\\b|\\bramirez\\s*rosa\\b|\\bcarlos for chicago\\b", "Carlos Ramirez-Rosa", "alderman", 35L,
  "\\banthony\\s*quezada\\b|\\bquezada\\b|\\bpeople for anthony\\b", "Anthony Quezada", "alderman", 35L,
  "\\bnicholas\\s*(?:a\\s*)?sposato\\b|\\bnick\\s*sposato\\b|\\bsposato\\b", "Nicholas Sposato", "alderman", 38L,
  "\\bgilbert\\s*villegas\\b|\\bgil\\s*villegas\\b|\\bvillegas\\b", "Gilbert Villegas", "alderman", 36L,
  "\\bemma\\s*(?:m\\s*)?mitts\\b|\\bmitts\\b", "Emma Mitts", "alderman", 37L,
  "\\btim(?:othy)?\\s*(?:m\\s*)?cullerton\\b", "Timothy Cullerton", "alderman", 38L,
  "\\bmargaret\\s*laurino\\b|\\bmarge\\s*laurino\\b|\\blaurino\\b", "Margaret Laurino", "alderman", 39L,
  "\\bsamantha\\s*(?:m\\s*)?nugent\\b|\\bnugent\\b", "Samantha Nugent", "alderman", 39L,
  "\\banthony\\s*(?:v\\s*)?napolitano\\b|\\bnapolitano\\b", "Anthony Napolitano", "alderman", 41L,
  "\\bbrendan\\s*reilly\\b|\\breilly for chicago\\b|\\bcitizens for (?:alderman )?reilly\\b|\\bfriends of reilly\\b", "Brendan Reilly", "alderman", 42L,
  "\\btimmy\\s*knudsen\\b|\\bknudsen\\b", "Timmy Knudsen", "alderman", 43L,
  "\\btom\\s*tunney\\b|\\bthomas\\s*(?:m\\s*)?tunney\\b|\\btunney\\b", "Tom Tunney", "alderman", 44L,
  "\\bbennett\\s*(?:r\\s*)?lawson\\b|\\blawson for 44\\b", "Bennett Lawson", "alderman", 44L,
  "\\bjohn\\s*(?:s\\s*)?arena\\b|\\bfriends of arena\\b|\\bcitizens for arena\\b", "John Arena", "alderman", 45L,
  "\\bjim\\s*gardin?er\\b|\\bjames\\s*(?:m\\s*)?gardin?er\\b|\\bfriends of gardin?er\\b", "Jim Gardiner", "alderman", 45L,
  "\\bjames\\s*(?:m\\s*)?cappleman\\b|\\bjim\\s*cappleman\\b|\\bcappleman\\b", "James Cappleman", "alderman", 46L,
  "\\bangela\\s*clay\\b", "Angela Clay", "alderman", 46L,
  "\\bameya\\s*pawar\\b|\\bpawar\\b", "Ameya Pawar", "alderman", 47L,
  "\\bmatt\\s*martin\\b|\\bmatthew\\s*martin\\b", "Matt Martin", "alderman", 47L,
  "\\bharry\\s*osterman\\b|\\bosterman\\b", "Harry Osterman", "alderman", 48L,
  "\\bleni\\s*manaa\\b|\\bmanaa\\s*hoppenworth\\b", "Leni Manaa-Hoppenworth", "alderman", 48L,
  "\\bdeb(?:ra|orah)\\s*(?:l\\s*)?silverstein\\b|\\bsilverstein for 50\\b|\\bfriends (?:of|for) silverstein\\b", "Debra Silverstein", "alderman", 50L,
  "\\bmanuel\\s*flores\\b|\\bmanny\\s*flores\\b", "Manuel Flores", "alderman", 1L,
  "\\bvirginia\\s*rugai\\b", "Virginia Rugai", "alderman", 19L,
  "\\bbrian\\s*doherty\\b", "Brian Doherty", "alderman", 41L,
  "\\bpatrick\\s*levar\\b|\\bpat\\s*levar\\b", "Patrick Levar", "alderman", 45L,
  "\\bhelen\\s*shiller\\b", "Helen Shiller", "alderman", 46L,
  "\\beugene\\s*schulter\\b|\\bgene\\s*schulter\\b", "Eugene Schulter", "alderman", 47L,
  "\\bbernard\\s*stone\\b|\\bbernie\\s*stone\\b", "Bernard Stone", "alderman", 50L,
  "\\bbilly\\s*ocasio\\b", "Billy Ocasio", "alderman", 26L,
  "\\bisaac\\s*carothers\\b", "Isaac Carothers", "alderman", 29L,
  "\\bwilliam\\s*banks\\b|\\bbill\\s*banks\\b", "William Banks", "alderman", 36L,
  "\\bthomas\\s*allen\\b", "Thomas Allen", "alderman", 38L,
  "\\bfrank\\s*olivo\\b", "Frank Olivo", "alderman", 13L,
  "\\bthomas\\s*murphy\\b", "Thomas Murphy", "alderman", 18L,
  "\\bshirley\\s*newsome\\b", "Shirley Newsome", "alderman", 4L,
  "\\bdorothy\\s*tillman\\b", "Dorothy Tillman", "alderman", 3L,
  "\\bmadeline\\s*haithcock\\b", "Madeline Haithcock", "alderman", 2L
)

uniq_recips <- contrib_raw |>
  distinct(recipient_norm) |>
  mutate(
    official_name = NA_character_,
    recipient_type = NA_character_,
    official_ward = NA_integer_
  )

for (r in seq_len(nrow(recipient_rules))) {
  hit <- is.na(uniq_recips$recipient_type) & grepl(recipient_rules$pat[r], uniq_recips$recipient_norm, perl = TRUE)
  if (any(hit)) {
    uniq_recips$official_name[hit] <- recipient_rules$official_name[r]
    uniq_recips$recipient_type[hit] <- recipient_rules$recipient_type[r]
    uniq_recips$official_ward[hit] <- recipient_rules$official_ward[r]
  }
}

# Detect Ward Democratic/Independent/Republican organizations (strict word boundary so 23rd != 3rd!).
ward_org_m <- stringr::str_match(
  uniq_recips$recipient_norm,
  "\\b([1-4]?[0-9]|50)(?:st|nd|rd|th)?\\s+ward\\s+(?:reg(?:ular)?\\s+)?(?:democratic|democrats|dems|dem|republican|gop|independent|united|working|org|organization|pac|committeeman|committeeperson)"
)
ward_org_rev <- stringr::str_match(
  uniq_recips$recipient_norm,
  "\\b(?:democratic|republican)\\s+(?:party|organization|org)\\s+of\\s+(?:the\\s+)?([1-4]?[0-9]|50)(?:st|nd|rd|th)?\\s+ward\\b"
)
ward_num_hit <- coalesce(ward_org_m[, 2], ward_org_rev[, 2])
# Also match spelled-out ordinal wards (e.g. "Eighth Ward Regular Democratic Organization")
ord_map <- c(
  first = "1", second = "2", third = "3", fourth = "4", fifth = "5", sixth = "6", seventh = "7",
  eighth = "8", ninth = "9", tenth = "10", eleventh = "11", twelfth = "12", thirteenth = "13",
  fourteenth = "14", fifteenth = "15", sixteenth = "16", seventeenth = "17", eighteenth = "18",
  nineteenth = "19", twentieth = "20", thirtieth = "30", fortieth = "40", fiftieth = "50"
)
for (ow in names(ord_map)) {
  hit_o <- is.na(ward_num_hit) & grepl(paste0("\\b", ow, "\\s+ward\\s+(?:reg(?:ular)?\\s+)?(?:democratic|democrats|dems|republican|org|organization|party)"), uniq_recips$recipient_norm, perl = TRUE)
  if (any(hit_o)) ward_num_hit[hit_o] <- unname(ord_map[ow])
}
is_wo <- is.na(uniq_recips$recipient_type) & !is.na(ward_num_hit)
uniq_recips$official_ward[is_wo] <- as.integer(ward_num_hit[is_wo])
uniq_recips$official_name[is_wo] <- sprintf("Ward %d Party Organization", uniq_recips$official_ward[is_wo])
uniq_recips$recipient_type[is_wo] <- "ward_organization"

# Also detect "X ward" aldermanic challenger/other committees if still unmatched.
uniq_recips$recipient_type[is.na(uniq_recips$recipient_type)] <- "unclassified_other"

contrib_clean <- contrib_raw |>
  left_join(uniq_recips, by = "recipient_norm", relationship = "many-to-one") |>
  mutate(
    contrib_record_key = paste(period_start, lobbyist_id, contrib_date_eff, recipient_norm, sprintf("%.2f", amount), sep = "|"),
    # If an alderman is running for Congress (e.g. Pat Dowell for Congress, Raymond Lopez for Congress),
    # keep official_name but set recipient_type = "alderman_federal_or_other_office" so it is never conflated with ward campaign funds.
    recipient_type = if_else(recipient_type == "alderman" & is_federal_or_non_city_office,
      "alderman_federal_or_other_office", recipient_type)
  )

# Resolve leadership role (Finance Chair / Zoning Chair / Mayor) on the EXACT contribution date.
lookup_role_on_date <- function(names_vec, dates_vec, role_target) {
  sub <- leadership_terms |> filter(role == role_target)
  out <- rep(FALSE, length(names_vec))
  for (r in seq_len(nrow(sub))) {
    hit <- !is.na(names_vec) & !is.na(dates_vec) &
      names_vec == sub$official_name[r] &
      dates_vec >= sub$start_date[r] & dates_vec <= sub$end_date[r]
    out[hit] <- TRUE
  }
  out
}

contrib_clean <- contrib_clean |>
  mutate(
    recip_is_finance_chair_on_date = lookup_role_on_date(official_name, contrib_date_eff, "finance_chair"),
    recip_is_zoning_chair_on_date = lookup_role_on_date(official_name, contrib_date_eff, "zoning_chair"),
    recip_is_sitting_mayor_on_date = lookup_role_on_date(official_name, contrib_date_eff, "mayor")
  )

# Also tag which lobbyists are tied to each matter (either in the deal window +/- 2y, or ever).
matter_lobbyists <- client_links |>
  group_by(matter_id, lobbyist_person_norm) |>
  summarise(
    lob_any_direct_entity = any(!is_parent_group_match),
    lob_in_deal_window_pm2y = any(in_deal_window_pm2y),
    lob_best_tier = first(match_tier[order(unname(tier_rank[match_tier]))]),
    lob_clients_for_matter = paste(sort(unique(client_name)), collapse = " ; "),
    .groups = "drop"
  )

lob_contrib_links <- matter_lobbyists |>
  inner_join(deal_meta, by = "matter_id", relationship = "many-to-one") |>
  inner_join(contrib_clean, by = "lobbyist_person_norm", relationship = "many-to-many") |>
  mutate(
    days_from_intro = as.integer(contrib_date_eff - introduction_date),
    days_from_final = as.integer(contrib_date_eff - final_action_date),
    timing_window = case_when(
      !is.na(days_from_intro) & days_from_intro >= -730L & days_from_intro < 0L ~ "pre_24m",
      !is.na(days_from_intro) & days_from_intro >= 0L & !is.na(days_from_final) & days_from_final <= 0L ~ "during_council",
      !is.na(days_from_final) & days_from_final > 0L & days_from_final <= 365L ~ "post_12m",
      !is.na(days_from_intro) & days_from_intro >= -1095L & days_from_intro < -730L ~ "pre_24_36m",
      !is.na(days_from_final) & days_from_final > 365L & days_from_final <= 730L ~ "post_12_24m",
      TRUE ~ "outside_window"
    ),
    recipient_role_for_deal = case_when(
      recipient_type == "mayor" ~ "mayor",
      recipient_type == "alderman_federal_or_other_office" & !is.na(alderman) & official_name == alderman ~ "own_ward_alderman_non_city_race",
      recipient_type == "alderman_federal_or_other_office" ~ "other_alderman_non_city_race",
      recipient_type == "alderman" & !is.na(alderman) & official_name == alderman ~ "own_ward_alderman",
      recipient_type == "alderman" & recip_is_finance_chair_on_date ~ "finance_chair",
      recipient_type == "alderman" & recip_is_zoning_chair_on_date ~ "zoning_chair",
      recipient_type == "alderman" ~ "other_alderman",
      recipient_type == "ward_organization" & !is.na(ward) & official_ward == ward ~ "own_ward_org",
      recipient_type == "ward_organization" ~ "other_ward_org",
      recipient_type == "citywide_other" ~ "citywide_other",
      TRUE ~ recipient_type
    ),
    is_same_ward_sitting_or_former = recipient_type == "alderman" & !is.na(ward) & official_ward == ward,
    lob_contrib_link_id = sprintf("lc_%07d", row_number())
  ) |>
  select(
    lob_contrib_link_id, contrib_record_key, boec_firm_dedup_key, matter_id, record_number, file_year, passed_flag,
    ward, alderman, introduction_date, final_action_date, tif_amount,
    lob_best_tier, lob_any_direct_entity, lob_in_deal_window_pm2y, lob_clients_for_matter,
    lobbyist_id, lobbyist_name, lobbyist_person_norm, employer_std,
    contribution_date, contrib_date_eff, contrib_year, date_was_two_digit_typo, date_implausible,
    recipient_raw, recipient_norm, official_name, recipient_type, official_ward,
    recip_is_finance_chair_on_date, recip_is_zoning_chair_on_date, recip_is_sitting_mayor_on_date,
    recipient_role_for_deal, is_same_ward_sitting_or_former,
    amount, n_same_day_same_firm, is_firm_or_pac_note, is_federal_or_non_city_office,
    days_from_intro, days_from_final, timing_window
  )

cat(sprintf(
  "Board of Ethics lobbyist contributions (all): %d cleaned rows ($%s total); matched to %d TIF-linked matter-contrib rows (%d unique contributions, %d two-digit year typos fixed).\n",
  nrow(contrib_clean),
  format(round(sum(contrib_clean$amount)), big.mark = ","),
  nrow(lob_contrib_links),
  n_distinct(lob_contrib_links$contrib_record_key),
  sum(contrib_clean$date_was_two_digit_typo)
))
cat("Board of Ethics contribution classification coverage (all 9k rows):\n")
print(
  contrib_clean |>
    group_by(recipient_type) |>
    summarise(n = n(), dollars = round(sum(amount)), .groups = "drop") |>
    arrange(desc(dollars)),
  n = 20
)

SaveData(lob_contrib_links, "lob_contrib_link_id", "../output/tif_lobbyist_contribution_links.parquet", compression = "zstd")

# Also save the full cleaned Board of Ethics contributions table (all 9.3k rows, not just TIF-linked)
# for cross-checking against ISBE and auditing unclassified recipients.
SaveData(
  contrib_clean |> mutate(boec_contrib_id = sprintf("bc_%06d", row_number())) |> relocate(boec_contrib_id),
  "boec_contrib_id",
  "../output/chicago_lobbyist_contributions_clean.parquet",
  compression = "zstd"
)
