# setwd("tasks/link_tif_lobbying_contributions/code")
# Links post-2010 private TIF Redevelopment Agreements (2010-2026) and their EDS-disclosed actors
# plus Board-of-Ethics registered TIF lobbyists to Illinois State Board of Elections (ISBE)
# campaign contributions received by Chicago aldermen, mayors, citywide officers, affiliated PACs,
# caucus PACs, and ward party organizations.
#
# Key integrity safeguards:
#   1. Excludes archived receipts (is_archived == TRUE) and receipts in archived filings
#      (doc_is_archived == TRUE), plus detects and drops any remaining unarchived A-1 / Pre-election
#      duplicate whose receipt already appears on a non-archived periodic D-2 report.
#   2. Preserves d2_part explicitly (1A = itemized contribution, 2A = transfer in / PAC, 5A = in-kind;
#      excludes 3A loans and 4A other receipts/refunds from contribution links, logged explicitly).
#   3. Separates passive LIHTC banks, syndicators, insurers, and bond underwriters/counsel via
#      is_tax_credit_syndicator_or_bank = TRUE (never lumped into developer contributions).
#   4. Strict tiered matching for human names (no blind common-name matching without employer or
#      industry/occupation/geographic corroboration). Keeps receipt_id on every row so multi-RDA
#      developers/firms are never double-counted when aggregating total dollars.
#
# Outputs:
#   1. tif_isbe_contribution_links.parquet - Long (matter_id, donor_channel, receipt_id) link table
#   2. isbe_chicago_receipts_clean.parquet - Filtered non-archived receipts to Chicago official committees
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

# --- 1. Normalization Helpers (matching link_tif_lobbying.R conventions) ---
norm_org <- function(x) {
  s <- tolower(coalesce(as.character(x), ""))
  s <- gsub("&", " and ", s, fixed = TRUE)
  s <- gsub("['’`]", "", s, perl = TRUE)
  s <- gsub("[^a-z0-9]+", " ", s, perl = TRUE)
  s <- str_squish(s)
  suf_re <- "\\s+(?:limited liability company|limited liability partnership|limited partnership|l\\s*l\\s*c|l\\s*l\\s*p|l\\s*3\\s*c|p\\s*l\\s*l\\s*c|l\\s*p|l\\s*t\\s*d|p\\s*c|p\\s*a|n\\s*f\\s*p|n\\s*a|inc|incorporated|corp|corporation|limited|ltd|llc|llp|pllc|lp|co|company|not for profit|et al|us|usa)$"
  for (k in 1:4) {
    s_new <- sub(suf_re, "", s, perl = TRUE)
    if (identical(s_new, s)) break
    s <- str_squish(s_new)
  }
  s <- sub("^(?:the|a|an)\\s+", "", s, perl = TRUE)
  str_squish(s)
}

norm_person_pair <- function(first_x, last_x) {
  fn <- tolower(coalesce(as.character(first_x), ""))
  ln <- tolower(coalesce(as.character(last_x), ""))
  fn <- gsub('"[^"]*"|\\([^)]*\\)', " ", fn, perl = TRUE)
  ln <- gsub('"[^"]*"|\\([^)]*\\)', " ", ln, perl = TRUE)
  fn <- gsub("['’`]", "", fn, perl = TRUE)
  ln <- gsub("['’`]", "", ln, perl = TRUE)
  # Collapse dotted initials like "A.J." -> "aj" before replacing punctuation with spaces.
  fn <- gsub("\\b([a-z])\\.\\s*([a-z])\\.?(?=\\s|$)", "\\1\\2", fn, perl = TRUE)
  fn <- gsub("[^a-z ]+", " ", fn, perl = TRUE)
  ln <- gsub("[^a-z ]+", " ", ln, perl = TRUE)
  fn <- gsub("\\b(?:mr|mrs|ms|dr|hon|rev|jr|sr|ii|iii|iv|v|esq|cpa|md|phd)\\b", " ", fn, perl = TRUE)
  ln <- gsub("\\b(?:mr|mrs|ms|dr|hon|rev|jr|sr|ii|iii|iv|v|esq|cpa|md|phd|trustee|estate|of|the)\\b", " ", ln, perl = TRUE)
  fn_tok <- sub(" .*$", "", str_squish(fn))
  ln_sq <- str_squish(ln)
  # Preserve two-word surnames like "la spata", "de la", "van der" when short, else last token
  ln_tok <- ifelse(
    grepl("^(?:la|de|del|di|da|le|van|von|st|san|mc|mac)\\s+", ln_sq),
    ln_sq,
    sub("^.* ", "", ln_sq)
  )
  out <- ifelse(nchar(fn_tok) >= 2L & nchar(ln_tok) >= 2L, paste(fn_tok, ln_tok), "")
  str_squish(out)
}

norm_person_full <- function(x) {
  s <- tolower(coalesce(as.character(x), ""))
  s <- gsub("\\bd/b/a\\b.*$|\\bdba\\b.*$", " ", s, perl = TRUE)
  s <- gsub("['’`]", "", s, perl = TRUE)
  s <- gsub("\\b([a-z])\\.\\s*([a-z])\\.?(?=\\s|$)", "\\1\\2", s, perl = TRUE)
  s <- gsub("[^a-z ]+", " ", s, perl = TRUE)
  s <- gsub("\\b(?:jr|sr|ii|iii|iv|v|esq|cpa|md|phd|jd|aia|pe|mr|mrs|ms|dr|hon|rsm|individual|trustee|estate|of|the|as|an)\\b", " ", s, perl = TRUE)
  s <- str_squish(s)
  vapply(strsplit(s, " ", fixed = TRUE), function(toks) {
    toks <- toks[nchar(toks) >= 2L]
    if (length(toks) >= 2L && length(toks) <= 5L) paste(toks[1], toks[length(toks)]) else ""
  }, character(1))
}

# --- 2. Load Upstream Tables & Filter ISBE Receipts via DuckDB ---
cmtes <- arrow::read_parquet("../input/isbe_chicago_official_committees.parquet") |>
  as_tibble()
alderman_terms <- readr::read_csv("../input/chicago_alderman_terms.csv", show_col_types = FALSE) |>
  mutate(
    start_date = as.Date(start_date),
    end_date = as.Date(end_date),
    end_date_eff = if_else(end_date == max(end_date, na.rm = TRUE), as.Date("2026-12-31"), end_date)
  )
leadership_terms <- readr::read_csv("../input/chicago_leadership_terms.csv", show_col_types = FALSE) |>
  mutate(start_date = as.Date(start_date), end_date = as.Date(end_date))

deals <- arrow::read_parquet("../input/rda_eds_deal_network.parquet") |> as_tibble()
entities <- arrow::read_parquet("../input/rda_eds_entities_standardized.parquet") |> as_tibble()
filings <- arrow::read_parquet("../input/rda_eds_filings.parquet") |> as_tibble()
lob_clients <- arrow::read_parquet("../output/tif_lobbyist_client_links.parquet") |> as_tibble()

# Use DuckDB to read only receipts going to our audited Chicago official committees (2005-present)
# so we never pull millions of downstate/archived rows into R memory.
con <- DBI::dbConnect(duckdb::duckdb())
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)
duckdb::duckdb_register(con, "chi_cmtes", cmtes |> select(committee_id))

receipts_path <- normalizePath("../input/isbe_receipts.parquet", mustWork = TRUE)
sql_stats <- sprintf("
  SELECT
    count(*) AS total_statewide,
    sum(CASE WHEN committee_id IN (SELECT committee_id FROM chi_cmtes) THEN 1 ELSE 0 END) AS total_chi_all,
    sum(CASE WHEN committee_id IN (SELECT committee_id FROM chi_cmtes) AND is_archived = FALSE AND coalesce(doc_is_archived, FALSE) = FALSE THEN 1 ELSE 0 END) AS total_chi_unarch
  FROM read_parquet('%s')
", gsub("'", "''", receipts_path, fixed = TRUE))
st <- DBI::dbGetQuery(con, sql_stats)
cat(sprintf(
  "ISBE Receipts scan: %.0f statewide -> %.0f to Chicago official committees -> %.0f non-archived.\n",
  st$total_statewide, st$total_chi_all, st$total_chi_unarch
))

sql_pull <- sprintf("
  SELECT
    r.receipt_id, r.committee_id, r.filed_doc_id, r.doc_name, r.doc_is_amend,
    r.rpt_pd_beg_date, r.rpt_pd_end_date,
    r.last_only_name, r.first_name, r.rcv_date, r.amount, r.d2part AS d2_part,
    r.occupation, r.employer, r.address1, r.city, r.state, r.zip,
    r.description, r.redaction_requested
  FROM read_parquet('%s') r
  INNER JOIN chi_cmtes c ON r.committee_id = c.committee_id
  WHERE r.is_archived = FALSE
    AND coalesce(r.doc_is_archived, FALSE) = FALSE
    AND (r.rcv_date >= DATE '2005-01-01' OR (r.rcv_date IS NULL AND r.rpt_pd_end_date >= DATE '2005-01-01'))
", gsub("'", "''", receipts_path, fixed = TRUE))
rcpt_raw <- DBI::dbGetQuery(con, sql_pull) |> as_tibble()
cat(sprintf("Pulled %d non-archived Chicago-committee receipts (2005-present).\n", nrow(rcpt_raw)))

cat("Breakdown of non-archived Chicago receipts by doc_name:\n")
print(rcpt_raw |> count(doc_name, sort = TRUE), n = 15)
cat("Breakdown of non-archived Chicago receipts by d2_part:\n")
print(rcpt_raw |> count(d2_part, sort = TRUE), n = 15)

# Deduplicate any remaining unarchived A-1 / Pre-election / B-1 receipt that is already covered
# by a non-archived periodic D-2 report (Quarterly, Semiannual, Annual, Final) for the same committee.
periodic_docs <- c("Quarterly", "Semiannual", "Annual", "Final")
periodic_keys <- rcpt_raw |>
  filter(doc_name %in% periodic_docs, !is.na(rcv_date), is.finite(amount)) |>
  transmute(
    committee_id,
    rcv_date,
    amount_cents = round(amount * 100),
    ln_pfx = substr(gsub("[^a-z0-9]", "", tolower(coalesce(last_only_name, ""))), 1L, 6L),
    in_periodic = TRUE
  ) |>
  distinct()

rcpt <- rcpt_raw |>
  mutate(
    rcv_date_eff = coalesce(rcv_date, rpt_pd_end_date),
    amount_cents = round(coalesce(amount, 0) * 100),
    ln_pfx = substr(gsub("[^a-z0-9]", "", tolower(coalesce(last_only_name, ""))), 1L, 6L),
    is_interim_doc = !(doc_name %in% periodic_docs)
  ) |>
  left_join(periodic_keys, by = c("committee_id", "rcv_date", "amount_cents", "ln_pfx"), relationship = "many-to-one") |>
  mutate(
    is_dup_of_periodic = is_interim_doc & coalesce(in_periodic, FALSE),
    d2_part_clean = toupper(trimws(coalesce(d2_part, ""))),
    is_contribution_part = d2_part_clean %in% c("1A", "2A", "5A", "1", "2", "5")
  ) |>
  select(-amount_cents, -ln_pfx, -in_periodic)

n_a1_dup <- sum(rcpt$is_dup_of_periodic)
cat(sprintf("Flagged and dropped %d interim (A-1/Pre-election) receipts duplicated on a periodic D-2 report ($%s).\n",
  n_a1_dup, format(round(sum(rcpt$amount[rcpt$is_dup_of_periodic], na.rm = TRUE)), big.mark = ",")))

rcpt <- rcpt |>
  filter(!is_dup_of_periodic, is.finite(amount), amount != 0, is_contribution_part) |>
  mutate(
    rcv_year = as.integer(format(rcv_date_eff, "%Y")),
    is_individual_row = !is.na(first_name) & nzchar(trimws(first_name)),
    org_norm = if_else(!is_individual_row, norm_org(last_only_name), ""),
    state_clean = toupper(trimws(coalesce(state, ""))),
    zip5 = substr(gsub("[^0-9]", "", coalesce(zip, "")), 1L, 5L),
    occ_emp_low = tolower(str_squish(paste(coalesce(occupation, ""), coalesce(employer, "")))),
    addr_key = str_squish(paste(
      substr(gsub("[^a-z0-9]", "", tolower(coalesce(address1, ""))), 1L, 8L),
      zip5, state_clean
    ))
  ) |>
  inner_join(
    cmtes |> select(committee_id, committee_name, official_name, official_type, committee_role, official_ward = ward),
    by = "committee_id", relationship = "many-to-one"
  )

# Flag whether the recipient was sitting Mayor / Finance Chair / Zoning Chair / sitting Alderperson on rcv_date_eff.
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

lookup_is_sitting_ald <- function(names_vec, dates_vec) {
  out <- rep(FALSE, length(names_vec))
  for (r in seq_len(nrow(alderman_terms))) {
    hit <- !is.na(names_vec) & !is.na(dates_vec) &
      names_vec == alderman_terms$alderman[r] &
      dates_vec >= alderman_terms$start_date[r] & dates_vec <= alderman_terms$end_date_eff[r]
    out[hit] <- TRUE
  }
  out
}

rcpt <- rcpt |>
  mutate(
    recip_is_sitting_alderman = (official_type == "alderman") & lookup_is_sitting_ald(official_name, rcv_date_eff),
    recip_is_finance_chair_on_date = lookup_role_on_date(official_name, rcv_date_eff, "finance_chair"),
    recip_is_zoning_chair_on_date = lookup_role_on_date(official_name, rcv_date_eff, "zoning_chair"),
    recip_is_sitting_mayor_on_date = lookup_role_on_date(official_name, rcv_date_eff, "mayor")
  )

cat(sprintf(
  "Clean Chicago-committee ISBE contributions (2005-present, 1A/2A/5A, deduped): %d rows, $%s total (%d individual, %d org/PAC).\n",
  nrow(rcpt),
  format(round(sum(rcpt$amount, na.rm = TRUE)), big.mark = ","),
  sum(rcpt$is_individual_row),
  sum(!rcpt$is_individual_row)
))

SaveData(rcpt, "receipt_id", "../output/isbe_chicago_receipts_clean.parquet", compression = "zstd")

# --- 3. Expand Joint Individual Donor Rows ("John & Sandy Burns") ---
indiv_base <- rcpt |>
  filter(is_individual_row) |>
  select(receipt_id, first_name, last_only_name, state_clean, zip5, addr_key, occ_emp_low, employer, occupation, city, official_name)

has_joint <- grepl("\\s*(?:&|\\band\\b)\\s*", indiv_base$first_name, ignore.case = TRUE, perl = TRUE)
indiv_single <- indiv_base |>
  filter(!has_joint) |>
  mutate(person_norm = norm_person_pair(first_name, last_only_name), is_joint_donor = FALSE)

indiv_joint <- indiv_base |>
  filter(has_joint) |>
  mutate(fn_parts = strsplit(first_name, "\\s*(?:&|\\band\\b)\\s*", perl = TRUE)) |>
  unnest_longer(fn_parts, values_to = "fn_one") |>
  mutate(person_norm = norm_person_pair(fn_one, last_only_name), is_joint_donor = TRUE) |>
  select(-fn_one)

indiv_idx <- bind_rows(indiv_single, indiv_joint) |>
  filter(nzchar(person_norm)) |>
  mutate(
    fn_tok = sub(" .*$", "", person_norm),
    ln_tok = sub("^.* ", "", person_norm)
  ) |>
  distinct(receipt_id, person_norm, .keep_all = TRUE)

# Measure empirical name multiplicity (distinct 5-digit ZIPs / addresses) across Chicago receipts
name_mult <- indiv_idx |>
  group_by(person_norm) |>
  summarise(
    n_distinct_zip_in_chi = n_distinct(zip5[nzchar(zip5)]),
    n_distinct_addr_in_chi = n_distinct(addr_key[nchar(trimws(addr_key)) >= 5L]),
    .groups = "drop"
  )
indiv_idx <- indiv_idx |> left_join(name_mult, by = "person_norm", relationship = "many-to-one")

# Common US first+last surname list to guard against false positives when employer doesn't confirm.
common_last <- c(
  "smith", "johnson", "williams", "brown", "jones", "garcia", "miller", "davis", "rodriguez",
  "martinez", "hernandez", "lopez", "gonzalez", "wilson", "anderson", "thomas", "taylor", "moore",
  "jackson", "martin", "lee", "perez", "thompson", "white", "harris", "sanchez", "clark", "ramirez",
  "lewis", "robinson", "walker", "young", "allen", "king", "wright", "scott", "torres", "nguyen",
  "hill", "flores", "green", "adams", "nelson", "baker", "hall", "rivera", "campbell", "mitchell",
  "carter", "roberts", "gomez", "phillips", "evans", "turner", "diaz", "parker", "cruz", "edwards",
  "collins", "reyes", "stewart", "morris", "morales", "murphy", "cook", "rogers", "gutierrez",
  "ortiz", "morgan", "cooper", "peterson", "bailey", "reed", "kelly", "howard", "ramos", "kim",
  "cox", "ward", "richardson", "watson", "brooks", "chavez", "wood", "james", "bennett", "gray",
  "mendoza", "ruiz", "hughes", "price", "alvarez", "castillo", "sanders", "patel", "myers", "long",
  "ross", "foster", "jimenez", "powell", "jenkins", "perry", "russell", "sullivan", "bell",
  "coleman", "butler", "henderson", "barnes", "gonzales", "fisher", "vasquez", "simmons", "romero",
  "jordan", "patterson", "alexander", "hamilton", "graham", "reynolds", "griffin", "wallace",
  "moreno", "west", "cole", "hayes", "bryant", "herrera", "gibson", "ellis", "tran", "medina",
  "aguilar", "stevens", "murray", "ford", "castro", "marshall", "owens", "harrison", "fernandez",
  "mcdonald", "woods", "washington", "kennedy", "wells", "vargas", "henry", "chen", "freeman",
  "webb", "tucker", "guzman", "burns", "crawford", "olson", "simpson", "porter", "hunter", "gordon",
  "ryan", "walsh", "burke", "oconnor", "obrien", "gallagher", "mccarthy", "nolan", "lynch", "quinn",
  "brennan", "doyle", "flynn", "kane", "byrne", "farrell", "carroll", "brady", "moran", "daley",
  "daly", "cohen", "levy", "katz", "schwartz", "goldberg", "klein", "weiss", "friedman", "shapiro",
  "kaplan", "stein", "rosenberg", "goldstein", "berman", "stern", "greenberg", "rubin", "levine",
  "nowak", "kowalski", "wojcik", "kaminski", "lewandowski", "zielinski", "szymanski", "wozniak",
  "meyer", "weber", "wagner", "becker", "schulz", "hoffmann", "schaefer", "koch", "bauer", "richter",
  "schmidt", "schneider", "fischer", "muller", "mueller", "krueger", "hansen", "larsen", "jensen",
  "nielsen", "petersen", "eriksen", "madsen", "olsen", "christensen", "rasmussen", "sorensen",
  "wang", "li", "zhang", "liu", "yang", "huang", "zhao", "wu", "zhou", "xu", "sun", "ma", "zhu",
  "hu", "guo", "lin", "he", "gao", "luo", "chang", "choi", "park", "jung", "kang", "cho", "yoon",
  "shah", "singh", "kumar", "sharma", "khan", "ali", "ahmed", "hassan", "hussain", "malik",
  # Short / high-collision surnames requiring employer confirmation rather than generic occ-only matching
  "may", "stein", "cole", "lane", "hart", "hunt", "dunn", "fox", "dean", "rose", "wade",
  "bates", "hale", "byrd", "kerr", "mann", "gill", "bush", "todd", "sims", "lowe", "nash",
  "cobb", "tate", "moss", "hess", "roth", "beck", "hoff", "burch", "bond", "duke", "page",
  "love", "shaw", "reilly", "levin", "cohn", "wolf", "blum", "feld", "gale", "holt", "lamb"
)
common_first <- c(
  "james", "john", "robert", "michael", "william", "david", "richard", "joseph", "thomas",
  "charles", "christopher", "daniel", "matthew", "anthony", "mark", "donald", "steven", "paul",
  "andrew", "joshua", "kenneth", "kevin", "brian", "george", "edward", "ronald", "timothy",
  "jason", "jeffrey", "ryan", "jacob", "gary", "nicholas", "eric", "jonathan", "stephen",
  "larry", "justin", "scott", "brandon", "benjamin", "samuel", "gregory", "alexander", "frank",
  "patrick", "raymond", "jack", "dennis", "jerry", "tyler", "aaron", "jose", "adam", "nathan",
  "henry", "douglas", "zachary", "peter", "kyle", "walter", "ethan", "jeremy", "harold", "keith",
  "christian", "roger", "noah", "gerald", "carl", "terry", "sean", "austin", "arthur", "lawrence",
  "jesse", "dylan", "bryan", "joe", "jordan", "billy", "bruce", "albert", "willie", "gabriel",
  "mary", "patricia", "jennifer", "linda", "elizabeth", "barbara", "susan", "jessica", "sarah",
  "karen", "lisa", "nancy", "betty", "margaret", "sandra", "ashley", "kimberly", "emily", "donna",
  "michelle", "dorothy", "carol", "amanda", "melissa", "deborah", "stephanie", "rebecca", "sharon",
  "laura", "cynthia", "kathleen", "amy", "angela", "shirley", "anna", "brenda", "pamela", "emma",
  "nicole", "helen", "samantha", "katherine", "christine", "debra", "rachel", "carolyn", "janet",
  "catherine", "maria", "heather", "diane", "ruth", "julie", "olivia", "joyce", "virginia",
  "victoria", "kelly", "lauren", "christina", "joan", "evelyn", "judith", "megan", "andrea",
  "cheryl", "hannah", "jacqueline", "martha", "gloria", "teresa", "ann", "sara", "madison",
  "frances", "kathryn", "janice", "jean", "abigail", "alice", "judy", "sophia", "grace", "denise",
  "jim", "bob", "bill", "tom", "mike", "dan", "dave", "steve", "chris", "matt", "pat", "tim",
  "greg", "jeff", "nick", "tony", "joe", "ken", "don", "ed", "ray", "dick", "rick", "ron", "sam",
  "ben", "fred", "alex", "al", "alan", "allen", "barry", "brad", "brett", "chad", "craig", "curt",
  "dale", "darrell", "dean", "derek", "doug", "drew", "earl", "eddie", "eli", "evan", "gene",
  "glen", "glenn", "gordon", "grant", "guy", "harry", "howard", "ian", "ivan", "jay", "joel",
  "johnny", "jon", "karl", "kent", "kirk", "kurt", "lance", "lee", "leon", "leslie", "lloyd",
  "louis", "marc", "marcus", "martin", "marvin", "max", "melvin", "mitch", "mitchell", "neil",
  "norman", "omar", "oscar", "otto", "owen", "perry", "phil", "philip", "phillip", "ralph",
  "randall", "randy", "reginald", "rene", "rex", "ricardo", "robin", "rod", "rodney", "roland",
  "ross", "roy", "ruben", "russ", "russell", "seth", "shane", "shaun", "shawn", "sidney", "stan",
  "stanley", "stuart", "ted", "theodore", "todd", "travis", "troy", "vernon", "victor", "vincent",
  "wade", "warren", "wayne", "wesley", "anne", "beth", "beverly", "bonnie", "carla", "carmen",
  "carole", "carrie", "cathy", "charlotte", "cindy", "claire", "claudia", "colleen", "connie",
  "crystal", "dawn", "debbie", "deidre", "delores", "diana", "eileen", "elaine", "ellen", "erica",
  "erin", "esther", "eva", "felicia", "gail", "gina", "gladys", "glenda", "gwendolyn", "harriet",
  "hazel", "heidi", "holly", "ida", "irene", "irma", "jackie", "jamie", "jane", "jeanette",
  "jeanne", "jill", "jo", "joann", "joanne", "jodi", "jodie", "jody", "josie", "juanita", "julia",
  "june", "kathy", "katie", "kay", "kendra", "kristen", "kristin", "kristina", "kristine", "leah",
  "lena", "leona", "lillian", "lois", "lola", "loretta", "lori", "lorraine", "louise", "lucille",
  "lucy", "lydia", "lynn", "mabel", "mae", "maggie", "marcia", "margie", "marian", "marianne",
  "marie", "marilyn", "marion", "marjorie", "marlene", "marsha", "maureen", "maxine", "may",
  "melanie", "mildred", "mindy", "minnie", "miriam", "molly", "mona", "monica", "nadine", "naomi",
  "natalie", "nellie", "nina", "nora", "norma", "olga", "opal", "pat", "patsy", "patti", "patty",
  "paula", "pauline", "pearl", "peggy", "penny", "phyllis", "priscilla", "ramona", "regina",
  "renee", "rhonda", "rita", "roberta", "robin", "rosa", "rosalie", "rose", "rosemary", "rosie",
  "ruby", "sadie", "sally", "sandy", "stacey", "stacy", "stella", "sue", "suzanne", "sylvia",
  "tamara", "tammy", "tanya", "tara", "terri", "terry", "thelma", "theresa", "tiffany", "tina",
  "toni", "tonya", "tracey", "traci", "tracy", "valerie", "vanessa", "velma", "vera", "veronica",
  "vicki", "vickie", "vicky", "viola", "violet", "vivian", "wanda", "wendy", "willie", "wilma",
  "yolanda", "yvette", "yvonne"
)

re_industry_occ_re <- paste(
  "real estate|developer|development|builder|housing|architect|attorney|lawyer|counsel|law firm",
  "partner|principal|president|ceo|cfo|coo|chairman|chairwoman|managing|executive|owner|founder",
  "construction|contractor|engineer|broker|consultant|consulting|banker|banking|finance|financial",
  "investor|investment|private equity|venture|cpa|accountant|realtor|property|landlord|urban plan",
  "lobbyist|government affairs|public affairs|director|vice president|\\bvp\\b|\\bsvp\\b|\\bevp\\b",
  "lender|mortgage|title|apprais|asset manage|portfolio|acquisitions|leasing|hospitality|hotel",
  "nonprofit|non-profit|executive director|philanthrop",
  sep = "|"
)

non_dev_occ_exclude_re <- paste(
  "\\b(?:teacher|police|firefighter|paramedic|nurse|physician|doctor|dentist|pharmacist|postal|letter carrier",
  "bus driver|train operator|cta|laborer|electrician|plumber|carpenter|janitor|custodian|waiter|waitress",
  "bartender|chef|cook|cashier|retail|student|homemaker|unemployed|not employed|none|retired)\\b",
  sep = "|"
)

# Helper: extract distinctive employer tokens (>=5 chars) from a person's TIF deal context
extract_ctx_tokens <- function(x) {
  stop_w <- c(
    "chicago", "illinois", "development", "developers", "developer", "partners", "partnership",
    "housing", "associates", "properties", "property", "estate", "management", "services",
    "group", "holdings", "ventures", "capital", "company", "corporation", "limited", "project",
    "phase", "north", "south", "street", "avenue", "center", "community", "foundation",
    "building", "construction", "investments", "apartments", "senior", "family", "residences",
    "square", "plaza", "tower", "station", "court", "courts", "park", "lake", "river", "oak",
    "hotel", "retail", "commercial", "industrial", "urban", "affordable", "equity", "national",
    "american", "united", "midwest", "first", "second", "third", "fourth", "greater", "metro",
    "chicago", "trust", "fund", "board", "authority", "neighborhood", "initiative", "initiatives",
    "redevelopment", "agreement", "amendment", "district", "rehab", "acquisition", "support",
    "owner", "master", "landlord", "market", "living", "manor", "place", "village", "commons",
    "green", "heights", "point", "crossings", "lofts", "studios", "gardens", "terrace",
    "office", "offices", "attorney", "attorneys", "consulting", "advisors", "advisor", "design",
    "architects", "architecture", "engineering", "engineers", "enterprises", "resources",
    "systems", "solutions", "holdings", "international", "global", "regional", "local", "state",
    "county", "related", "entity", "entities", "other", "with", "from", "that", "this", "their",
    "bank", "banks", "corp", "pllc", "multifamily", "preservation", "corporation", "council",
    "alliance", "network", "society", "church", "christ", "health", "medical", "hospital",
    # Role/title words & Chicago street/neighborhood names (prevents "Manager LLC" matching "Money Manager"!)
    "manager", "managing", "member", "members", "trustee", "director", "partner", "president",
    "officer", "general", "special", "chief", "staff", "public", "private", "legal", "counsel",
    "executive", "chairman", "principal", "founder", "asset", "assets", "money", "credit",
    "credits", "funds", "finance", "financial", "service", "works", "world", "media", "press",
    "music", "theater", "theatre", "school", "schools", "college", "academy", "house", "homes",
    "child", "children", "youth", "women", "social", "human", "civic", "union", "central",
    "great", "lakes", "hotels", "store", "stores", "foods", "fresh", "steel", "metal", "solar",
    "energy", "power", "water", "bridge", "boulevard", "drive", "villa", "field", "fields",
    "ridge", "acres", "grove", "vista", "haven", "crest", "brook", "creek", "shore", "beach",
    "island", "valley", "mount", "saint", "white", "black", "brown", "stone", "block", "grant",
    "clark", "adams", "monroe", "jackson", "madison", "wabash", "halsted", "ashland", "western",
    "kedzie", "pulaski", "cicero", "harlem", "devon", "foster", "irving", "addison", "belmont",
    "diversey", "fullerton", "armitage", "clybourn", "milwaukee", "elston", "lincoln", "damen",
    "cermak", "roosevelt", "pershing", "cottage", "stony", "jeffery", "jeffrey", "morgan",
    "fulton", "carroll", "sangamon", "kinzie", "michigan", "lasalle", "wacker", "dearborn",
    "franklin", "wells", "canal", "clinton", "ogden", "archer", "lawndale", "austin", "uptown",
    "pullman", "englewood", "bronzeville", "woodlawn", "pilsen", "logan", "humboldt", "garfield",
    "chatham", "roseland", "beverly", "kenwood", "rogers", "edgewater", "albany", "portage",
    "avondale", "hermosa", "bridgeport", "chinatown", "maryland", "sheridan", "kildare", "kimball",
    "calumet", "indiana", "prairie", "drexel", "ellis", "marshfield", "racine", "loomis", "blue",
    "grand", "division", "chicago", "illinois", "prime", "united", "senior", "enterprises"
  )
  toks <- unique(unlist(strsplit(gsub("[^a-z0-9]+", " ", tolower(coalesce(x, ""))), " ")))
  toks <- toks[nchar(toks) >= 5L & !(toks %in% stop_w) & !grepl("^[0-9]+$", toks)]
  toks
}

# Verified 2-word firm phrases whose individual words are generic (e.g., "related" + "midwest", "prime" + "group")
explicit_firm_phrases <- c(
  "related midwest", "related companies", "related management", "lr development",
  "sterling bay", "prime group", "habitat company", "community builders",
  "johnson research", "burke warren", "fulton street", "gorman company", "gorman and company",
  "senior lifestyle", "marquette companies", "flanagan bilton", "dla piper", "neal leroy",
  "neal and leroy", "chico nunes", "chico and nunes", "charity associates", "charity and associates",
  "sb friedman", "s b friedman", "taft stettinius", "shefsky froelich", "shefsky and froelich",
  "elrod friedman", "croke fairchild", "acosta ezgur", "reyes kurson", "schain banks",
  "nicolay dart", "nicolay and dart", "cozen oconnor", "all circo", "howard piggee",
  "alvarez associates", "alvarez and associates", "thomas raines", "urban strategies",
  "prairie group", "mk communications", "katten muchin", "foley lardner", "foley and lardner",
  "vedder price", "daley george", "daley and george", "daley and georges", "schuyler roche",
  "bell boyd", "park row", "new congress", "burling builders", "powers and sons",
  "sanchez daniels", "israel idonije", "hispanic housing", "interfaith housing", "heartland housing",
  "evergreen real estate", "full circle", "lawndale christian", "mercy housing", "puerto rican cultural",
  "resurrection project", "urban juncture", "turnstone development", "golden apple", "local market",
  "shop and save", "baum revision", "revision group", "farpoint", "capri capital", "vermillion",
  "montclare", "bonheur", "missner", "palmet", "holsten", "brinshore", "celadon", "bickerdike",
  "cabrera", "matanky", "shapack", "dykema", "laube", "applegate", "akerman", "polsky", "pilewski",
  "lightengale", "macrostie", "michaels", "pennrose", "dl3", "r2 companies", "548 dev", "548 cap",
  "cni", "park national bank", "comcast", "finkl", "afs properties"
)

match_employer_to_context <- function(ctx_str, emp_raw) {
  emp <- str_squish(gsub("[^a-z0-9 ]+", " ", gsub("['’`]", "", tolower(coalesce(emp_raw, "")))))
  if (!nzchar(emp)) return(FALSE)
  ctx <- str_squish(gsub("[^a-z0-9 ]+", " ", gsub("['’`]", "", tolower(coalesce(ctx_str, "")))))
  # Check explicit multi-word phrases present in BOTH ctx and employer
  for (ph in explicit_firm_phrases) {
    if (grepl(paste0("\\b", ph, "\\b"), ctx, perl = TRUE) && grepl(paste0("\\b", ph), emp, perl = TRUE)) {
      return(TRUE)
    }
  }
  toks <- extract_ctx_tokens(ctx_str)
  if (length(toks) == 0L) return(FALSE)
  any(vapply(toks, function(t) grepl(paste0("\\b", t), emp, perl = TRUE), logical(1)))
}

is_blank_or_placeholder_emp <- function(x) {
  s <- str_squish(tolower(coalesce(as.character(x), "")))
  s %in% c(
    "", "na", "n/a", "none", "self", "self-employed", "self employed", "employed",
    "good faith effort", "good faith", "information requested", "info requested",
    "best effort", "best efforts", "requested", "pending", "unknown", "refused",
    "n.a.", "retired", "not employed", "unemployed", "owner", "developer", "attorney"
  )
}

# Explicit audit-verified different-person (person_norm, employer_regex) exclusions:
# prevents a second Illinois resident sharing a name from contaminating a confirmed donor.
is_verified_different_person <- function(pnorm, emp_raw) {
  emp <- tolower(coalesce(as.character(emp_raw), ""))
  (pnorm == "daniel levin" & grepl("cain millwork", emp)) |
    (pnorm == "thomas flanagan" & grepl("deloitte", emp)) |
    (pnorm == "robert stein" & grepl("astor asset", emp)) |
    (pnorm == "john may" & grepl("white hen|core industries", emp))
}

# --- 4. Channel A: EDS Human Owners & Officers (non-bank vs bank flagged) ---
# Inject named principals of verified parent developer groups (fixes EDS OCR typos like
# "Isreal Idonje" -> "Israel Idonije" and nickname variants like "AJ Patton" / "Andy Gloor").
group_principals <- tribble(
  ~developer_group, ~person_norm, ~entity_label, ~extra_ctx,
  "Keleman Capital (Israel Idonije)", "israel idonije", "Israel Idonije", "israel idonije keleman",
  "548 Development (AJ Patton)", "aj patton", "AJ Patton", "548 dev 548 cap",
  "Sterling Bay", "andy gloor", "Andy Gloor", "sterling bay",
  "Sterling Bay", "andrew gloor", "Andrew Gloor", "sterling bay",
  "Sterling Bay", "keating crown", "Keating Crown", "sterling bay",
  "Related Midwest", "curt bailey", "Curt Bailey", "related midwest related companies lr development",
  "Brinshore Development (Sciortino/Brint)", "richard sciortino", "Richard Sciortino", "brinshore",
  "Brinshore Development (Sciortino/Brint)", "david brint", "David Brint", "brinshore",
  "Farpoint Development", "scott goodman", "Scott Goodman", "farpoint sterling bay",
  "Farpoint Development", "regina stilp", "Regina Stilp", "farpoint",
  "The Prime Group (Reschke)", "michael reschke", "Michael Reschke", "prime group",
  "DL3 Realty (Leon Walker)", "leon walker", "Leon Walker", "dl3",
  "Holsten Real Estate (Peter Holsten)", "peter holsten", "Peter Holsten", "holsten",
  "Urban Juncture (Bernard Loyd)", "bernard loyd", "Bernard Loyd", "urban juncture",
  "R2 Companies", "matt garrison", "Matt Garrison", "r2 companies",
  "Celadon Partners", "scott henry", "Scott Henry", "celadon",
  "Hispanic Housing Dev Corp (HHDC)", "hipolito roldan", "Hipolito Roldan", "hispanic housing",
  "Hispanic Housing Dev Corp (HHDC)", "paul roldan", "Paul Roldan", "hispanic housing",
  "The Habitat Company", "daniel levin", "Daniel Levin", "habitat company",
  "Chicago Neighborhood Initiatives (CNI)", "david doig", "David Doig", "cni chicago neighborhood initiatives park national bank",
  "Evergreen Real Estate Group", "stephen rappin", "Stephen Rappin", "evergreen real estate",
  "Evergreen Real Estate Group", "david block", "David Block", "evergreen real estate",
  "Full Circle Communities (Wilmoth)", "joshua wilmoth", "Joshua Wilmoth", "full circle",
  "Heartland Housing", "michael goldberg", "Michael Goldberg", "heartland housing",
  "The Michaels Organization (Levitt)", "michael levitt", "Michael Levitt", "michaels",
  "Matanky Realty Group", "barry matanky", "Barry Matanky", "matanky"
)

prin_humans <- entities |>
  filter(entity_source == "parent_developer_group") |>
  distinct(matter_id, developer_group = canonical_name) |>
  inner_join(group_principals, by = "developer_group", relationship = "many-to-many") |>
  transmute(
    matter_id,
    person_norm,
    entity_label,
    role_category = "beneficial_owner_individual",
    is_bank = FALSE,
    is_curated_principal = TRUE,
    ctx_str = paste(developer_group, extra_ctx)
  )

eds_humans <- bind_rows(
  entities |>
    filter(
      entity_source == "beneficial_owner_or_officer",
      role_category %in% c("beneficial_owner_individual", "officer_director_individual")
    ) |>
    mutate(person_norm = norm_person_full(canonical_name)) |>
    filter(nzchar(person_norm)) |>
    left_join(
      deals |> select(matter_id, developer_entity, developer_group, portal_project_name),
      by = "matter_id", relationship = "many-to-one"
    ) |>
    transmute(
      matter_id, person_norm,
      entity_label = canonical_name,
      role_category,
      is_bank = coalesce(is_tax_credit_syndicator_or_bank, FALSE),
      is_curated_principal = FALSE,
      ctx_str = paste(coalesce(developer_entity, ""), coalesce(developer_group, ""), coalesce(portal_project_name, ""))
    ),
  prin_humans
) |>
  group_by(matter_id, person_norm) |>
  summarise(
    entity_label = first(entity_label),
    # Prefer beneficial_owner_individual if the person appears as both owner and officer
    role_category = if ("beneficial_owner_individual" %in% role_category) "beneficial_owner_individual" else first(role_category),
    is_tax_credit_syndicator_or_bank = all(is_bank),
    is_curated_principal = any(is_curated_principal),
    ctx_str = paste(unique(ctx_str), collapse = " "),
    .groups = "drop"
  )

m_hum_raw <- eds_humans |>
  inner_join(indiv_idx, by = "person_norm", relationship = "many-to-many") |>
  filter(!is_verified_different_person(person_norm, employer))

# Match donor_employer strictly (not occupation!) against matter context tokens & verified 2-word phrases.
emp_hit_vec <- mapply(match_employer_to_context, m_hum_raw$ctx_str, m_hum_raw$employer, USE.NAMES = FALSE)

m_hum_scored <- m_hum_raw |>
  mutate(
    emp_confirmed = emp_hit_vec | (is_curated_principal & grepl("related midwest|sterling bay|farpoint|prime group|brinshore|holsten|\\bdl3\\b|habitat|celadon|idonije|\\bcni\\b|park national bank|hispanic housing|evergreen real estate|urban juncture|\\br2\\b|michaels|matanky|full circle|heartland housing", tolower(coalesce(employer, "")), perl = TRUE)),
    emp_blank = is_blank_or_placeholder_emp(employer),
    in_il_metro = state_clean %in% c("IL", "IN", "WI"),
    in_il = state_clean == "IL",
    has_re_occ = grepl(re_industry_occ_re, occ_emp_low, perl = TRUE),
    has_non_dev_occ = grepl(non_dev_occ_exclude_re, occ_emp_low, perl = TRUE),
    is_common_name = (fn_tok %in% common_first) & (ln_tok %in% common_last),
    is_rare_name = !(ln_tok %in% common_last) & nchar(fn_tok) >= 4L & nchar(ln_tok) >= 5L,
    is_same_name_as_recipient = norm_person_full(official_name) == person_norm
  )

# Propagate confirmation to <=$500 / blank-employer Illinois checks sharing the same person_norm
# and either a confirmed (zip5 / addr_key) or a rare surname! (Illinois only requires reporting
# employer/occupation on contributions > $500, so <$500 checks have employer = NA.)
hum_confirmed_keys <- m_hum_scored |>
  filter(emp_confirmed) |>
  distinct(person_norm, zip5, addr_key)
hum_confirmed_names <- unique(hum_confirmed_keys$person_norm)

m_hum <- m_hum_scored |>
  left_join(hum_confirmed_keys |> distinct(person_norm, zip5) |> mutate(zip_conf = TRUE),
    by = c("person_norm", "zip5"), relationship = "many-to-one") |>
  left_join(hum_confirmed_keys |> filter(nchar(trimws(addr_key)) >= 5L) |> distinct(person_norm, addr_key) |> mutate(addr_conf = TRUE),
    by = c("person_norm", "addr_key"), relationship = "many-to-one") |>
  mutate(
    zip_conf = coalesce(zip_conf, FALSE),
    addr_conf = coalesce(addr_conf, FALSE),
    name_has_tier1 = person_norm %in% hum_confirmed_names,
    match_tier = case_when(
      emp_confirmed ~ "h_tier1_name_plus_employer",
      name_has_tier1 & emp_blank & (addr_conf | zip_conf | (!is_common_name & in_il)) & !has_non_dev_occ ~ "h_tier1b_propagated_blank_emp",
      is_curated_principal & emp_blank & in_il & !(ln_tok %in% common_last) & n_distinct_zip_in_chi <= 3L & !has_non_dev_occ ~ "h_tier1b_curated_principal_il",
      in_il_metro & has_re_occ & !has_non_dev_occ & !is_common_name & nchar(ln_tok) >= 4L & n_distinct_zip_in_chi <= 3L ~ "h_tier2_name_plus_industry_occ_il",
      in_il & is_rare_name & emp_blank & !has_non_dev_occ & n_distinct_zip_in_chi <= 2L ~ "h_tier2c_rare_name_blank_emp_il",
      in_il & person_norm == "theaster gates" ~ "h_tier1b_curated_principal_il",
      in_il & has_re_occ & !has_non_dev_occ & is_common_name & nchar(ln_tok) >= 4L & n_distinct_addr_in_chi <= 1L ~ "h_tier2b_common_name_industry_occ_1addr",
      in_il & is_rare_name & !has_non_dev_occ & n_distinct_zip_in_chi <= 2L ~ "h_tier3_rare_name_il",
      TRUE ~ "drop_low_confidence"
    ),
    is_high_confidence = match_tier %in% c(
      "h_tier1_name_plus_employer", "h_tier1b_propagated_blank_emp",
      "h_tier1b_curated_principal_il", "h_tier2_name_plus_industry_occ_il",
      "h_tier2c_rare_name_blank_emp_il"
    )
  ) |>
  filter(match_tier != "drop_low_confidence", !is_same_name_as_recipient) |>
  transmute(
    matter_id,
    receipt_id,
    donor_channel = "human_owner_or_officer",
    entity_label,
    role_category,
    is_tax_credit_syndicator_or_bank,
    in_deal_window_entity = TRUE,
    match_tier,
    is_high_confidence,
    is_joint_donor,
    match_evidence = paste0(person_norm, " [emp=", coalesce(employer, "NA"), "; occ=", coalesce(occupation, "NA"), "]")
  )

cat(sprintf(
  "Channel A (EDS human owners/officers): %d candidate links (%d high-confidence; %d dropped low-confidence).\n",
  nrow(m_hum), sum(m_hum$is_high_confidence), nrow(m_hum_raw) - nrow(m_hum)
))

# --- 5. Channel B: Hired Board-of-Ethics Individual Lobbyists ---
# Link registered individual lobbyists hired by TIF developers directly to their personal ISBE gifts!
# Note: lobbyists are almost always in IL/Chicago and report occupation/employer = lobbyist/attorney/firm.
tif_lobs <- lob_clients |>
  group_by(matter_id, lobbyist_person_norm) |>
  summarise(
    entity_label = first(lobbyist_name),
    employer_std = paste(unique(na.omit(employer_std)), collapse = " | "),
    in_deal_window_entity = any(in_deal_window_pm2y),
    any_direct = any(!is_parent_group_match),
    .groups = "drop"
  ) |>
  filter(nzchar(lobbyist_person_norm))

m_lob_raw <- tif_lobs |>
  inner_join(indiv_idx, by = c("lobbyist_person_norm" = "person_norm"), relationship = "many-to-many") |>
  filter(!is_verified_different_person(lobbyist_person_norm, employer))

lob_emp_hit <- mapply(match_employer_to_context, paste(m_lob_raw$employer_std, m_lob_raw$entity_label), m_lob_raw$employer, USE.NAMES = FALSE)

m_lob_scored <- m_lob_raw |>
  mutate(
    emp_confirmed = lob_emp_hit,
    emp_blank = is_blank_or_placeholder_emp(employer),
    in_il = state_clean == "IL",
    has_lob_occ = grepl("lobby|attorney|lawyer|counsel|partner|gov.?t|government|public affairs|consult|real estate|law|managing|president|principal|ceo|director|founder|owner|architect|communications|strategies|relations", occ_emp_low, perl = TRUE),
    has_non_dev_occ = grepl(non_dev_occ_exclude_re, occ_emp_low, perl = TRUE),
    is_common_name = (fn_tok %in% common_first) & (ln_tok %in% common_last),
    is_rare_name = !(ln_tok %in% common_last) & nchar(fn_tok) >= 4L & nchar(ln_tok) >= 5L,
    is_same_name_as_recipient = norm_person_full(official_name) == lobbyist_person_norm
  )

lob_confirmed_keys <- m_lob_scored |>
  filter(emp_confirmed) |>
  distinct(lobbyist_person_norm, zip5, addr_key)
lob_confirmed_names <- unique(lob_confirmed_keys$lobbyist_person_norm)

m_lob <- m_lob_scored |>
  left_join(lob_confirmed_keys |> distinct(lobbyist_person_norm, zip5) |> mutate(zip_conf = TRUE),
    by = c("lobbyist_person_norm", "zip5"), relationship = "many-to-one") |>
  left_join(lob_confirmed_keys |> filter(nchar(trimws(addr_key)) >= 5L) |> distinct(lobbyist_person_norm, addr_key) |> mutate(addr_conf = TRUE),
    by = c("lobbyist_person_norm", "addr_key"), relationship = "many-to-one") |>
  mutate(
    zip_conf = coalesce(zip_conf, FALSE),
    addr_conf = coalesce(addr_conf, FALSE),
    name_has_tier1 = lobbyist_person_norm %in% lob_confirmed_names,
    match_tier = case_when(
      emp_confirmed ~ "l_tier1_lobbyist_plus_employer",
      name_has_tier1 & emp_blank & (addr_conf | zip_conf | (!is_common_name & in_il)) & !has_non_dev_occ ~ "l_tier1b_propagated_blank_emp",
      in_il & has_lob_occ & !has_non_dev_occ & !is_common_name & nchar(ln_tok) >= 4L & n_distinct_zip_in_chi <= 4L ~ "l_tier2_lobbyist_plus_occ_il",
      in_il & is_rare_name & emp_blank & !has_non_dev_occ & n_distinct_zip_in_chi <= 2L ~ "l_tier2c_rare_lobbyist_blank_emp_il",
      in_il & is_rare_name & !has_non_dev_occ & n_distinct_zip_in_chi <= 2L ~ "l_tier3_rare_lobbyist_il",
      TRUE ~ "drop_low_confidence"
    ),
    is_high_confidence = match_tier %in% c(
      "l_tier1_lobbyist_plus_employer", "l_tier1b_propagated_blank_emp",
      "l_tier2_lobbyist_plus_occ_il", "l_tier2c_rare_lobbyist_blank_emp_il"
    )
  ) |>
  filter(match_tier != "drop_low_confidence", !is_same_name_as_recipient) |>
  transmute(
    matter_id,
    receipt_id,
    donor_channel = "hired_lobbyist_person",
    entity_label = paste0(str_to_title(entity_label), " [", employer_std, "]"),
    role_category = if_else(any_direct, "registered_lobbyist_direct", "registered_lobbyist_parent"),
    is_tax_credit_syndicator_or_bank = FALSE,
    in_deal_window_entity,
    match_tier,
    is_high_confidence,
    is_joint_donor,
    match_evidence = paste0(lobbyist_person_norm, " | ", employer_std, " [emp=", coalesce(employer, "NA"), "; occ=", coalesce(occupation, "NA"), "]")
  )

cat(sprintf(
  "Channel B (Hired Board-of-Ethics individual lobbyists): %d links (%d high-confidence; %d dropped).\n",
  nrow(m_lob), sum(m_lob$is_high_confidence), nrow(m_lob_raw) - nrow(m_lob)
))

# --- 6. Channel C: Developer Entities & Parent Developer Groups (Org/LLC/PAC rows) ---
org_idx <- rcpt |>
  filter(!is_individual_row, nzchar(org_norm)) |>
  mutate(last_low = tolower(coalesce(last_only_name, ""))) |>
  select(receipt_id, org_norm, last_only_name, last_low, d2_part_clean)

bank_synd_re <- paste(
  "bank of america|citibank|citigroup|citicorp|jpmorgan|jp morgan|chase\\b|royal bank|\\brbc\\b",
  "u\\.?\\s*s\\.?\\s*bancorp|u\\.?\\s*s\\.?\\s*bank\\b|\\bbmo\\b|harris n\\.?a\\.?|wells fargo",
  "national equity fund|\\bnef\\b|nefac|enterprise community|raymond james|stratford capital",
  "richman group|hudson housing|\\bcibc\\b|northern trust|wintrust|fifth third|\\bpnc\\b",
  "goldman sachs|keybank|\\bcrea\\b|alliant capital|aegon|boston capital|cinnaire|stifel",
  "aetna life|cvs health|prudential|metlife|nationwide|allstate|state farm|liberty mutual",
  "duncan[-\\s]williams|cabrera capital markets|loop capital|mesirow|robert w\\.? baird|piper sandler",
  "ice miller|chapman and cutler",
  sep = "|"
)

generic_org_blocklist <- c(
  "", "none", "n a", "na", "chicago", "city of chicago", "illinois", "cook county",
  "development", "partners", "housing", "associates", "properties", "real estate",
  "management", "services", "group", "holdings", "ventures", "capital", "fund", "trust",
  "foundation", "center", "community", "construction", "building", "design", "consulting",
  "investments", "enterprises", "american", "national", "united", "midwest", "chicago housing authority"
)

dev_queries <- bind_rows(
  deals |> transmute(matter_id, q_src = "developer_entity", q_raw = developer_entity, is_bank = FALSE),
  filings |> transmute(matter_id, q_src = "eds_disclosing_party", q_raw = disclosing_party_name, is_bank = FALSE),
  entities |>
    filter(entity_source == "beneficial_owner_or_officer", role_category %in% c("beneficial_owner_entity", "controlling_entity")) |>
    transmute(matter_id, q_src = role_category, q_raw = canonical_name, is_bank = coalesce(is_tax_credit_syndicator_or_bank, FALSE))
) |>
  filter(!is.na(q_raw), nzchar(trimws(q_raw))) |>
  mutate(
    is_bank = is_bank | grepl(bank_synd_re, q_raw, ignore.case = TRUE, perl = TRUE),
    org_norm = norm_org(q_raw),
    n_tok = lengths(strsplit(org_norm, " ", fixed = TRUE))
  ) |>
  filter(!is_bank, nchar(org_norm) >= 6L, (n_tok >= 2L | nchar(org_norm) >= 10L), !(org_norm %in% generic_org_blocklist)) |>
  distinct(matter_id, org_norm, .keep_all = TRUE)

m_dev_exact <- dev_queries |>
  inner_join(org_idx, by = "org_norm", relationship = "many-to-many") |>
  transmute(
    matter_id, receipt_id,
    donor_channel = "developer_entity_or_group",
    entity_label = q_raw,
    role_category = q_src,
    is_tax_credit_syndicator_or_bank = FALSE,
    in_deal_window_entity = TRUE,
    match_tier = "o_tier1_exact_dev_entity",
    is_high_confidence = TRUE,
    is_joint_donor = FALSE,
    match_evidence = paste0("exact_org: ", org_norm, " -> ", last_only_name)
  )

# Parent developer group patterns (including corporate PACs)
dev_grp_isbe_rules <- tribble(
  ~developer_group, ~pat, ~excl,
  "Related Midwest", "\\brelated (?:midwest|chicago|companies|development|affordable|urban|management|pac)\\b|\\broosevelt clark partners\\b|\\blr development\\b", "",
  "Sterling Bay", "\\bsterling bay\\b|\\balloy property\\b", "",
  "Brinshore Development (Sciortino/Brint)", "\\bbrinshore\\b", "",
  "The Prime Group (Reschke)", "^prime group\\b|\\bprime group (?:realty|development|hotels|chicago|partners|holdings|inc)\\b", "insurance|travel|dental|medical",
  "DL3 Realty (Leon Walker)", "\\bdl3\\b|\\bdl 3\\b", "",
  "Farpoint Development", "\\bfarpoint\\b", "",
  "R2 Companies", "^r2 companies\\b|^r 2 companies\\b|\\br2 partners\\b", "",
  "Baum Revision / Revision Group", "\\bbaum revision\\b|\\bbaum development\\b|\\brevision group\\b", "",
  "Celadon Partners", "\\bceladon (?:partners|holdings|development|construction)\\b", "",
  "The Habitat Company", "^habitat$|\\bhabitat company\\b", "for humanity",
  "Holsten Real Estate (Peter Holsten)", "\\bholsten (?:real estate|development|management)\\b", "",
  "The Community Builders (TCB)", "\\bcommunity builders\\b", "westside|austin|north lawndale",
  "The Michaels Organization (Levitt)", "\\bmichaels (?:development|organization|chicago|management)\\b", "stores",
  "Hispanic Housing Dev Corp (HHDC)", "\\bhispanic housing\\b", "",
  "Chicago Neighborhood Initiatives (CNI)", "\\bchicago neighborhood initiatives\\b", "",
  "Interfaith Housing Dev Corp", "\\binterfaith housing development\\b", "",
  "Evergreen Real Estate Group", "\\bevergreen real estate\\b", "",
  "Gorman & Company", "^gorman and$|\\bgorman and company\\b", "",
  "Heartland Housing", "\\bheartland housing\\b", "",
  "Bickerdike Redevelopment Corp", "\\bbickerdike\\b", "",
  "Cabrera Capital", "\\bcabrera capital(?: partners)?\\b", "",
  "548 Development (AJ Patton)", "\\b548 (?:development|capital|enterprise)\\b", "",
  "Yellow Banana", "\\byellow banana\\b", "",
  "Urban Juncture (Bernard Loyd)", "\\burban juncture\\b", "",
  "Fulton Street Companies", "\\bfulton street (?:companies|development|partners)\\b", "",
  "Shapack Partners", "\\bshapack\\b", "",
  "Marquette Companies", "\\bmarquette companies\\b|\\bmarquette development\\b", "university|bank|park",
  "Matanky Realty Group", "\\bmatanky\\b", "",
  "Senior Lifestyle / Senior Suites", "\\bsenior lifestyle\\b", "",
  "Keleman Capital (Israel Idonije)", "\\bkeleman capital\\b", "",
  "Full Circle Communities (Wilmoth)", "\\bfull circle communities\\b", "",
  "Preservation of Affordable Housing (POAH)", "\\bpreservation of affordable housing\\b", "",
  "Pennrose", "\\bpennrose\\b", "",
  "Turnstone Development", "\\bturnstone development\\b", "",
  "Mercy Housing Lakefront", "\\bmercy housing\\b", "",
  "Lawndale Christian Dev Corp", "\\blawndale christian development\\b", ""
)

matter_groups <- entities |>
  filter(entity_source == "parent_developer_group") |>
  distinct(matter_id, developer_group = canonical_name)

grp_isbe_hits <- lapply(seq_len(nrow(dev_grp_isbe_rules)), function(r) {
  hit <- grepl(dev_grp_isbe_rules$pat[r], org_idx$org_norm, perl = TRUE)
  if (nzchar(dev_grp_isbe_rules$excl[r])) hit <- hit & !grepl(dev_grp_isbe_rules$excl[r], org_idx$org_norm, perl = TRUE)
  if (!any(hit)) return(tibble())
  tibble(developer_group = dev_grp_isbe_rules$developer_group[r], receipt_id = org_idx$receipt_id[hit], last_only_name = org_idx$last_only_name[hit])
}) |>
  bind_rows()

m_dev_grp <- matter_groups |>
  inner_join(grp_isbe_hits, by = "developer_group", relationship = "many-to-many") |>
  transmute(
    matter_id, receipt_id,
    donor_channel = "developer_entity_or_group",
    entity_label = developer_group,
    role_category = "parent_developer_group",
    is_tax_credit_syndicator_or_bank = FALSE,
    in_deal_window_entity = TRUE,
    match_tier = "o_tier2_parent_dev_group",
    is_high_confidence = TRUE,
    is_joint_donor = FALSE,
    match_evidence = paste0("parent_grp: ", developer_group, " -> ", last_only_name)
  )

cat(sprintf("Channel C (Developer entities & parent groups): %d exact + %d parent-group links.\n", nrow(m_dev_exact), nrow(m_dev_grp)))

# --- 7. Channel D: Retained Firms & Major Law/Consulting Firm PACs ---
retained_firms <- entities |>
  filter(entity_source == "retained_party") |>
  distinct(matter_id, canonical_name, role_category) |>
  mutate(org_norm = norm_org(canonical_name))

# Curated firm + PAC regex rules for top repeat TIF law firms, TIF consultants, and major Chicago GCs
firm_pac_rules <- tribble(
  ~canonical_name, ~pat,
  "DLA Piper", "\\bdla piper\\b",
  "Applegate & Thorne-Thomsen", "\\bapplegate\\b.*\\bthorne\\b",
  "Neal & Leroy", "\\bneal\\s+(?:and|&)\\s+leroy\\b",
  "Dykema Gossett", "\\bdykema\\b",
  "Taft / Shefsky & Froelich", "\\btaft stettinius\\b|\\bshefsky\\s+(?:and|&)\\s+froelich\\b|\\btaft law\\b|\\btaft pac\\b",
  "Taft Stettinius & Hollister", "\\btaft stettinius\\b|\\bshefsky\\s+(?:and|&)\\s+froelich\\b|\\btaft law\\b|\\btaft pac\\b",
  "Elrod Friedman", "\\belrod friedman\\b",
  "Chico & Nunes", "\\bchico\\s+(?:and|&)\\s+nunes\\b",
  "Charity & Associates", "\\bcharity\\s+(?:and|&)\\s+associates\\b",
  "Laube Companies / DRW", "\\blaube (?:consulting|companies|group)\\b",
  "Laube Companies", "\\blaube (?:consulting|companies|group)\\b",
  "SB Friedman", "\\bs\\s*b\\s*friedman\\b",
  "Johnson Research Group", "\\bjohnson research group\\b",
  "Katten Muchin Rosenman", "\\bkatten muchin\\b",
  "Ginsberg Jacobs", "\\bginsberg jacobs\\b",
  "Kutak Rock", "\\bkutak rock\\b",
  "Reyes Kurson", "\\breyes kurson\\b",
  "Acosta Ezgur", "\\bacosta ezgur\\b|\\blaw offices of rolando(?: r)? acosta\\b",
  "Tiber Hudson", "\\btiber hudson\\b",
  "Kraus Lam", "\\bkraus lam\\b",
  "Schain Banks", "\\bschain (?:banks|burney)\\b",
  "Thompson Coburn", "\\bthompson coburn\\b",
  "Foley & Lardner", "\\bfoley\\s+(?:and|&)\\s+lardner\\b",
  "Vedder Price", "\\bvedder price\\b",
  "Barnes & Thornburg", "\\bbarnes\\s+(?:and|&)\\s+thornburg\\b",
  "Quarles & Brady", "\\bquarles\\s+(?:and|&)\\s+brady\\b",
  "Greenberg Traurig", "\\bgreenberg traurig\\b",
  "Mayer Brown", "\\bmayer brown\\b",
  "Polsinelli", "\\bpolsinelli\\b",
  "Sidley Austin", "\\bsidley austin\\b",
  "Winston & Strawn", "\\bwinston\\s+(?:and|&)\\s+strawn\\b",
  "Kirkland & Ellis", "\\bkirkland\\s+(?:and|&)\\s+ellis\\b",
  "Jenner & Block", "\\bjenner\\s+(?:and|&)\\s+block\\b",
  "Croke Fairchild Duarte & Beres", "\\bcroke fairchild\\b",
  "Cozen O'Connor Public Strategies", "\\bcozen o ?connor\\b",
  "Cornerstone Government Affairs", "\\bcornerstone government affairs\\b",
  "McGuireWoods Consulting", "\\bmcguirewoods\\b",
  "Daley & Georges", "\\bdaley\\s+(?:and|&)\\s+georges\\b",
  "Law Offices of Samuel V.P. Banks", "\\bsamuel v ?p banks\\b",
  "Lightengale Group", "\\blighten ?gale\\b",
  "MacRostie Historic Advisors", "\\bmacrostie\\b",
  "Polsky & Associates", "\\bpolsky\\s+(?:and|&)\\s+associates\\b",
  "Pilewski & Associates", "\\bpilewski\\b",
  "Sugar Felsenthal / Fisher Cohen (SWK)", "\\bsugar felsenthal\\b|\\bfisher cohen\\b",
  "Akerman", "\\bakerman\\b",
  "Schuyler Roche & Crisham", "\\bschuyler roche\\b",
  "Burke Warren MacKay & Serritella", "\\bburke warren\\b",
  "Much Shelist", "\\bmuch shelist\\b",
  "Meltzer Purtill & Stelle", "\\bmeltzer purtill\\b",
  "Nixon Peabody", "\\bnixon peabody\\b",
  "Holland & Knight", "\\bholland\\s+(?:and|&)\\s+knight\\b",
  "Dentons", "\\bdentons\\b",
  "Perkins Coie", "\\bperkins coie\\b",
  "Linn-Mathes", "\\blinn ?mathes\\b",
  "James McHugh Construction", "\\bjames mchugh\\b|\\bmchugh construction\\b",
  "Powers & Sons Construction", "\\bpowers\\s+(?:and|&)\\s+sons\\b",
  "Burling Builders", "\\bburling builders\\b",
  "Skender", "\\bskender construction\\b|^skender$",
  "Walsh Construction", "\\bwalsh construction\\b",
  "W.E. O'Neil", "\\bw ?e ?o ?neil\\b",
  "Clayco", "\\bclayco\\b",
  "Ujamaa Construction", "\\bujamaa\\b",
  "BOWA Construction", "\\bbowa construction\\b",
  "F.H. Paschen", "\\bf ?h ?paschen\\b|\\bpaschen\\b",
  "Pepper Construction", "\\bpepper construction\\b",
  "McShane Construction", "\\bmcshane construction\\b",
  "Leopardo", "\\bleopardo\\b"
)

firm_pac_hits <- lapply(seq_len(nrow(firm_pac_rules)), function(r) {
  hit <- grepl(firm_pac_rules$pat[r], org_idx$org_norm, perl = TRUE)
  if (!any(hit)) return(tibble())
  tibble(canonical_name = firm_pac_rules$canonical_name[r], receipt_id = org_idx$receipt_id[hit], last_only_name = org_idx$last_only_name[hit])
}) |>
  bind_rows()

m_ret_pac <- retained_firms |>
  inner_join(firm_pac_hits, by = "canonical_name", relationship = "many-to-many") |>
  transmute(
    matter_id, receipt_id,
    donor_channel = "retained_firm_or_pac",
    entity_label = canonical_name,
    role_category,
    is_tax_credit_syndicator_or_bank = FALSE,
    in_deal_window_entity = TRUE,
    match_tier = "f_tier1_retained_firm_or_pac",
    is_high_confidence = TRUE,
    is_joint_donor = FALSE,
    match_evidence = paste0("retained_pac: ", canonical_name, " -> ", last_only_name)
  )

# Exact org_norm match for all other retained firms (>= 2 words, >= 8 chars, not in blocklist)
m_ret_exact <- retained_firms |>
  filter(!(canonical_name %in% firm_pac_rules$canonical_name)) |>
  mutate(n_tok = lengths(strsplit(org_norm, " ", fixed = TRUE))) |>
  filter(n_tok >= 2L, nchar(org_norm) >= 8L, !(org_norm %in% generic_org_blocklist)) |>
  inner_join(org_idx, by = "org_norm", relationship = "many-to-many") |>
  transmute(
    matter_id, receipt_id,
    donor_channel = "retained_firm_or_pac",
    entity_label = canonical_name,
    role_category,
    is_tax_credit_syndicator_or_bank = FALSE,
    in_deal_window_entity = TRUE,
    match_tier = "f_tier2_retained_firm_exact",
    is_high_confidence = TRUE,
    is_joint_donor = FALSE,
    match_evidence = paste0("retained_exact: ", org_norm, " -> ", last_only_name)
  )

# Also Channel E: Corporate/PAC contributions from lobbying firms (employer_std) hired by TIF clients
# (kept cleanly distinct so we don't double-count a firm already matched via retained_firm_or_pac!)
hired_lob_firms <- lob_clients |>
  filter(!is.na(employer_std), nzchar(employer_std)) |>
  group_by(matter_id, employer_std) |>
  summarise(in_deal_window_entity = any(in_deal_window_pm2y), .groups = "drop") |>
  mutate(org_norm = norm_org(employer_std))

m_lobfirm_pac <- hired_lob_firms |>
  inner_join(firm_pac_hits, by = c("employer_std" = "canonical_name"), relationship = "many-to-many") |>
  transmute(
    matter_id, receipt_id,
    donor_channel = "hired_lobbyist_firm",
    entity_label = employer_std,
    role_category = "lobbying_firm_employer",
    is_tax_credit_syndicator_or_bank = FALSE,
    in_deal_window_entity,
    match_tier = "f_tier1_lob_firm_or_pac",
    is_high_confidence = TRUE,
    is_joint_donor = FALSE,
    match_evidence = paste0("lob_firm_pac: ", employer_std, " -> ", last_only_name)
  )

cat(sprintf(
  "Channel D/E (Retained & lobbying firms/PACs): %d retained PAC + %d retained exact + %d lobbying-firm PAC links.\n",
  nrow(m_ret_pac), nrow(m_ret_exact), nrow(m_lobfirm_pac)
))

# --- 8. Combine All Channels, Deduplicate (matter_id, donor_channel, receipt_id), & Attach Timing/Roles ---
all_links <- bind_rows(m_hum, m_lob, m_dev_exact, m_dev_grp, m_ret_pac, m_ret_exact, m_lobfirm_pac) |>
  arrange(matter_id, donor_channel, receipt_id, desc(is_high_confidence), match_tier) |>
  distinct(matter_id, donor_channel, receipt_id, .keep_all = TRUE)

# Attach deal metadata and receipt metadata
deal_meta <- deals |>
  select(
    matter_id, record_number, file_year, passed_flag, is_rda_amendment,
    introduction_date, final_action_date, ward, alderman, tif_district,
    portal_project_name, developer_group, tif_amount
  )

isbe_links <- all_links |>
  inner_join(deal_meta, by = "matter_id", relationship = "many-to-one") |>
  inner_join(
    rcpt |> select(
      receipt_id, committee_id, committee_name, official_name, official_type, committee_role,
      official_ward, recip_is_sitting_alderman, recip_is_finance_chair_on_date,
      recip_is_zoning_chair_on_date, recip_is_sitting_mayor_on_date,
      rcv_date, rcv_date_eff, rcv_year, amount, d2_part = d2_part_clean, doc_name,
      donor_last_only = last_only_name, donor_first = first_name,
      donor_occupation = occupation, donor_employer = employer,
      donor_city = city, donor_state = state_clean, donor_zip5 = zip5
    ),
    by = "receipt_id", relationship = "many-to-one"
  ) |>
  mutate(
    days_from_intro = as.integer(rcv_date_eff - introduction_date),
    days_from_final = as.integer(rcv_date_eff - final_action_date),
    timing_window = case_when(
      !is.na(days_from_intro) & days_from_intro >= -730L & days_from_intro < 0L ~ "pre_24m",
      !is.na(days_from_intro) & days_from_intro >= 0L & !is.na(days_from_final) & days_from_final <= 0L ~ "during_council",
      !is.na(days_from_final) & days_from_final > 0L & days_from_final <= 365L ~ "post_12m",
      !is.na(days_from_intro) & days_from_intro >= -1095L & days_from_intro < -730L ~ "pre_24_36m",
      !is.na(days_from_final) & days_from_final > 365L & days_from_final <= 730L ~ "post_12_24m",
      TRUE ~ "outside_window"
    ),
    recipient_role_for_deal = case_when(
      committee_role == "ie_superpac" ~ "mayor_ie_superpac",
      committee_role == "caucus_pac" ~ "caucus_pac",
      official_type == "mayor" ~ "mayor",
      official_type == "citywide_other" ~ "citywide_other",
      committee_role == "ward_organization" & !is.na(ward) & official_ward == ward ~ "own_ward_org",
      committee_role == "ward_organization" ~ "other_ward_org",
      official_type == "alderman" & !is.na(alderman) & official_name == alderman ~ "own_ward_alderman",
      official_type == "alderman" & recip_is_finance_chair_on_date ~ "finance_chair",
      official_type == "alderman" & recip_is_zoning_chair_on_date ~ "zoning_chair",
      official_type == "alderman" ~ "other_alderman",
      TRUE ~ "other"
    ),
    is_board_or_officer_only = donor_channel == "human_owner_or_officer" & role_category == "officer_director_individual",
    isbe_link_id = sprintf("il_%08d", row_number())
  ) |>
  select(
    isbe_link_id, receipt_id, matter_id, record_number, file_year, passed_flag,
    ward, alderman, introduction_date, final_action_date, tif_amount,
    donor_channel, entity_label, role_category, is_board_or_officer_only, is_tax_credit_syndicator_or_bank,
    in_deal_window_entity, match_tier, is_high_confidence, is_joint_donor, match_evidence,
    committee_id, committee_name, official_name, official_type, committee_role, official_ward,
    recip_is_sitting_alderman, recip_is_finance_chair_on_date, recip_is_zoning_chair_on_date,
    recip_is_sitting_mayor_on_date, recipient_role_for_deal,
    rcv_date, rcv_date_eff, rcv_year, amount, d2_part, doc_name,
    donor_first, donor_last_only, donor_occupation, donor_employer, donor_city, donor_state, donor_zip5,
    days_from_intro, days_from_final, timing_window
  )

cat(sprintf(
  "\nTotal ISBE link rows: %d (%d unique receipt_ids; %d distinct passed matters).\n",
  nrow(isbe_links),
  n_distinct(isbe_links$receipt_id),
  n_distinct(isbe_links$matter_id[isbe_links$passed_flag])
))
cat("Unique receipt_id totals by donor_channel x is_high_confidence x is_bank (no double counting across matters):\n")
print(
  isbe_links |>
    distinct(donor_channel, is_high_confidence, is_tax_credit_syndicator_or_bank, receipt_id, amount) |>
    group_by(donor_channel, is_high_confidence, is_tax_credit_syndicator_or_bank) |>
    summarise(n_receipts = n(), dollars = round(sum(amount)), .groups = "drop") |>
    arrange(donor_channel, desc(is_high_confidence)),
  n = 30
)

SaveData(isbe_links, "isbe_link_id", "../output/tif_isbe_contribution_links.parquet", compression = "zstd")
