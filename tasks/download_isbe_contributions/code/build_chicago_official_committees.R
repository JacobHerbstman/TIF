# setwd("tasks/download_isbe_contributions/code")
# Builds a 1-row-per-committee audited crosswalk mapping ISBE committee_id to Chicago aldermen
# (serving 2006-2026), Chicago mayors (1989-2026), citywide officers (Clerk/Treasurer),
# affiliated PACs (e.g. The Burnham Committee), City Council caucus PACs, and Chicago ward
# party organizations (Wards 1-50).
#
# CRITICAL: Excludes multi-candidate PACs (like Chicago Aldermanic Black Caucus PAC or JCUA Votes)
# from individual alderman personal_candidate_committee rows so donations to a caucus PAC are never
# misattributed to or double-counted across every alderman listed on its D-1 statement.
# Output: ../output/isbe_chicago_official_committees.parquet (unique key: committee_id)
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

committees <- arrow::read_parquet("../output/isbe_committees.parquet") |>
  as_tibble()
candidates <- arrow::read_parquet("../output/isbe_candidates.parquet") |>
  as_tibble()
cmte_cand <- arrow::read_parquet("../output/isbe_cmte_candidate_links.parquet") |>
  as_tibble()
officers <- arrow::read_parquet("../output/isbe_officers.parquet") |>
  as_tibble()
cmte_off <- arrow::read_parquet("../output/isbe_cmte_officer_links.parquet") |>
  as_tibble()

alderman_terms <- readr::read_csv("../input/chicago_alderman_terms.csv", show_col_types = FALSE) |>
  mutate(start_date = as.Date(start_date), end_date = as.Date(end_date))
leadership_terms <- readr::read_csv("chicago_leadership_terms.csv", show_col_types = FALSE) |>
  mutate(start_date = as.Date(start_date), end_date = as.Date(end_date))

# Copy leadership terms cleanly into ../output/ so downstream tasks can symlink strictly to output/.
invisible(file.copy("chicago_leadership_terms.csv", "../output/chicago_leadership_terms.csv", overwrite = TRUE))

clean_tok <- function(x) {
  gsub("[^a-z]+", "", tolower(coalesce(as.character(x), "")))
}

# Canonical first-name nickname equivalence map for matching alderman_terms -> ISBE candidates
first_name_aliases <- function(fn) {
  switch(fn,
    pat = c("pat", "patricia", "patrick"),
    ed = c("ed", "edward"),
    dick = c("dick", "richard"),
    deb = c("deb", "deborah", "debra"),
    tom = c("tom", "thomas"),
    bill = c("bill", "william"),
    jim = c("jim", "james"),
    joe = c("joe", "joseph"),
    matt = c("matt", "matthew"),
    marty = c("marty", "martin"),
    proco = c("proco", "joe", "joseph"),
    vi = c("vi", "viola"),
    bob = c("bob", "robert"),
    greg = c("greg", "gregory"),
    tim = c("tim", "timothy"),
    mike = c("mike", "michael"),
    milly = c("milly", "milagros"),
    gil = c("gil", "gilbert"),
    dan = c("dan", "daniel", "danny"),
    danny = c("danny", "daniel", "dan"),
    ted = c("ted", "theodore"),
    ray = c("ray", "raymond", "regner"),
    gene = c("gene", "eugene"),
    bernie = c("bernie", "bernard"),
    manny = c("manny", "manuel"),
    marge = c("marge", "margaret"),
    nick = c("nick", "nicholas"),
    steve = c("steve", "steven", "stephen"),
    chris = c("chris", "christopher"),
    rod = c("rod", "roderick"),
    will = c("will", "william"),
    william = c("william", "will", "bill"),
    matthew = c("matthew", "matt"),
    robert = c("robert", "bob"),
    gregory = c("gregory", "greg"),
    timothy = c("timothy", "tim"),
    daniel = c("daniel", "danny", "dan"),
    thomas = c("thomas", "tom"),
    james = c("james", "jim"),
    patrick = c("patrick", "pat"),
    nicholas = c("nicholas", "nick"),
    raymond = c("raymond", "ray"),
    richard = c("richard", "dick"),
    deborah = c("deborah", "deb", "debra"),
    eugene = c("eugene", "gene"),
    bernard = c("bernard", "bernie"),
    michael = c("michael", "mike"),
    joseph = c("joseph", "joe"),
    fn
  )
}

# Count distinct candidate last names linked to each committee_id to detect multi-candidate PACs/slate committees.
cmte_person_counts <- cmte_cand |>
  inner_join(candidates |> select(candidate_id, last_name, first_name), by = "candidate_id", relationship = "many-to-one") |>
  mutate(person_key = paste(clean_tok(first_name), clean_tok(last_name))) |>
  group_by(committee_id) |>
  summarise(n_linked_persons = n_distinct(person_key), .groups = "drop")

# Prepare Chicago candidate table (Alderperson, Alderman, Ward Committeeperson).
# Guard strictly against suburbs (North Chicago, Chicago Heights, East/West Chicago, Chicago Ridge).
cand_chi <- candidates |>
  mutate(
    city_low = tolower(trimws(coalesce(city, ""))),
    dist_low = tolower(trimws(coalesce(district, ""))),
    off_low = tolower(trimws(coalesce(office, ""))),
    is_suburb_dist = grepl("north chicago|chicago heights|east chicago|west chicago|chicago ridge|south chicago heights", dist_low),
    is_chi_city = city_low == "chicago",
    is_chi_dist = !is_suburb_dist & (dist_low == "chicago" | grepl("^chicago\\s+[0-9]+$", dist_low)),
    # Note: ISBE candidate_id/district sometimes holds text; coerce safely without warnings.
    dist_ward = suppressWarnings(as.integer(coalesce(
      str_match(dist_low, "^chicago\\s+([0-9]+)$")[, 2],
      if_else(is_chi_city & grepl("^[0-9]+$", dist_low), dist_low, NA_character_)
    ))),
    is_ward_office = off_low %in% c("alderperson", "alderman", "committee person", "committeeperson", "committeeman"),
    # Strip quoted nicknames before extracting first/last token, while keeping full stripped string for matching.
    fn_clean = clean_tok(str_split_fixed(gsub('"[^"]*"', " ", trimws(coalesce(first_name, ""))), "\\s+", 2)[, 1]),
    ln_clean = clean_tok(gsub(",?\\s*(?:jr\\.?|sr\\.?|ii|iii|iv)$", "", tolower(trimws(coalesce(last_name, ""))))),
    full_low = tolower(paste(coalesce(first_name, ""), coalesce(last_name, "")))
  ) |>
  filter((is_chi_city | is_chi_dist), !is_suburb_dist, is_ward_office)

ald_2006 <- alderman_terms |>
  filter(end_date >= as.Date("2006-01-01")) |>
  distinct(alderman, ward) |>
  group_by(alderman) |>
  summarise(
    wards_list = list(sort(unique(ward))),
    primary_ward = last(sort(unique(ward))),
    .groups = "drop"
  ) |>
  mutate(
    ald_no_suf = str_squish(gsub(",?\\s*(?:Jr\\.?|Sr\\.?|II|III|IV)$", "", alderman, ignore.case = TRUE)),
    ald_fn = clean_tok(str_split_fixed(ald_no_suf, "\\s+", 2)[, 1]),
    # Keep multi-word surname for "La Spata", "Rodriguez-Sanchez", "Ramirez-Rosa", "Manaa-Hoppenworth", "Sigcho-Lopez"
    ald_ln = clean_tok(str_replace(ald_no_suf, "^\\S+\\s+(?:[A-Z]\\.?\\s+|Ann\\s+|Joe\\s+|Daley\\s+|Denise\\s+|Sadlowski\\s+|Redmond\\s+|M\\.?\\s+)?", ""))
  )

# Automated candidate -> single-candidate personal committee match
auto_hits <- list()
for (i in seq_len(nrow(ald_2006))) {
  nm <- ald_2006$alderman[i]
  ws <- ald_2006$wards_list[[i]]
  fn <- ald_2006$ald_fn[i]
  ln <- ald_2006$ald_ln[i]
  fn_opts <- first_name_aliases(fn)

  # Match exact surname (or hyphenated/compound surname containment for multi-part Hispanic surnames)
  c_match <- cand_chi |>
    filter(
      ln_clean == ln | (nchar(ln) >= 9L & (grepl(ln, ln_clean, fixed = TRUE) | (nchar(ln_clean) >= 6L & grepl(ln_clean, ln, fixed = TRUE)))),
      fn_clean %in% fn_opts | (fn == "proco" & grepl("proco|moreno", full_low)) | (fn == "joann" & grepl("jo\\s*ann", full_low))
    ) |>
    # Require ward match when dist_ward is known and in 1..50 (allows blank/Chicago-only districts like 2023+ filings)
    filter(is.na(dist_ward) | dist_ward %in% ws)

  # Special disambiguation for Walter Burnett, Jr. vs Walter Redmond Burnett (same ward 27!)
  if (nm == "Walter Burnett, Jr.") {
    c_match <- c_match |> filter(!grepl("red(?:mond)?", full_low))
  } else if (nm == "Walter Redmond Burnett") {
    c_match <- c_match |> filter(grepl("red(?:mond)?", full_low))
  }
  # Disambiguate Ray Suarez vs Ray Frias, Patrick Daley Thompson vs others, Mary Ann Smith vs Mary Smith
  if (nm == "Mary Ann Smith") {
    c_match <- c_match |> filter(grepl("ann", full_low) | dist_ward == 48L)
  }

  if (nrow(c_match) == 0L) next

  cm_join <- c_match |>
    inner_join(cmte_cand, by = "candidate_id", relationship = "many-to-many") |>
    inner_join(committees |> select(committee_id, committee_name = name, type_of_committee, status, city, creation_date, status_date), by = "committee_id", relationship = "many-to-one") |>
    left_join(cmte_person_counts, by = "committee_id", relationship = "many-to-one") |>
    mutate(
      cn_low = tolower(coalesce(committee_name, "")),
      is_ward_org_name = grepl("ward\\s+(?:reg(?:ular)?\\s+)?(?:dem|rep|civic|ind|party|org|ad book|vote hope|club|pac)", cn_low) |
        grepl("democratic party of the [0-9]+|democratic organization$", cn_low),
      is_pac_or_slate = grepl("\\bpac\\b|caucus|political action|plumbing industry|black political network|united working|jcua|seiu|afscme|realtors|carpenters|laborers|majority party|progressive government|lawyers for|independent political|coalition|workers|teachers", cn_low),
      is_personal_type = coalesce(type_of_committee, "") == "Candidate" | (is.na(type_of_committee) & coalesce(n_linked_persons, 99L) <= 2L)
    ) |>
    filter(
      is_personal_type,
      !is_ward_org_name,
      !is_pac_or_slate,
      coalesce(type_of_committee, "") != "Political Party",
      coalesce(type_of_committee, "") != "Political Action",
      coalesce(type_of_committee, "") != "Independent Expenditure"
    ) |>
    distinct(committee_id, .keep_all = TRUE)

  if (nrow(cm_join) == 0L) next
  auto_hits[[length(auto_hits) + 1L]] <- cm_join |>
    transmute(
      committee_id,
      official_name = nm,
      official_type = "alderman",
      committee_role = "personal_candidate_committee",
      ward = ald_2006$primary_ward[i],
      match_source = "isbe_candidate_link"
    )
}

auto_df <- bind_rows(auto_hits)

# Explicit verified committees for Mayors, Citywide officers, affiliated PACs, caucus PACs,
# and aldermen whose ISBE record uses a legal/nickname/office variant verified directly in ISBE.
manual_committees <- tribble(
  ~committee_id, ~official_name, ~official_type, ~committee_role, ~ward, ~match_source,
  # Chicago Mayors
  133L,   "Richard M. Daley",       "mayor", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  3212L,  "Richard M. Daley",       "mayor", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  22989L, "Rahm Emanuel",           "mayor", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  25960L, "Rahm Emanuel",           "mayor", "ie_superpac",                  NA_integer_, "manual_verified_isbe",
  34589L, "Lori Lightfoot",         "mayor", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  34198L, "Brandon Johnson",        "mayor", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  # Chicago Citywide officers (Clerk / Treasurer)
  32443L, "Anna Valencia",          "citywide_other", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  38788L, "Anna Valencia",          "citywide_other", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  31984L, "Melissa Conyears-Ervin", "citywide_other", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  34975L, "Melissa Conyears-Ervin", "citywide_other", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  26188L, "Kurt Summers",           "citywide_other", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  13909L, "Susana Mendoza",         "citywide_other", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  34953L, "Susana Mendoza",         "citywide_other", "personal_candidate_committee", NA_integer_, "manual_verified_isbe",
  # Ed Burke affiliated PAC (The Burnham Committee)
  16891L, "Ed Burke",               "alderman", "affiliated_pac", 14L, "manual_verified_isbe",
  # City Council Caucus PACs (kept strictly separate from individual aldermen!)
  37200L, "Chicago Aldermanic Black Caucus PAC",  "caucus_pac", "caucus_pac", NA_integer_, "manual_verified_isbe",
  34670L, "Chicago City Council Latino Caucus",   "caucus_pac", "caucus_pac", NA_integer_, "manual_verified_isbe",
  # Verified alderman committees with legal-name / prior-office / Ward-27 disambiguation
  6555L,  "Ray Suarez",               "alderman", "personal_candidate_committee", 31L, "manual_verified_isbe",
  26021L, "Carlos Ramirez-Rosa",      "alderman", "personal_candidate_committee", 35L, "manual_verified_isbe",
  34611L, "Rossana Rodriguez-Sanchez","alderman", "personal_candidate_committee", 33L, "manual_verified_isbe",
  39544L, "Rossana Rodriguez-Sanchez","alderman", "personal_candidate_committee", 33L, "manual_verified_isbe",
  37143L, "Anthony Quezada",          "alderman", "personal_candidate_committee", 35L, "manual_verified_isbe",
  38916L, "Lamont Robinson",          "alderman", "personal_candidate_committee", 4L,  "manual_verified_isbe",
  34073L, "Lamont Robinson",          "alderman", "personal_candidate_committee", 4L,  "manual_verified_isbe",
  38925L, "Desmon Yancy",             "alderman", "personal_candidate_committee", 5L,  "manual_verified_isbe",
  34345L, "Matt Martin",              "alderman", "personal_candidate_committee", 47L, "manual_verified_isbe",
  22356L, "John Rice",                "alderman", "personal_candidate_committee", 36L, "manual_verified_isbe",
  22919L, "Matthew O'Shea",           "alderman", "personal_candidate_committee", 19L, "manual_verified_isbe",
  4353L,  "Patrick O'Connor",         "alderman", "personal_candidate_committee", 40L, "manual_verified_isbe",
  20673L, "Mary O'Connor",            "alderman", "personal_candidate_committee", 41L, "manual_verified_isbe",
  38605L, "Leni Manaa-Hoppenworth",   "alderman", "personal_candidate_committee", 48L, "manual_verified_isbe",
  20107L, "Toni Foulkes",             "alderman", "personal_candidate_committee", 16L, "manual_verified_isbe",
  19830L, "Nicholas Sposato",         "alderman", "personal_candidate_committee", 38L, "manual_verified_isbe",
  25956L, "Byron Sigcho-Lopez",       "alderman", "personal_candidate_committee", 25L, "manual_verified_isbe",
  14516L, "Ted Thomas",               "alderman", "personal_candidate_committee", 15L, "manual_verified_isbe",
  17315L, "Ted Thomas",               "alderman", "personal_candidate_committee", 15L, "manual_verified_isbe",
  14475L, "Vi Daley",                 "alderman", "personal_candidate_committee", 43L, "manual_verified_isbe",
  10591L, "Walter Burnett, Jr.",      "alderman", "personal_candidate_committee", 27L, "manual_verified_isbe",
  40747L, "Walter Redmond Burnett",   "alderman", "personal_candidate_committee", 27L, "manual_verified_isbe",
  4289L,  "Burton Natarus",           "alderman", "personal_candidate_committee", 42L, "manual_verified_isbe",
  14153L, "Fredrenna Lyle",           "alderman", "personal_candidate_committee", 6L,  "manual_verified_isbe",
  26162L, "Milagros Santiago",        "alderman", "personal_candidate_committee", 31L, "manual_verified_isbe",
  20052L, "Sandi Jackson",            "alderman", "personal_candidate_committee", 7L,  "manual_verified_isbe",
  26168L, "Susan Sadlowski Garza",    "alderman", "personal_candidate_committee", 10L, "manual_verified_isbe",
  38596L, "Timmy Knudsen",            "alderman", "personal_candidate_committee", 43L, "manual_verified_isbe",
  # Sharon Denise Dixon & Shirley Coleman ran directly through their ward org committees (pre-2011)
  20103L, "Sharon Denise Dixon",      "alderman", "personal_candidate_committee", 24L, "manual_verified_isbe",
  6965L,  "Shirley Coleman",          "alderman", "personal_candidate_committee", 16L, "manual_verified_isbe"
) |>
  filter(committee_id %in% committees$committee_id)

# Combine manual (takes precedence on committee_id) + auto_df, excluding known bad/shared committee_ids if any.
bad_auto_ids <- c(
  # Multi-candidate PACs, caucus PACs, and ward-org/club committees excluded from personal_candidate_committee
  37200L, 34670L, 15805L, 39321L, 17360L, 18012L
)

core_df <- bind_rows(
  manual_committees |> mutate(prio = 1L),
  auto_df |> filter(!(committee_id %in% bad_auto_ids)) |> mutate(prio = 2L)
) |>
  arrange(committee_id, prio) |>
  distinct(committee_id, .keep_all = TRUE) |>
  select(-prio)

# Add Chicago Ward Party Organizations (Wards 1-50), kept strictly separate as committee_role = "ward_organization".
# Require city == "Chicago" (or Political Party type with Chicago/suburb treasurer explicitly linked to a ward alderman).
ordinal_words <- c(
  "first" = 1L, "second" = 2L, "third" = 3L, "fourth" = 4L, "fifth" = 5L,
  "sixth" = 6L, "seventh" = 7L, "eighth" = 8L, "ninth" = 9L, "tenth" = 10L,
  "eleventh" = 11L, "twelfth" = 12L, "thirteenth" = 13L, "fourteenth" = 14L, "fifteenth" = 15L,
  "sixteenth" = 16L, "seventeenth" = 17L, "eighteenth" = 18L, "nineteenth" = 19L, "twentieth" = 20L,
  "twenty[- ]first" = 21L, "twenty[- ]second" = 22L, "twenty[- ]third" = 23L, "twenty[- ]fourth" = 24L,
  "twenty[- ]fifth" = 25L, "twenty[- ]sixth" = 26L, "twenty[- ]seventh" = 27L, "twenty[- ]eighth" = 28L,
  "twenty[- ]ninth" = 29L, "thirtieth" = 30L, "thirty[- ]first" = 31L, "thirty[- ]second" = 32L,
  "thirty[- ]third" = 33L, "thirty[- ]fourth" = 34L, "thirty[- ]fifth" = 35L, "thirty[- ]sixth" = 36L,
  "thirty[- ]seventh" = 37L, "thirty[- ]eighth" = 38L, "thirty[- ]ninth" = 39L, "fortieth" = 40L,
  "forty[- ]first" = 41L, "forty[- ]second" = 42L, "forty[- ]third" = 43L, "forty[- ]fourth" = 44L,
  "forty[- ]fifth" = 45L, "forty[- ]sixth" = 46L, "forty[- ]seventh" = 47L, "forty[- ]eighth" = 48L,
  "forty[- ]ninth" = 49L, "fiftieth" = 50L
)

ward_orgs <- committees |>
  filter(!(committee_id %in% core_df$committee_id)) |>
  mutate(
    nm_low = tolower(coalesce(name, "")),
    city_low = tolower(trimws(coalesce(city, ""))),
    w_num = suppressWarnings(as.integer(str_match(
      nm_low,
      "(?:^|\\bthe\\s+|\\bnew\\s+|\\bof\\s+(?:the\\s+)?)([1-4]?[0-9]|50)(?:st|nd|rd|th)\\s+ward\\b"
    )[, 2])),
    is_party_org = grepl("democratic|democrats|dems|dem\\s+org|dem\\s+comm|republican|gop|independent.*(?:org|party|dem|pac)|ward\\s+(?:org|organization|civic\\s+org|regular|party|pac|committeem|committeep)", nm_low) &
      !grepl("\\b(?:for alderm|for alderp|for alderw|citizens to elect|friends of|comm to elect|committee to elect)\\b", nm_low)
  )

# Fill spelled-out ordinal wards (e.g. "Seventeenth Ward Democratic Organization")
for (pat in names(ordinal_words)) {
  hit <- is.na(ward_orgs$w_num) & grepl(paste0("\\b", pat, "\\s+ward\\b"), ward_orgs$nm_low, perl = TRUE)
  if (any(hit)) ward_orgs$w_num[hit] <- unname(ordinal_words[pat])
}

ward_orgs <- ward_orgs |>
  filter(
    !is.na(w_num), w_num >= 1L, w_num <= 50L,
    is_party_org,
    city_low == "chicago",
    !grepl("evanston|oak park|berwyn|cicero|calumet city|harvey|chicago heights|north chicago|rockford|aurora|joliet|peoria|springfield|decatur|elgin|waukegan|blue island|skokie|des plaines", nm_low)
  ) |>
  transmute(
    committee_id,
    official_name = sprintf("Ward %d Party Organization", w_num),
    official_type = "ward_organization",
    committee_role = "ward_organization",
    ward = w_num,
    match_source = "isbe_ward_org_name"
  )

# Combine with ISBE committee metadata + officer names (to audit ward orgs and catch surprises).
off_summary <- cmte_off |>
  inner_join(officers |> select(officer_id, first_name, last_name, title), by = "officer_id", relationship = "many-to-one") |>
  mutate(off_str = str_squish(paste(coalesce(first_name, ""), coalesce(last_name, ""), if_else(!is.na(title), paste0("(", title, ")"), "")))) |>
  group_by(committee_id) |>
  summarise(officers_list = paste(head(unique(off_str), 6L), collapse = "; "), .groups = "drop")

out <- bind_rows(core_df, ward_orgs) |>
  inner_join(
    committees |> select(committee_id, committee_name = name, type_of_committee, status, city, state, creation_date, status_date),
    by = "committee_id", relationship = "one-to-one"
  ) |>
  left_join(cmte_person_counts, by = "committee_id", relationship = "one-to-one") |>
  left_join(off_summary, by = "committee_id", relationship = "one-to-one") |>
  mutate(ward = as.integer(ward)) |>
  arrange(official_type, ward, official_name, committee_id)

stopifnot(!anyDuplicated(out$committee_id), !anyNA(out$committee_id))

# Audit report: check coverage of all 129 aldermen serving >= 2006
matched_alds <- unique(out$official_name[out$official_type == "alderman" & out$committee_role == "personal_candidate_committee"])
unmatched_alds <- setdiff(ald_2006$alderman, matched_alds)
cat(sprintf(
  "ISBE Chicago official committees: %d total (%d personal_candidate, %d affiliated_pac/ie, %d caucus_pac, %d ward_organization).\n",
  nrow(out),
  sum(out$committee_role == "personal_candidate_committee"),
  sum(out$committee_role %in% c("affiliated_pac", "ie_superpac")),
  sum(out$committee_role == "caucus_pac"),
  sum(out$committee_role == "ward_organization")
))
cat(sprintf("Aldermen (2006-2026) with >=1 personal candidate committee: %d / %d (missing: %d: %s)\n",
  length(intersect(ald_2006$alderman, matched_alds)), nrow(ald_2006),
  length(unmatched_alds), paste(sort(unmatched_alds), collapse = ", ")))

cat("\n--- FULL AUDIT OF PERSONAL / AFFILIATED / CAUCUS COMMITTEES ---\n")
audit_tbl <- out |> filter(committee_role != "ward_organization")
for (r in seq_len(nrow(audit_tbl))) {
  cat(sprintf("  [%5d] w=%2s | %-26s | %-14s | %-28s | %s (%s, %s)\n",
    audit_tbl$committee_id[r],
    ifelse(is.na(audit_tbl$ward[r]), "--", as.character(audit_tbl$ward[r])),
    substr(audit_tbl$official_name[r], 1L, 26L),
    audit_tbl$official_type[r],
    audit_tbl$committee_role[r],
    audit_tbl$committee_name[r],
    coalesce(audit_tbl$type_of_committee[r], "NA"),
    coalesce(audit_tbl$status[r], "?")
  ))
}

SaveData(out, "committee_id", "../output/isbe_chicago_official_committees.parquet", compression = "zstd")
