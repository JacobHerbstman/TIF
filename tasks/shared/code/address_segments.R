# Street segments of Chicago addresses, for matching projects and rezoning filings at the same site.
# Requires normalize_address (normalize_chicago_address.R).
segment_street_types <- "AVE|AV|ST|RD|BLVD|DR|PL|CT|PKWY|PKY|TER|HWY|LN|WAY|SQ|CIR|BROADWAY"
printed_address <- function(address) str_replace_all(address, c("(?<=[0-9])\\s*-\\s*\\.?(?=[0-9])" = "-",
  "(?<=[0-9])[^A-Za-z0-9\\s,;/&-]+" = "", "(?i)(?<=[0-9])(?:st|nd|rd|th)\\b" = ""))
address_segments <- function(id, address) {
  tibble(id, address) |>
    filter(!is.na(address)) |>
    mutate(address = normalize_address(address) |>
      str_remove(" - .*$") |>
      str_replace_all("\\b(?:DR )?(?:MARTIN L(?:UTHER)?|M L) KING(?: JR)?\\b", "KING") |>
      str_replace_all("\\bFULTON MARKET\\b", "FULTON ST") |>
      str_replace_all(paste0("\\b(", segment_street_types, ") (?=[0-9])"), "\\1; ") |>
      str_replace_all("(?<=[A-Z])(?<!\\bAND)(?<!\\bAMD) (?=[0-9]+(?:-[0-9]+)? [NSEW] [A-Z])", "; ")) |>
    mutate(segment = strsplit(address, "\\s*(?:;|/| AND | AMD )\\s*")) |>
    tidyr::unnest_longer(segment) |>
    mutate(numbers = str_extract(segment, "^(?:[0-9]+(?:\\s*-\\s*[0-9]+)?(?:\\s+|$))++"),
      street_part = na_if(str_trim(substr(segment, nchar(coalesce(numbers, "")) + 1, nchar(segment))), "")) |>
    group_by(id) |>
    tidyr::fill(street_part, .direction = "up") |>
    ungroup() |>
    mutate(numbers = if_else(is.na(street_part), NA_character_, numbers),
      numbers = str_extract_all(coalesce(numbers, ""), "[0-9]+(?:\\s*-\\s*[0-9]+)?")) |>
    tidyr::unnest_longer(numbers, keep_empty = TRUE) |>
    mutate(segment = if_else(is.na(numbers), segment, paste(numbers, street_part))) |>
    mutate(parts = str_match(segment, paste0("^0*([0-9]+)(?:\\s*-\\s*([0-9]+))?\\s+(?:([NSEW])\\s+)?(.+?)",
      "(?:\\s+(", segment_street_types, "))?$"))) |>
    transmute(id, low = as.integer(parts[, 2]), high_written = parts[, 3], direction = parts[, 4],
      street = parts[, 5], type = recode(parts[, 6], AV = "AVE", PKY = "PKWY")) |>
    distinct(id, low, high_written, direction, street, .keep_all = TRUE) |>
    filter(!is.na(low), !is.na(street)) |>
    mutate(high_written = coalesce(high_written, as.character(low)),
      high = as.integer(if_else(nchar(high_written) < nchar(low),
        paste0(substr(low, 1, nchar(low) - nchar(high_written)), high_written), high_written)),
      low_number = pmin(low, high), high = pmax(low, high), low = low_number,
      side = case_when(low %% 2 != high %% 2 ~ "both", low %% 2 == 1 ~ "odd", TRUE ~ "even")) |>
    select(id, low, high, direction, street, side, type)
}

overlapping_segments <- function(left_segments, right_segments, same_type = FALSE) {
  left_segments <- mutate(left_segments, type = if (same_type) type else NA_character_)
  right_segments <- mutate(right_segments, type = if (same_type) type else NA_character_)
  left_segments |>
    mutate(street_key = str_remove_all(street, " ")) |>
    inner_join(right_segments |> rename(right_id = id, right_low = low, right_high = high,
      right_direction = direction, right_side = side, right_type = type) |>
      mutate(street_key = str_remove_all(street, " ")) |>
      select(-street) |> tidyr::nest(right = -street_key), by = "street_key", relationship = "many-to-one") |>
    tidyr::unnest(right) |>
    filter(low <= right_high, right_low <= high,
      is.na(direction) | is.na(right_direction) | direction == right_direction,
      side == "both" | right_side == "both" | side == right_side,
      is.na(type) | is.na(right_type) | type == right_type) |>
    distinct(id, right_id)
}
