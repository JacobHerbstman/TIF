# setwd("tasks/download_elms_eds/code")
# Downloads two sets of supplemental Economic Disclosure Statement (EDS) PDFs for all post-2010
# private TIF Redevelopment Agreement ordinances (spending_channel == "private_rda"):
#   1. All standalone EDS PDF attachments (2023-2026 Clerk uploads like "O2023-0002867 EDS.pdf").
#   2. Original introduced O*.pdf ordinance files for Substitute Ordinances (SO*) whose final
#      substitute PDF frequently omits the EDS packet already filed at introduction.
# Verified PDFs are stored under ../output/elms_eds_pdfs/ and logged in ../output/elms_eds_pdf_manifest.csv.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

eds_dir <- "../output/elms_eds_pdfs"
dir.create(eds_dir, recursive = TRUE, showWarnings = FALSE)

matters_df <- arrow::read_parquet("../input/elms_tif_matters.parquet") |>
  filter(type == "Ordinance", spending_channel == "private_rda") |>
  select(matter_id, record_number, original_record_number, file_year, is_substitute)

primary_manifest <- read_csv("../input/elms_tif_pdf_manifest.csv", show_col_types = FALSE) |>
  select(matter_id, primary_url = url, primary_file = file_name)

rda_mids <- matters_df$matter_id
raw_lines <- readLines("../input/elms_tif_details.jsonl", warn = FALSE)
details <- lapply(raw_lines, jsonlite::fromJSON, simplifyVector = FALSE)
rda_details <- Filter(function(m) (m$matterId %||% "") %in% rda_mids, details)

collect_files <- function(m) {
  mid <- m$matterId
  rec <- m$recordNumber %||% NA_character_
  orig_rec <- m$originalRecordNumber %||% NA_character_
  base_rec <- sub("^S", "", coalesce(orig_rec, rec))

  atts <- m$attachments %||% list()
  legs <- m$legislationFiles %||% list()

  att_rows <- if (length(atts) > 0L) {
    bind_rows(lapply(seq_along(atts), function(k) {
      a <- atts[[k]]
      tibble(
        matter_id = mid, record_number = rec, base_rec = base_rec,
        source_array = "attachments",
        attachment_type = a$attachmentType %||% NA_character_,
        file_name = a$fileName %||% NA_character_,
        url = a$path %||% NA_character_
      )
    }))
  } else {
    NULL
  }

  leg_rows <- if (length(legs) > 0L) {
    bind_rows(lapply(seq_along(legs), function(k) {
      a <- legs[[k]]
      tibble(
        matter_id = mid, record_number = rec, base_rec = base_rec,
        source_array = "legislationFiles",
        attachment_type = a$legislationFileType %||% "LegislationFile",
        file_name = a$fileName %||% NA_character_,
        url = a$path %||% NA_character_
      )
    }))
  } else {
    NULL
  }

  bind_rows(att_rows, leg_rows)
}

all_files <- bind_rows(lapply(rda_details, collect_files)) |>
  left_join(matters_df, by = c("matter_id", "record_number"), relationship = "many-to-one") |>
  left_join(primary_manifest, by = "matter_id", relationship = "many-to-one") |>
  filter(!is.na(url), tolower(tools::file_ext(url)) == "pdf", is.na(primary_url) | url != primary_url) |>
  mutate(
    fn_l = tolower(coalesce(file_name, "")),
    is_sep_eds = grepl("\\beds\\b|economic.?disclosure|disclosure.?statement", fn_l),
    # For Substitute Ordinances (SO*), also pull the original introduced O*.pdf if not already the primary PDF
    is_orig_intro_for_sub = is_substitute &
      !is_sep_eds &
      !grepl("now\\s+substituted.*exhibit|tracking|transmittal|letter|rule\\s*14|map|plat", fn_l) &
      (
        tolower(coalesce(file_name, "")) == tolower(paste0(base_rec, ".pdf")) |
        grepl("^original\\s+ordinance", fn_l) |
        (source_array == "legislationFiles" & str_detect(fn_l, paste0("^", tolower(base_rec), "(_v1)?\\.pdf$")))
      ),
    pdf_role = case_when(
      is_sep_eds ~ "separate_eds_pdf",
      is_orig_intro_for_sub ~ "original_intro_for_substitute",
      TRUE ~ NA_character_
    )
  ) |>
  filter(!is.na(pdf_role)) |>
  distinct(matter_id, url, .keep_all = TRUE) |>
  mutate(
    safe_rec = gsub("[^A-Za-z0-9._-]+", "_", coalesce(record_number, matter_id)),
    storage_id = tools::file_path_sans_ext(basename(url)),
    role_tag = if_else(pdf_role == "separate_eds_pdf", "EDS", "ORIG"),
    local_file = file.path(eds_dir, paste0(safe_rec, "_", role_tag, "_", storage_id, ".pdf"))
  ) |>
  arrange(file_year, record_number, pdf_role, storage_id)

cat(sprintf(
  "Selected %d supplemental EDS/original PDFs across %d RDA matters (%d separate_eds_pdf, %d original_intro_for_substitute).\n",
  nrow(all_files), n_distinct(all_files$matter_id),
  sum(all_files$pdf_role == "separate_eds_pdf"),
  sum(all_files$pdf_role == "original_intro_for_substitute")
))

pdf_sig <- charToRaw("%PDF")
pending <- which(!file.exists(all_files$local_file))
cat(sprintf("Already present: %d; downloading: %d.\n", nrow(all_files) - length(pending), length(pending)))

missing_urls <- character()
empty_urls <- character()
invalid_urls <- character()

for (batch in split(pending, ceiling(seq_along(pending) / 40))) {
  received <- file.path("../temp", basename(all_files$local_file[batch]))
  requests <- lapply(all_files$url[batch], function(url) {
    httr2::request(url) |>
      httr2::req_retry(
        max_tries = 10,
        is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
        backoff = function(attempt) 15 * attempt
      )
  })
  responses <- httr2::req_perform_parallel(
    requests, paths = received, max_active = 8, on_error = "continue", progress = FALSE
  )
  for (j in seq_along(batch)) {
    i <- batch[j]
    if (inherits(responses[[j]], "httr2_http_404")) {
      missing_urls <- c(missing_urls, all_files$url[i])
      unlink(received[j])
    } else if (inherits(responses[[j]], "error")) {
      stop(sprintf("Failed to download EDS PDF %s: %s", all_files$url[i], conditionMessage(responses[[j]])))
    } else if (!file.exists(received[j]) || file.size(received[j]) == 0L) {
      empty_urls <- c(empty_urls, all_files$url[i])
      unlink(received[j])
    } else {
      head_bytes <- readBin(received[j], what = "raw", n = 4L)
      if (!identical(head_bytes, pdf_sig)) {
        invalid_urls <- c(invalid_urls, all_files$url[i])
        unlink(received[j])
      } else {
        stopifnot(file.rename(received[j], all_files$local_file[i]))
      }
    }
  }
}

manifest <- all_files |>
  mutate(
    source_status = case_when(
      file.exists(local_file) ~ "downloaded",
      url %in% missing_urls ~ "http_404",
      url %in% empty_urls ~ "empty_response",
      url %in% invalid_urls ~ "invalid_pdf",
      TRUE ~ "missing"
    ),
    bytes = if_else(source_status == "downloaded", as.numeric(file.size(local_file)), NA_real_),
    sha256 = vapply(seq_len(n()), function(k) {
      if (source_status[k] == "downloaded") paste0(openssl::sha256(file(local_file[k])), collapse = "") else NA_character_
    }, character(1)),
    local_file = if_else(source_status == "downloaded", local_file, NA_character_),
    retrieved_on = Sys.Date()
  ) |>
  select(
    matter_id, record_number, file_year, pdf_role, storage_id,
    attachment_type, file_name, url, source_status, local_file, bytes, sha256, retrieved_on
  )

cat(sprintf(
  "Downloaded %d / %d supplemental EDS/original PDFs (%d failed).\n",
  sum(manifest$source_status == "downloaded"), nrow(manifest), sum(manifest$source_status != "downloaded")
))
stopifnot(all(manifest$source_status == "downloaded"))

SaveData(manifest, c("matter_id", "pdf_role", "storage_id"), "../output/elms_eds_pdf_manifest.csv")
