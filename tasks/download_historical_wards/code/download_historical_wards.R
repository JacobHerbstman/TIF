# setwd("tasks/download_historical_wards/code")
# Downloads historical Chicago ward boundaries (1981, 1986, 1992, 1998) from the
# University of Chicago Library ArcGIS Feature Services (ppFhFO7kjyIF441C).
# Validates polygon geometries and asserts full 50-ward (1..50) coverage for each era.
source("../../setup_environment/code/packages.R")
source("../../shared/code/save_data.R")

base_url <- "https://services.arcgis.com/ppFhFO7kjyIF441C/arcgis/rest/services"

ward_sources <- tribble(
  ~slug,              ~map_year, ~service_name, ~ward_col,  ~description,
  "wards_1981_1986",  1981L,     "1981WardMap", "ward1981", "Chicago Wards 1981 (UChicago Library)",
  "wards_1986_1992",  1986L,     "ward1986",    "WARDNO",   "Chicago Wards 1986 (UChicago Library)",
  "wards_1992_1998",  1992L,     "ward1992",    "WARD_NO",  "Chicago Wards 1992 (UChicago Library)",
  "wards_1998_2003",  1998L,     "ward1998",    "WARD",     "Chicago Wards 1998 (UChicago Library)"
)

fetch_file <- function(url, dest) {
  httr2::request(url) |>
    httr2::req_retry(
      max_tries = 10,
      is_transient = function(resp) httr2::resp_status(resp) %in% c(429, 500, 502, 503, 504),
      backoff = function(attempt) 5 * attempt
    ) |>
    httr2::req_perform(path = dest)
}

records <- vector("list", nrow(ward_sources))
sf::sf_use_s2(FALSE)

for (i in seq_len(nrow(ward_sources))) {
  slug <- ward_sources$slug[i]
  svc <- ward_sources$service_name[i]
  wcol <- ward_sources$ward_col[i]
  url <- paste0(base_url, "/", svc, "/FeatureServer/0/query?where=1%3D1&outFields=*&outSR=4326&f=geojson")
  raw_tmp <- file.path("../temp", paste0(slug, "_raw.geojson"))
  clean_tmp <- file.path("../temp", paste0(slug, ".geojson"))
  outfile <- file.path("../output", paste0(slug, ".geojson"))

  fetch_file(url, raw_tmp)
  sf_raw <- sf::st_read(raw_tmp, quiet = TRUE)
  stopifnot(wcol %in% names(sf_raw))

  sf_clean <- sf_raw |>
    mutate(ward = suppressWarnings(as.integer(as.character(.data[[wcol]])))) |>
    filter(!is.na(ward), ward >= 1L, ward <= 50L) |>
    sf::st_transform(4326) |>
    sf::st_make_valid() |>
    group_by(ward) |>
    summarise(geometry = sf::st_union(geometry), .groups = "drop") |>
    sf::st_make_valid() |>
    mutate(map_year = ward_sources$map_year[i]) |>
    arrange(ward)

  geom_types <- unique(as.character(sf::st_geometry_type(sf_clean)))
  stopifnot(
    nrow(sf_clean) == 50L,
    setequal(sf_clean$ward, 1:50),
    all(geom_types %in% c("POLYGON", "MULTIPOLYGON"))
  )

  unlink(clean_tmp)
  sf::st_write(sf_clean, clean_tmp, driver = "GeoJSON", quiet = TRUE)
  stopifnot(file.rename(clean_tmp, outfile))
  unlink(raw_tmp)

  cat(sprintf("Downloaded & validated %s (%s): %d raw features -> 50 wards.\n",
    basename(outfile), svc, nrow(sf_raw)))

  records[[i]] <- tibble(
    slug = slug,
    map_year = ward_sources$map_year[i],
    service_name = svc,
    description = ward_sources$description[i],
    url = url,
    raw_features = nrow(sf_raw),
    validated_wards = nrow(sf_clean),
    bytes = as.numeric(file.size(outfile)),
    sha256 = paste0(openssl::sha256(file(outfile)), collapse = ""),
    retrieved_on = Sys.Date()
  )
}

manifest <- bind_rows(records)
SaveData(manifest, "slug", "../output/historical_ward_downloads.csv")
