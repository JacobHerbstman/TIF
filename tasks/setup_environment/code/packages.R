# setwd("tasks/setup_environment/code")
# Recorded R package environment for the Chicago TIF Phase 1 pipeline.
# Running directly via setup_environment/code/Makefile installs missing CRAN packages and records versions;
# downstream tasks source this file only to attach the recorded packages.
cran_packages <- c(
  "arrow", "curl", "data.table", "DBI", "dplyr", "duckdb", "ggplot2", "glue",
  "httr2", "janitor", "jsonlite", "lubridate", "openssl", "purrr", "readr",
  "RSQLite", "sf", "stringr", "tibble", "tidyr", "units", "xml2", "zoo"
)

install_missing <- sys.nframe() == 0L
if (install_missing) {
  dir.create(Sys.getenv("R_LIBS_USER"), showWarnings = FALSE, recursive = TRUE)
}
.libPaths(c(Sys.getenv("R_LIBS_USER"), .libPaths()))

for (pkg in cran_packages) {
  if (!requireNamespace(pkg, quietly = TRUE)) {
    if (!install_missing) {
      stop(paste("Missing R package:", pkg, "-- run make in tasks/setup_environment/code."), call. = FALSE)
    }
    install.packages(pkg, repos = "https://cloud.r-project.org", dependencies = NA)
  }
  suppressPackageStartupMessages(library(pkg, character.only = TRUE))
}

if (install_missing) {
  versions <- vapply(cran_packages, function(pkg) {
    paste(pkg, packageVersion(pkg), sep = " : ")
  }, character(1))
  writeLines(c("Packages installed:", versions), "../output/R_packages.txt")
}
