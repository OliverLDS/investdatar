.econvitals_spec <- function(dataset_id) {
  switch(dataset_id,
    gdp = list(file = "gdp-tracking-scored.csv", target = "quarter",
               issued = "scored_from", released = "release_date", key = "target_period",
               values = c("composite", "advance_estimate"), vintage = "BEA advance estimate"),
    pce = list(file = "pce-tracking.csv", target = "target_month", issued = "estimated_at",
               released = "bea_release_date", key = c("target_period", "stage"),
               values = c("core", "core_first_print"), vintage = "BEA first print"),
    cpi = list(file = "cpi-tracking.csv", target = "target_month", issued = "estimated_at",
               released = "bls_release_date", key = c("target_period", "record"),
               values = c("core", "core_first_print"), vintage = "BLS first print"),
    stop("Unknown Econvitals live history dataset.", call. = FALSE))
}

.econvitals_forecast_at <- function(issued, daily) {
  if (daily) {
    pattern <- "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
    value <- as.POSIXct(strptime(issued, "%Y-%m-%d", tz = "UTC"))
  } else {
    pattern <- "^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}(:[0-9]{2})?(Z|[-+][0-9]{2}:[0-9]{2})$"
    x <- sub("Z$", "+0000", sub("([-+][0-9]{2}):([0-9]{2})$", "\\1\\2", issued))
    x <- sub("^(.*T[0-9]{2}:[0-9]{2})([+-][0-9]{4})$", "\\1:00\\2", x)
    value <- as.POSIXct(strptime(x, "%Y-%m-%dT%H:%M:%S%z", tz = "UTC"))
  }
  if (anyNA(value) || any(!grepl(pattern, issued))) {
    stop("Invalid forecast timestamp in Econvitals history.", call. = FALSE)
  }
  value
}

.parse_econvitals_history <- function(rows, dataset_id, spec) {
  fields <- c(spec$target, spec$issued, spec$released, spec$values,
              if (dataset_id == "pce") "stage" else if (dataset_id == "cpi") "record")
  if (!nrow(rows) || !all(fields %in% names(rows))) {
    stop("Missing fields in Econvitals live forecast history.", call. = FALSE)
  }
  target <- as.character(rows[[spec$target]])
  origin <- as.character(rows[[spec$issued]])
  released <- as.character(rows[[spec$released]])
  is_gdp <- identical(dataset_id, "gdp")
  if (is_gdp) {
    if (anyNA(target) || !all(grepl("^Q[1-4] [0-9]{4}$", target))) stop("Invalid Econvitals GDP target.", call. = FALSE)
    target <- sub("^(Q[1-4]) ([0-9]{4})$", "\\2-\\1", target)
  } else if (anyNA(target) || !all(grepl("^[0-9]{4}-(0[1-9]|1[0-2])$", target))) {
    stop("Invalid Econvitals inflation target.", call. = FALSE)
  }
  date <- .sdmx_period_date(target)
  release_date <- as.Date(released, format = "%Y-%m-%d")
  forecast_at <- .econvitals_forecast_at(origin, is_gdp)
  if (anyNA(release_date) || !all(grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", released)) ||
      any(as.Date(substr(origin, 1L, 10L)) >= release_date) || any(date > release_date)) {
    stop("Invalid forecast and official release ordering in Econvitals history.", call. = FALSE)
  }
  for (field in spec$values) rows[[field]] <- .published_number(rows[[field]], "Econvitals")
  if (!any(is.finite(rows[[spec$values[[2L]]]]))) {
    stop("Econvitals history contains no released actuals.", call. = FALSE)
  }
  rows[["source"]] <- "econvitals"
  rows[["dataset_id"]] <- dataset_id
  rows[["record_type"]] <- "live"
  rows[["target_period"]] <- target
  rows[["date"]] <- date
  rows[["forecast_at"]] <- if (is_gdp) as.POSIXct(rep(NA_character_, length(origin)), tz = "UTC") else forecast_at
  rows[["forecast_date"]] <- as.Date(substr(origin, 1L, 10L))
  rows[["actual_release_date"]] <- release_date
  rows[["actual_vintage"]] <- spec$vintage
  .published_panel(rows, spec$key, "Econvitals live forecast history")
}

#' Retrieve Econvitals Published Forecast Track Records
#'
#' @param dataset_id Live scored archive: `gdp`, `pce`, or `cpi`.
#' @param csv_path Optional local copy of the corresponding published CSV.
#' @return A data.table with source observations, target period, forecast
#'   timing, and actual release date and vintage. Only live scored records are
#'   supported. For GDP, the scoring date is known but no exact timestamp is
#'   inferred. Inflation timestamps are normalized to UTC and their original
#'   offsets are retained in the source column.
#' @export
get_source_data_econvitals <- function(dataset_id, csv_path = NULL) {
  spec <- .econvitals_spec(dataset_id)
  if (is.null(csv_path)) {
    url <- paste0("https://raw.githubusercontent.com/econvitals/replication/main/history/", spec$file)
    text <- .http_response_text(.http_request("GET", url))
  } else {
    text <- paste(readLines(csv_path, warn = FALSE), collapse = "\n")
  }
  .parse_econvitals_history(.published_csv(text), dataset_id, spec)
}

#' Read or Synchronize Local Econvitals Forecast Track Records
#' @inheritParams get_source_data_econvitals
#' @param local_path Directory, defaulting to `Econvitals.data_path`.
#' @return A data.table (or NULL) for a read, or a batch summary for sync.
#' @export
get_local_econvitals_data <- function(dataset_id, local_path = NULL) {
  .econvitals_spec(dataset_id)
  if (is.null(local_path)) local_path <- get_source_data_path("econvitals")
  .read_local_data_table(.research_cache_file(dataset_id, local_path), "date")
}

#' @rdname get_local_econvitals_data
#' @export
sync_local_econvitals_data <- function(dataset_id, local_path = NULL, csv_path = NULL) {
  spec <- .econvitals_spec(dataset_id)
  if (is.null(local_path)) local_path <- get_source_data_path("econvitals")
  .sync_published_panel("econvitals", dataset_id, local_path, spec$key,
    function() get_source_data_econvitals(dataset_id, csv_path))
}
