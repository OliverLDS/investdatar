.bea_national_keys <- c("series_code", "line_number", "date")

.bea_national_spec <- function(dataset_id) {
  switch(dataset_id,
    pce_price_detail = list(dataset = "NIUnderlyingDetail", table = "U20404", frequency = "M"),
    real_gdp_components = list(dataset = "NIPA", table = "T10106", frequency = "Q"),
    stop("Unknown BEA national dataset ID.", call. = FALSE))
}

.parse_bea_national <- function(data, dataset_id, spec, years) {
  dt <- data.table::as.data.table(data)
  fields <- c("TableName", "SeriesCode", "LineNumber", "LineDescription", "TimePeriod",
              "CL_UNIT", "UNIT_MULT", "DataValue")
  metric <- names(dt)[toupper(names(dt)) %in% c("METRICNAME", "METRIC_NAME")]
  if (!nrow(dt) || !all(fields %in% names(dt)) || !length(metric) ||
      !all(dt$TableName %in% spec$table)) {
    stop("Unexpected or empty BEA national response.", call. = FALSE)
  }
  raw_period <- as.character(dt$TimePeriod)
  pattern <- if (spec$frequency == "M") "^[0-9]{4}M(0?[1-9]|1[0-2])$" else "^[0-9]{4}Q[1-4]$"
  if (anyNA(raw_period) || !all(grepl(pattern, raw_period)) ||
      !all(substr(raw_period, 1L, 4L) %in% years)) {
    stop("BEA national response is outside the requested period scope.", call. = FALSE)
  }
  period <- if (spec$frequency == "M") {
    sprintf("%s-%02d", substr(raw_period, 1L, 4L), as.integer(sub("^[0-9]{4}M", "", raw_period)))
  } else sub("Q", "-Q", raw_period, fixed = TRUE)
  value <- .published_number(dt$DataValue, "BEA", missing = c("", "NA", "(NA)", "(D)", "(L)", "(NM)", "...", "-----"))
  out <- data.table::data.table(source = "bea", dataset_id = dataset_id, table_name = spec$table,
    frequency = spec$frequency, series_code = trimws(as.character(dt$SeriesCode)),
    line_number = trimws(as.character(dt$LineNumber)),
    label = dt$LineDescription, period = period, date = .sdmx_period_date(period),
    metric = dt[[metric[[1L]]]], unit = dt$CL_UNIT,
    unit_multiplier = .published_number(dt$UNIT_MULT, "BEA unit multiplier"),
    value = value, value_status = ifelse(is.na(value), as.character(dt$DataValue), NA_character_))
  .published_panel(out, .bea_national_keys, "BEA national data")
}

.bea_national_years <- function(years) {
  if (is.null(years)) {
    current <- as.integer(format(Sys.Date(), "%Y"))
    years <- seq.int(current - 5L, current)
  }
  years <- sort(unique(as.character(years)))
  if (!length(years) || length(years) > 15L || anyNA(years) || !all(grepl("^[0-9]{4}$", years))) {
    stop("Supply up to 15 four-digit BEA years.", call. = FALSE)
  }
  years
}

#' Retrieve BEA National Accounts Detail
#'
#' @param dataset_id `pce_price_detail` (monthly underlying price indexes,
#'   U20404) or `real_gdp_components` (quarterly chained dollars, T10106).
#' @param years Up to 15 four-digit years. Defaults to the current calendar
#'   year and the previous five; use explicit years for backfills.
#' @param config Optional BEA API configuration; otherwise use the normal
#'   BEA configuration or `BEA_API_KEY`.
#' @return A data.table retaining published series codes, units, and
#'   multipliers. A series code can appear on more than one table line.
#'   Values are not rescaled. Chained-dollar components are not generally
#'   additive.
#' @export
get_source_data_bea_national <- function(dataset_id, years = NULL, config = NULL) {
  spec <- .bea_national_spec(dataset_id)
  years <- .bea_national_years(years)
  config <- .get_api_config("bea", config = config)
  if (!nzchar(config$api_key %||% "")) stop("Set BEA_API_KEY or BEA.api_key.", call. = FALSE)
  response <- tryCatch(.http_get_json(config$url, query = list(
    UserID = config$api_key, method = "GetData", datasetname = spec$dataset,
    TableName = spec$table, Frequency = spec$frequency, Year = paste(years, collapse = ","),
    ResultFormat = "JSON"
  )), error = function(e) {
    status <- e$status_code %||% NA_integer_
    message <- if (is.na(status)) "BEA national request failed." else sprintf("BEA national request returned HTTP %s.", status)
    stop(structure(list(message = message, call = NULL, status_code = status), class = class(e)))
  })
  results <- response$BEAAPI$Results
  if (!is.null(response$BEAAPI$Error) || !is.null(results$Error)) {
    stop("BEA rejected the national data request. Check the key and selected years.", call. = FALSE)
  }
  .parse_bea_national(results$Data, dataset_id, spec, years)
}

#' Read or Synchronize Local BEA National Detail
#' @inheritParams get_source_data_bea_national
#' @param local_path Directory, defaulting to `BEANational.data_path`.
#' @return A data.table (or NULL) for a read, or a batch summary for sync.
#' @export
get_local_bea_national_data <- function(dataset_id, local_path = NULL) {
  .bea_national_spec(dataset_id)
  if (is.null(local_path)) local_path <- get_source_data_path("bea_national")
  .read_local_data_table(.research_cache_file(dataset_id, local_path), "date")
}

#' @rdname get_local_bea_national_data
#' @export
sync_local_bea_national_data <- function(dataset_id, years = NULL, config = NULL, local_path = NULL) {
  .bea_national_spec(dataset_id)
  years <- .bea_national_years(years)
  if (is.null(local_path)) local_path <- get_source_data_path("bea_national")
  .sync_published_panel("bea_national", dataset_id, local_path, .bea_national_keys,
    function() get_source_data_bea_national(dataset_id, years, config), params = list(years = years))
}
