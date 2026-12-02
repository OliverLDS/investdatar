.census_trade_month <- function(value) {
  stopifnot(is.character(value), length(value) == 1L, !is.na(value),
            grepl("^[0-9]{4}-(0[1-9]|1[0-2])$", value))
  as.Date(paste0(value, "-01"))
}

.census_trade_request <- function(url, query) {
  res <- tryCatch(.http_request("GET", url, query = query), error = function(e) {
    # Census keys are query parameters. Keep request URLs and bodies out of run logs.
    status <- e$status_code %||% NA_integer_
    message <- if (is.na(status)) "Census trade request failed." else sprintf("Census trade returned HTTP %s.", status)
    stop(structure(list(message = message, call = NULL, status_code = status), class = class(e)))
  })
  if (res$status_code == 204L) return(NULL)
  endpoint <- sub("[?#].*$", "", res$url %||% "")
  if (identical(endpoint, "https://api.census.gov/data/invalid_key.html")) {
    stop(structure(
      list(message = "Census rejected the API key. Verify that the configured key is active.", call = NULL),
      class = c("investdatar_census_key_error", "error", "condition")
    ))
  }
  result <- tryCatch(jsonlite::fromJSON(.http_response_text(res)), error = function(e) NULL)
  if (!is.matrix(result) || nrow(result) == 0L) {
    stop("Census trade returned an invalid table. Check the API key and request.", call. = FALSE)
  }
  result
}

#' Retrieve Monthly U.S. Census International Goods Trade
#' @param direction `"imports"` or `"exports"`.
#' @param country_code Four-character Census Schedule C partner code.
#' @param commodity_code Harmonized System product code of 2, 4, 6, or 10 digits.
#' @param from,to Inclusive month bounds in YYYY-MM format.
#' @param config Optional Census configuration containing the API key.
#' @return A data.table of nominal monthly U.S. dollar trade values, or NULL
#'   for an empty response. Imports are general imports. Exports are total exports.
#' @export
get_source_data_census_trade <- function(direction = c("imports", "exports"),
                                          country_code, commodity_code, from,
                                          to = format(Sys.Date(), "%Y-%m"), config = NULL) {
  direction <- match.arg(direction)
  stopifnot(is.character(country_code), length(country_code) == 1L, !is.na(country_code),
            grepl("^[0-9]{4}$", country_code), is.character(commodity_code),
            length(commodity_code) == 1L, !is.na(commodity_code),
            grepl("^([0-9]{2}|[0-9]{4}|[0-9]{6}|[0-9]{10})$", commodity_code))
  earliest <- .census_trade_month(from)
  latest <- .census_trade_month(to)
  stopifnot(earliest <= latest)
  config <- .get_api_config("census", config)
  if (!nzchar(config$api_key %||% "")) stop("Set CENSUS_API_KEY or Census.api_key.", call. = FALSE)
  url <- paste0("https://api.census.gov/data/timeseries/intltrade/", direction, "/hs")
  commodity_field <- if (direction == "imports") "I_COMMODITY" else "E_COMMODITY"
  value_field <- if (direction == "imports") "GEN_VAL_MO" else "ALL_VAL_MO"
  pages <- lapply(seq.int(as.integer(substr(from, 1L, 4L)), as.integer(substr(to, 1L, 4L))), function(year) {
    lo <- max(from, sprintf("%04d-01", year))
    hi <- min(to, sprintf("%04d-12", year))
    time <- if (identical(lo, hi)) lo else paste("from", lo, "to", hi)
    # Census echoes the predicate columns, so requesting them in get duplicates them.
    query <- list(get = value_field, time = time, CTY_CODE = country_code, key = config$api_key)
    query[[commodity_field]] <- commodity_code
    raw <- .census_trade_request(url, query)
    if (is.null(raw)) return(NULL)
    if (!all(c("CTY_CODE", commodity_field, value_field, "time") %in% raw[1L, ]) ||
        anyDuplicated(raw[1L, ])) {
      stop("Census trade response is missing fields or has duplicate columns.", call. = FALSE)
    }
    dt <- .census_response_table(raw)
    if (!nrow(dt)) return(NULL)
    dates <- .census_period_date(dt$time)
    values <- suppressWarnings(as.numeric(dt[[value_field]]))
    if (!all(dt$CTY_CODE %in% country_code) ||
        !all(dt[[commodity_field]] %in% commodity_code) ||
        anyNA(dates) || any(dt$time < lo | dt$time > hi) ||
        any(!is.finite(values) & !is.na(dt[[value_field]]))) {
      stop("Invalid Census trade data or response outside the requested scope.", call. = FALSE)
    }
    data.table::data.table(
      source = "census_trade", direction = direction, country_code = country_code,
      commodity_code = commodity_code, period = dt$time, date = dates,
      value = values, unit = "USD", measure = value_field
    )
  })
  out <- data.table::rbindlist(pages)
  if (!nrow(out)) return(NULL)
  if (anyDuplicated(out$date)) stop("Duplicate Census trade observation months.", call. = FALSE)
  data.table::setorderv(out, "date")
  out
}

#' Read or Synchronize Local Census Trade Data
#' @inheritParams get_source_data_census_trade
#' @param series_id Local registry identifier.
#' @param local_path Directory, defaulting to `CensusTrade.data_path`.
#' @return A data.table or NULL for a read, or a sync result.
#' @export
get_local_census_trade_data <- function(series_id, local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("census_trade")
  .read_local_data_table(.research_cache_file(series_id, local_path), "date")
}

#' @rdname get_local_census_trade_data
#' @export
sync_local_census_trade_data <- function(series_id, direction, country_code, commodity_code, from,
                                         to = format(Sys.Date(), "%Y-%m"), config = NULL, local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("census_trade")
  file <- .research_cache_file(series_id, local_path)
  old <- .safe_read_rds(file)
  if (!is.null(old) && (!all(old$direction %in% direction) ||
      !all(old$country_code %in% country_code) || !all(old$commodity_code %in% commodity_code))) {
    stop("Census trade cache belongs to a different query scope.", call. = FALSE)
  }
  rows <- get_source_data_census_trade(direction, country_code, commodity_code, from, to, config)
  sync_local_data(rows, file, key_cols = "date")
}

#' Read or Synchronize the Census Trade Registry
#' @inheritParams get_nyfed_registry
#' @inheritParams get_local_census_trade_data
#' @param registry Census trade series registry.
#' @param to Inclusive final month in YYYY-MM format.
#' @return A registry or per-series summary data.table.
#' @export
get_census_trade_registry <- function(registry_path = NULL) {
  .get_research_registry("census_trade", registry_path, "series_id")
}

#' @rdname get_census_trade_registry
#' @export
sync_all_census_trade_registry_data <- function(registry = get_census_trade_registry(),
                                                to = format(Sys.Date(), "%Y-%m"), config = NULL,
                                                local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("census_trade")
  .sync_research_registry("census_trade", registry, "series_id", local_path, function(row) {
    sync_local_census_trade_data(row$series_id, row$direction, row$country_code,
                                 row$commodity_code, row$start, to, config, local_path)
  })
}
