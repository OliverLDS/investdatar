.ofr_file <- function(mnemonic, monitor, local_path) {
  stopifnot(is.character(mnemonic), length(mnemonic) == 1L, !is.na(mnemonic),
            grepl("^[A-Za-z0-9_-]+$", mnemonic))
  file.path(local_path, sprintf("%s__%s.rds", monitor, toupper(mnemonic)))
}

#' Retrieve an Office of Financial Research Series
#'
#' @param mnemonic Provider series mnemonic.
#' @param monitor `"stfm"` for short-term funding or `"hfm"` for hedge funds.
#' @param from,to Optional inclusive observation-date bounds.
#' @return A data.table with dates and values, or NULL for a successful empty response.
#' @export
get_source_data_ofr <- function(mnemonic, monitor = c("stfm", "hfm"), from = NULL, to = NULL) {
  monitor <- match.arg(monitor)
  .ofr_file(mnemonic, monitor, "")
  base <- if (monitor == "hfm") "hf/v1" else "v1"
  payload <- .http_get_json(paste0("https://data.financialresearch.gov/", base, "/series/timeseries"),
    query = list(mnemonic = mnemonic,
                 start_date = if (!is.null(from)) as.character(as.Date(from)),
                 end_date = if (!is.null(to)) as.character(as.Date(to))))
  if (is.list(payload) && length(payload) == 0L) return(NULL)
  if (is.matrix(payload) && ncol(payload) == 2L) {
    dates <- payload[, 1L]
    values <- payload[, 2L]
  } else if (is.list(payload) && is.null(names(payload)) && all(lengths(payload) == 2L)) {
    dates <- vapply(payload, function(row) as.character(row[[1L]]), character(1))
    values <- vapply(payload, function(row) as.character(row[[2L]] %||% NA), character(1))
  } else {
    stop("Unexpected OFR response for ", mnemonic, call. = FALSE)
  }
  dates <- as.Date(dates)
  numeric_values <- suppressWarnings(as.numeric(values))
  if (anyNA(dates) || anyDuplicated(dates) ||
      any(!is.finite(numeric_values) & !is.na(values))) {
    stop("Invalid OFR series observations for ", mnemonic, call. = FALSE)
  }
  dt <- data.table::data.table(source = "ofr", monitor = monitor, mnemonic = toupper(mnemonic),
                               date = dates, value = numeric_values)
  data.table::setorderv(dt, "date")
  dt
}

#' Read or Synchronize Local OFR Data
#'
#' @inheritParams get_source_data_ofr
#' @param local_path Storage directory. Defaults to `OFR.data_path`.
#' @return A data.table or NULL for a read, or a sync result.
#' @export
get_local_ofr_data <- function(mnemonic, monitor = c("stfm", "hfm"), local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("ofr")
  .read_local_data_table(.ofr_file(mnemonic, match.arg(monitor), local_path), sort_cols = "date")
}

#' @rdname get_local_ofr_data
#' @export
sync_local_ofr_data <- function(mnemonic, monitor = c("stfm", "hfm"), from = NULL, to = NULL,
                                local_path = NULL) {
  monitor <- match.arg(monitor)
  if (is.null(local_path)) local_path <- get_source_data_path("ofr")
  path <- .ofr_file(mnemonic, monitor, local_path)
  dt <- get_source_data_ofr(mnemonic, monitor, from, to)
  sync_local_data(dt, path, key_cols = "date")
}

#' Read or Synchronize the OFR Registry
#'
#' @inheritParams get_nyfed_registry
#' @inheritParams get_local_ofr_data
#' @param registry OFR mnemonic and monitor registry.
#' @return A registry or per-series batch summary data.table.
#' @export
get_ofr_registry <- function(registry_path = NULL) {
  .get_research_registry("ofr", registry_path, "mnemonic")
}

#' @rdname get_ofr_registry
#' @export
sync_all_ofr_registry_data <- function(registry = get_ofr_registry(), local_path = NULL,
                                      from = NULL, to = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("ofr")
  stopifnot("monitor" %in% names(registry))
  .sync_research_registry("ofr", registry, "mnemonic", local_path, function(row) {
    sync_local_ofr_data(row$mnemonic, row$monitor, from, to, local_path)
  }, params = list(from = from, to = to))
}
