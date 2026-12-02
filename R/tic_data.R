.tic_cslt_url <- "https://ticdata.treasury.gov/resource-center/data-chart-center/tic/Documents/cslt.zip"
.tic_default_series <- c("for_lt_treas_pos_41408", "for_lt_treas_net_41408",
                         "for_lt_treas_pos_42609", "for_lt_treas_net_42609")

#' Retrieve Treasury International Capital Long-Term Securities Data
#'
#' @param series_ids Treasury CSLT source IDs. The default selects mainland
#'   China and Japan holdings and net transactions in long-term U.S. Treasuries.
#' @param archive_path Optional existing official CSLT ZIP. When omitted,
#'   downloads the Treasury archive once.
#' @return A data.table with monthly observations and provider metadata.
#' @export
get_source_data_tic <- function(series_ids = .tic_default_series, archive_path = NULL) {
  stopifnot(is.character(series_ids), length(series_ids) > 0L, !anyNA(series_ids))
  if (is.null(archive_path)) {
    archive_path <- tempfile(fileext = ".zip")
    on.exit(unlink(archive_path), add = TRUE)
    response <- .http_request("GET", .tic_cslt_url, timeout_seconds = 90)
    writeBin(response$content, archive_path)
  }
  con <- unz(archive_path, "cslt.json", open = "rb")
  on.exit(close(con), add = TRUE, after = FALSE)
  payload <- jsonlite::fromJSON(con, simplifyVector = FALSE)
  .parse_tic_cslt(payload, series_ids)
}

.parse_tic_cslt <- function(payload, series_ids) {
  records <- payload$series
  ids <- vapply(records, function(x) x$source_id, character(1))
  selected <- match(unique(series_ids), ids)
  if (anyNA(selected) || anyDuplicated(ids)) stop("Unknown or duplicate TIC series ID.", call. = FALSE)
  rows <- lapply(records[selected], function(record) {
    obs <- record$observations
    dates <- as.Date(vapply(obs, function(x) x[[1L]], character(1)))
    raw_values <- vapply(obs, function(x) as.character(x[[2L]] %||% NA), character(1))
    values <- suppressWarnings(as.numeric(raw_values))
    if (!length(dates) || anyNA(dates) || anyDuplicated(dates) ||
        any(!is.finite(values) & !is.na(raw_values) & !raw_values %in% c(".", ""))) {
      stop("Invalid TIC observations for ", record$source_id, call. = FALSE)
    }
    data.table::data.table(
      source = "tic", series_id = record$source_id, date = dates, value = values,
      label = record$metadata$title, unit = record$metadata$units,
      geography = record$metadata$additional$geography$name,
      transmission_time = payload$transmissionDt
    )
  })
  out <- data.table::rbindlist(rows)
  data.table::setorderv(out, c("series_id", "date"))
  out
}

#' Read or Synchronize Local Treasury International Capital Data
#'
#' @inheritParams get_source_data_tic
#' @param local_path Storage directory. Defaults to `TIC.data_path`.
#' @return A data.table or NULL for a read, or a synchronization result.
#' @export
get_local_tic_data <- function(local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("tic")
  .read_local_data_table(file.path(local_path, "cslt.rds"), c("series_id", "date"))
}

#' @rdname get_local_tic_data
#' @export
sync_local_tic_data <- function(series_ids = .tic_default_series, local_path = NULL, archive_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("tic")
  dt <- get_source_data_tic(series_ids, archive_path)
  sync_local_data(dt, file.path(local_path, "cslt.rds"), key_cols = c("series_id", "date"))
}
