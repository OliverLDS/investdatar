.alfred_file <- function(series_id, local_path) {
  stopifnot(is.character(series_id), length(series_id) == 1L, !is.na(series_id),
            grepl("^[A-Za-z0-9_-]+$", series_id))
  file.path(local_path, paste0(series_id, ".rds"))
}

#' Retrieve ALFRED Observation Vintages
#'
#' @param series_id FRED series ID.
#' @param config Optional FRED API configuration.
#' @param from,to Optional inclusive observation-date bounds.
#' @param page_size Maximum observations requested per page.
#' @return A data.table with date, value and inclusive real-time validity
#'   bounds, or NULL for a successful empty result.
#' @export
get_source_data_alfred <- function(series_id, config = NULL, from = NULL, to = NULL,
                                   page_size = 10000L) {
  .alfred_file(series_id, "")
  config <- .get_api_config("fred", config = config)
  if (!nzchar(config$api_key %||% "")) stop("Set FRED_API_KEY or FRED.api_key.", call. = FALSE)
  stopifnot(length(page_size) == 1L, is.finite(page_size), page_size >= 1L,
            page_size <= 100000L, page_size == as.integer(page_size))
  query <- c(.fred_api_query(series_id, config$api_key, "json"), list(
    realtime_start = "1776-07-04", realtime_end = "9999-12-31", output_type = 1L,
    observation_start = if (!is.null(from)) as.character(as.Date(from)),
    observation_end = if (!is.null(to)) as.character(as.Date(to)),
    limit = as.integer(page_size), offset = 0L
  ))
  pages <- list()
  total <- NULL
  repeat {
    response <- .fetch_fred_json(paste0(sub("/+$", "", config$url), "/observations"), query = query)
    count <- response$count
    rows <- response$observations
    if (length(count) != 1L || !is.numeric(count) || !is.finite(count) ||
        count < 0L || (!is.null(total) && count != total) ||
        !("observations" %in% names(response))) {
      stop("ALFRED observation count is missing or changed during pagination.", call. = FALSE)
    }
    total <- count
    if (total == 0L && length(rows) == 0L) return(NULL)
    fields <- c("date", "realtime_start", "realtime_end", "value")
    if (!is.data.frame(rows) || nrow(rows) == 0L || !all(fields %in% names(rows))) {
      stop("Incomplete ALFRED observations page.", call. = FALSE)
    }
    pages[[length(pages) + 1L]] <- rows
    query$offset <- query$offset + nrow(rows)
    if (query$offset >= total) break
  }
  dt <- data.table::rbindlist(pages)
  for (col in c("date", "realtime_start", "realtime_end")) dt[[col]] <- as.Date(dt[[col]])
  values <- dt$value
  dt[["value"]] <- suppressWarnings(as.numeric(values))
  if (nrow(dt) != total || anyNA(dt$date) || anyNA(dt$realtime_start) ||
      anyNA(dt$realtime_end) || any(dt$realtime_start > dt$realtime_end) ||
      any(!is.finite(dt$value) & !is.na(values) & values != ".") ||
      anyDuplicated(dt, by = c("date", "realtime_start"))) {
    stop("Invalid ALFRED vintage records.", call. = FALSE)
  }
  dt[["series_id"]] <- series_id
  dt[["source"]] <- "alfred"
  data.table::setorderv(dt, c("date", "realtime_start"))
  dt
}

#' Read or Synchronize Local ALFRED Vintages
#'
#' @inheritParams get_source_data_alfred
#' @param local_path Storage directory. Defaults to `ALFRED.data_path`.
#' @param as_of Optional date. Return only values whose inclusive real-time
#'   interval contains that date.
#' @return A data.table or NULL for a read, or a synchronization result.
#' @export
get_local_alfred_data <- function(series_id, local_path = NULL, as_of = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("alfred")
  dt <- .read_local_data_table(.alfred_file(series_id, local_path), c("date", "realtime_start"))
  if (is.null(dt) || is.null(as_of)) return(dt)
  as_of <- as.Date(as_of)
  stopifnot(length(as_of) == 1L, !is.na(as_of))
  dt[dt$realtime_start <= as_of & dt$realtime_end >= as_of]
}

#' @rdname get_local_alfred_data
#' @export
sync_local_alfred_data <- function(series_id, config = NULL, local_path = NULL, page_size = 10000L) {
  if (is.null(local_path)) local_path <- get_source_data_path("alfred")
  path <- .alfred_file(series_id, local_path)
  dt <- get_source_data_alfred(series_id, config = config, page_size = page_size)
  sync_local_data(dt, path, key_cols = c("date", "realtime_start"),
                  order_cols = c("date", "realtime_start"))
}

#' Read or Synchronize the ALFRED Registry
#'
#' @inheritParams get_nyfed_registry
#' @inheritParams get_local_alfred_data
#' @param registry ALFRED series registry.
#' @return A registry or per-series batch summary data.table.
#' @export
get_alfred_registry <- function(registry_path = NULL) {
  .get_research_registry("alfred", registry_path, "series_id")
}

#' @rdname get_alfred_registry
#' @export
sync_all_alfred_registry_data <- function(registry = get_alfred_registry(), config = NULL,
                                         local_path = NULL, page_size = 10000L) {
  if (is.null(local_path)) local_path <- get_source_data_path("alfred")
  .sync_research_registry("alfred", registry, "series_id", local_path, function(row) {
    sync_local_alfred_data(row$series_id, config = config, local_path = local_path, page_size = page_size)
  })
}
