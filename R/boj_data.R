.boj_period_date <- function(period, frequency) {
  valid <- switch(frequency,
    DAILY = "^[0-9]{8}$", MONTHLY = "^[0-9]{4}(0[1-9]|1[0-2])$",
    QUARTERLY = "^[0-9]{4}0[1-4]$", ANNUAL = "^[0-9]{4}$",
    stop("Unsupported BOJ frequency: ", frequency, call. = FALSE)
  )
  if (!all(grepl(valid, period))) stop("Invalid BOJ reporting period.", call. = FALSE)
  date <- switch(frequency,
    DAILY = as.Date(period, "%Y%m%d"),
    MONTHLY = as.Date(paste0(period, "01"), "%Y%m%d"),
    QUARTERLY = as.Date(sprintf("%s-%02d-01", substr(period, 1L, 4L),
                               3L * as.integer(substr(period, 5L, 6L)) - 2L)),
    ANNUAL = as.Date(paste0(period, "0101"), "%Y%m%d")
  )
  if (anyNA(date)) stop("Invalid BOJ observation date.", call. = FALSE)
  date
}

#' Retrieve One Bank of Japan Series
#'
#' @param database BOJ database identifier.
#' @param code Provider series code without the database prefix.
#' @param from,to Optional provider query bounds. Use YYYYMM for daily and
#'   monthly databases, YYYYQQ for quarterly databases, or YYYY for annual data.
#' @return A long data.table, or NULL for a successful empty response.
#' @export
get_source_data_boj <- function(database, code, from = NULL, to = NULL) {
  stopifnot(is.character(database), length(database) == 1L, !is.na(database),
            nzchar(database), is.character(code), length(code) == 1L, !is.na(code), nzchar(code))
  query <- list(format = "json", lang = "en", db = database, code = code,
                startDate = from, endDate = to)
  pages <- list()
  cursors <- character()
  repeat {
    res <- .http_get_json("https://www.stat-search.boj.or.jp/api/v1/getDataCode", query)
    if (!identical(as.character(res$STATUS), "200") || !"RESULTSET" %in% names(res)) {
      stop("BOJ API error: ", res$MESSAGE %||% "invalid response", call. = FALSE)
    }
    panel <- res$RESULTSET
    if (length(panel)) {
      fields <- c("SERIES_CODE", "FREQUENCY", "NAME_OF_TIME_SERIES", "UNIT", "VALUES")
      if (!is.data.frame(panel) || nrow(panel) != 1L || !all(fields %in% names(panel)) ||
          !all(c("SURVEY_DATES", "VALUES") %in% names(panel$VALUES)) ||
          !identical(panel$SERIES_CODE[[1L]], code)) {
        stop("Unexpected BOJ series in response.", call. = FALSE)
      }
      period <- as.character(panel$VALUES$SURVEY_DATES[[1L]])
      value <- panel$VALUES$VALUES[[1L]]
      if (length(period) != length(value)) stop("Misaligned BOJ dates and values.", call. = FALSE)
      if (length(period)) {
        frequency <- panel$FREQUENCY[[1L]]
        pages[[length(pages) + 1L]] <- data.table::data.table(
          source = "boj", database = database, code = code,
          label = panel$NAME_OF_TIME_SERIES[[1L]], unit = panel$UNIT[[1L]],
          frequency = frequency, period = period, date = .boj_period_date(period, frequency),
          value = as.numeric(value)
        )
      }
    }
    cursor <- as.character(res$NEXTPOSITION)
    if (!length(cursor) || identical(cursor, "")) break
    if (length(cursor) != 1L || is.na(cursor) || cursor %in% cursors) {
      stop("BOJ pagination cursor did not advance.", call. = FALSE)
    }
    cursors <- c(cursors, cursor)
    query$startPosition <- cursor
  }
  out <- data.table::rbindlist(pages)
  if (!nrow(out)) return(NULL)
  if (anyDuplicated(out$date)) stop("Duplicate BOJ observation dates.", call. = FALSE)
  data.table::setorderv(out, "date")
  out
}

#' Read or Synchronize Local Bank of Japan Data
#' @inheritParams get_source_data_boj
#' @param series_id Local registry identifier.
#' @param local_path Directory, defaulting to `BOJ.data_path`.
#' @return A data.table or NULL for a read, or a sync result.
#' @export
get_local_boj_data <- function(series_id, local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("boj")
  .read_local_data_table(.research_cache_file(series_id, local_path), "date")
}

#' @rdname get_local_boj_data
#' @export
sync_local_boj_data <- function(series_id, database, code, from = NULL, to = NULL,
                                 local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("boj")
  file <- .research_cache_file(series_id, local_path)
  rows <- get_source_data_boj(database, code, from, to)
  if (!is.null(rows)) {
    old <- .safe_read_rds(file)
    if (!is.null(old) && (!all(old$database == database) || !all(old$code == code))) {
      stop("BOJ cache belongs to a different provider series.", call. = FALSE)
    }
  }
  sync_local_data(rows, file, key_cols = "date")
}

#' Read or Synchronize the BOJ Registry
#' @inheritParams get_nyfed_registry
#' @inheritParams get_local_boj_data
#' @param registry BOJ series registry.
#' @return A registry or per-series summary data.table.
#' @export
get_boj_registry <- function(registry_path = NULL) {
  .get_research_registry("boj", registry_path, "series_id")
}

#' @rdname get_boj_registry
#' @export
sync_all_boj_registry_data <- function(registry = get_boj_registry(), local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("boj")
  .sync_research_registry("boj", registry, "series_id", local_path, function(row) {
    sync_local_boj_data(row$series_id, row$database, row$code,
                       from = row$start, local_path = local_path)
  })
}
