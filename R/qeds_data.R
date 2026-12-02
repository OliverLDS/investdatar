.qeds_scope <- function(source_id, country, indicator) {
  source_id <- as.character(source_id)
  stopifnot(length(source_id) == 1L, source_id %in% c("22", "23"),
            is.character(country), length(country) == 1L, !is.na(country),
            grepl("^[A-Z]{3}$", country), is.character(indicator),
            length(indicator) == 1L, !is.na(indicator), grepl("^[A-Z0-9.]+$", indicator))
  source_id
}

#' Retrieve World Bank Quarterly External Debt Statistics
#' @param source_id World Bank source 22 (SDDS) or 23 (GDDS).
#' @param country Three-letter World Bank economy code.
#' @param indicator Source-specific QEDS indicator code.
#' @param from,to Optional inclusive quarter bounds in YYYY-Qn format.
#' @param page_size Results per request, from 1 to 1000.
#' @return Quarterly data.table retaining provider indicator and source ID,
#'   or NULL for an empty response.
#' @export
get_source_data_qeds <- function(source_id, country, indicator, from = NULL, to = NULL,
                                  page_size = 100L) {
  source_id <- .qeds_scope(source_id, country, indicator)
  stopifnot(length(page_size) == 1L, is.finite(page_size), page_size %in% seq_len(1000L))
  bound <- function(x, default) {
    if (is.null(x)) return(default)
    stopifnot(length(x) == 1L, !is.na(x), grepl("^[0-9]{4}-Q[1-4]$", x))
    x
  }
  lo <- bound(from, "0000-Q1")
  hi <- bound(to, "9999-Q4")
  stopifnot(lo <= hi)
  url <- sprintf("https://api.worldbank.org/v2/country/%s/indicator/%s", country, indicator)
  query <- list(source = source_id, format = "json", per_page = page_size, page = 1L)
  pages <- list()
  expected_total <- NULL
  repeat {
    res <- .http_get_json(url, query)
    if (!is.list(res) || length(res) != 2L) stop("Invalid World Bank QEDS response.", call. = FALSE)
    info <- res[[1L]]
    total <- suppressWarnings(as.integer(info$total))
    count <- suppressWarnings(as.integer(info$pages))
    if (!identical(as.character(info$sourceid), source_id) ||
        !identical(as.integer(info$page), query$page) ||
        length(total) != 1L || is.na(total) || total < 0L ||
        length(count) != 1L || is.na(count) || count < 0L ||
        (!is.null(expected_total) && total != expected_total)) {
      stop("Invalid or changing World Bank QEDS pagination metadata.", call. = FALSE)
    }
    expected_total <- total
    raw <- res[[2L]]
    if (!total && !length(raw)) return(NULL)
    if (!is.data.frame(raw) || !nrow(raw) || !all(c("indicator", "country", "date", "value") %in% names(raw)) ||
        !all(raw$indicator$id %in% indicator) || !length(raw$indicator$id) ||
        !all(raw$country$id %in% country) || !length(raw$country$id) ||
        anyNA(raw$date) || !all(grepl("^[0-9]{4}Q[1-4]$", raw$date))) {
      stop("Invalid or incomplete World Bank QEDS records.", call. = FALSE)
    }
    period <- sub("Q", "-Q", raw$date, fixed = TRUE)
    pages[[length(pages) + 1L]] <- data.table::data.table(
      source = "worldbank_qeds", source_id = source_id, country = country,
      indicator = indicator, label = raw$indicator$value, unit = raw$unit %||% NA_character_,
      period = period, date = .sdmx_period_date(period), value = as.numeric(raw$value)
    )
    if (query$page >= count) break
    query$page <- query$page + 1L
  }
  out <- data.table::rbindlist(pages)
  if (nrow(out) != expected_total || anyDuplicated(out$period)) {
    stop("Incomplete or duplicate World Bank QEDS quarters.", call. = FALSE)
  }
  out <- out[out$period >= lo & out$period <= hi]
  data.table::setorderv(out, "date")
  if (nrow(out)) out else NULL
}

#' Read or Synchronize Local World Bank QEDS
#' @inheritParams get_source_data_qeds
#' @param series_id Local registry identifier.
#' @param local_path Directory, defaulting to `QEDS.data_path`.
#' @return A data.table or NULL for a read, or a sync result.
#' @export
get_local_qeds_data <- function(series_id, local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("qeds")
  .read_local_data_table(.research_cache_file(series_id, local_path), "date")
}

#' @rdname get_local_qeds_data
#' @export
sync_local_qeds_data <- function(series_id, source_id, country, indicator, from = NULL,
                                 to = NULL, local_path = NULL, page_size = 100L) {
  if (is.null(local_path)) local_path <- get_source_data_path("qeds")
  file <- .research_cache_file(series_id, local_path)
  old <- .safe_read_rds(file)
  if (!is.null(old) && (!all(old$source_id %in% source_id) ||
      !all(old$country %in% country) || !all(old$indicator %in% indicator))) {
    stop("QEDS cache belongs to a different source, country, or indicator.", call. = FALSE)
  }
  rows <- get_source_data_qeds(source_id, country, indicator, from, to, page_size)
  sync_local_data(rows, file, key_cols = "date")
}

#' Read or Synchronize the QEDS Registry
#' @inheritParams get_nyfed_registry
#' @inheritParams get_local_qeds_data
#' @param registry QEDS series registry.
#' @return A registry or per-series summary data.table.
#' @export
get_qeds_registry <- function(registry_path = NULL) {
  .get_research_registry("qeds", registry_path, "series_id")
}

#' @rdname get_qeds_registry
#' @export
sync_all_qeds_registry_data <- function(registry = get_qeds_registry(), local_path = NULL,
                                       page_size = 100L) {
  if (is.null(local_path)) local_path <- get_source_data_path("qeds")
  .sync_research_registry("qeds", registry, "series_id", local_path, function(row) {
    sync_local_qeds_data(row$series_id, row$source_id, row$country, row$indicator,
                         from = row$start, local_path = local_path, page_size = page_size)
  })
}
