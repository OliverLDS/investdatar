.hkma_monetary_endpoint <- function(dataset_id) {
  switch(dataset_id,
    monetary_base = "daily-figures-monetary-base",
    interbank_liquidity = "daily-figures-interbank-liquidity",
    stop("Unknown HKMA dataset: ", dataset_id, call. = FALSE)
  )
}

#' Retrieve HKMA Daily Monetary Statistics
#' @param dataset_id `monetary_base` or `interbank_liquidity`.
#' @param from,to Inclusive observation-date bounds.
#' @param page_size Page size from 1 to 1000.
#' @return A data.table retaining source fields, or NULL for an empty response.
#' @export
get_source_data_hkma <- function(dataset_id, from = Sys.Date() - 90L, to = Sys.Date(),
                                 page_size = 500L) {
  endpoint <- .hkma_monetary_endpoint(dataset_id)
  from <- as.Date(from)
  to <- as.Date(to)
  stopifnot(length(from) == 1L, length(to) == 1L, !is.na(from), !is.na(to), from <= to,
            length(page_size) == 1L, is.finite(page_size), page_size %in% seq_len(1000L))
  url <- paste0("https://api.hkma.gov.hk/public/market-data-and-statistics/daily-monetary-statistics/", endpoint)
  pages <- list()
  offset <- 0L
  oldest <- NULL
  repeat {
    res <- .http_get_json(url, query = list(
      pagesize = page_size, offset = offset, sortby = "end_of_date", sortorder = "desc"
    ))
    if (!isTRUE(res$header$success) || !"records" %in% names(res$result)) {
      stop("HKMA API error: ", res$header$err_msg %||% "invalid response", call. = FALSE)
    }
    raw <- res$result$records
    if (!length(raw)) break
    fields <- if (dataset_id == "monetary_base") {
      c("aggr_balance_bf_disc_win", "aggr_balance_af_disc_win", "outstanding_efbn")
    } else {
      c("opening_balance", "closing_balance", "hibor_overnight")
    }
    if (!is.data.frame(raw) || !all(c("end_of_date", fields) %in% names(raw))) {
      stop("Invalid HKMA observations.", call. = FALSE)
    }
    dt <- data.table::as.data.table(raw)
    dates <- as.Date(dt$end_of_date)
    if (anyNA(dates) || anyDuplicated(dates) || is.unsorted(-as.numeric(dates)) ||
        (!is.null(oldest) && max(dates) >= oldest)) {
      stop("Invalid date order or repeated HKMA page.", call. = FALSE)
    }
    oldest <- min(dates)
    dt[["date"]] <- dates
    pages[[length(pages) + 1L]] <- dt[dates >= from & dates <= to]
    if (oldest <= from || nrow(dt) < page_size) break
    offset <- offset + nrow(dt)
  }
  out <- data.table::rbindlist(pages, use.names = TRUE, fill = TRUE)
  if (!nrow(out)) return(NULL)
  out[["source"]] <- "hkma"
  out[["dataset_id"]] <- dataset_id
  data.table::setorderv(out, "date")
  out
}

#' Read or Synchronize Local HKMA Data
#' @inheritParams get_source_data_hkma
#' @param local_path Directory, defaulting to `HKMA.data_path`.
#' @return A data.table or NULL for a read, or a sync result.
#' @export
get_local_hkma_data <- function(dataset_id, local_path = NULL) {
  .hkma_monetary_endpoint(dataset_id)
  if (is.null(local_path)) local_path <- get_source_data_path("hkma")
  .read_local_data_table(.research_cache_file(dataset_id, local_path), "date")
}

#' @rdname get_local_hkma_data
#' @export
sync_local_hkma_data <- function(dataset_id, from = Sys.Date() - 90L, to = Sys.Date(),
                                  local_path = NULL, page_size = 500L) {
  if (is.null(local_path)) local_path <- get_source_data_path("hkma")
  dt <- get_source_data_hkma(dataset_id, from, to, page_size)
  sync_local_data(dt, .research_cache_file(dataset_id, local_path), key_cols = "date")
}

#' Read or Synchronize the HKMA Registry
#' @inheritParams get_nyfed_registry
#' @inheritParams get_local_hkma_data
#' @param registry HKMA dataset registry.
#' @return A registry or per-dataset summary data.table.
#' @export
get_hkma_registry <- function(registry_path = NULL) {
  .get_research_registry("hkma", registry_path, "dataset_id")
}

#' @rdname get_hkma_registry
#' @export
sync_all_hkma_registry_data <- function(registry = get_hkma_registry(), from = Sys.Date() - 90L,
                                       to = Sys.Date(), local_path = NULL, page_size = 500L) {
  if (is.null(local_path)) local_path <- get_source_data_path("hkma")
  .sync_research_registry("hkma", registry, "dataset_id", local_path, function(row) {
    sync_local_hkma_data(row$dataset_id, from, to, local_path, page_size)
  }, params = list(from = from, to = to))
}
