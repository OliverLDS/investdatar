.fdic_financials_file <- function(cert, local_path) {
  cert <- as.character(cert)
  stopifnot(length(cert) == 1L, !is.na(cert), grepl("^[1-9][0-9]*$", cert))
  .research_cache_file(cert, local_path)
}

#' Retrieve Quarterly FDIC BankFind Financials
#' @param cert FDIC institution certificate number.
#' @param from,to Inclusive report-date bounds.
#' @param page_size Records per request, from 1 to 1000.
#' @return A data.table, or NULL for an empty response. Monetary fields use
#'   the provider's thousands of U.S. dollars.
#' @export
get_source_data_fdic <- function(cert, from = "2020-01-01", to = Sys.Date(), page_size = 100L) {
  .fdic_financials_file(cert, "")
  cert <- as.character(cert)
  from <- as.Date(from)
  to <- as.Date(to)
  stopifnot(length(from) == 1L, length(to) == 1L, !is.na(from), !is.na(to), from <= to,
            length(page_size) == 1L, is.finite(page_size), page_size %in% seq_len(1000L))
  fields <- c("CERT", "REPDTE", "ASSET", "DEP", "EQ")
  query <- list(fields = paste(fields, collapse = ","), limit = page_size,
                offset = 0L, sort_by = "REPDTE", sort_order = "ASC",
                filters = sprintf("CERT:%s AND REPDTE:[%s TO %s]", cert,
                                  format(from, "%Y%m%d"), format(to, "%Y%m%d")))
  pages <- list()
  total <- NULL
  repeat {
    res <- .http_get_json("https://api.fdic.gov/banks/financials", query)
    count <- res$meta$total
    if (!is.numeric(count) || length(count) != 1L || !is.finite(count) ||
        count < 0 || (!is.null(total) && count != total) || !"data" %in% names(res)) {
      stop("Missing or changed FDIC result count.", call. = FALSE)
    }
    total <- count
    if (total == 0L && !length(res$data)) return(NULL)
    raw <- res$data$data
    if (!is.data.frame(raw) || !nrow(raw) || !all(fields %in% names(raw))) {
      stop("Incomplete FDIC financials page.", call. = FALSE)
    }
    page <- data.table::as.data.table(raw)[, fields, with = FALSE]
    pages[[length(pages) + 1L]] <- page
    query$offset <- query$offset + nrow(page)
    if (query$offset >= total) break
  }
  dt <- data.table::rbindlist(pages)
  dates <- as.Date(as.character(dt$REPDTE), "%Y%m%d")
  if (nrow(dt) != total || anyNA(dates) || anyDuplicated(dates) ||
      any(dates < from | dates > to) || !all(as.character(dt$CERT) %in% cert)) {
    stop("Invalid FDIC financial observation keys.", call. = FALSE)
  }
  out <- data.table::data.table(
    source = "fdic", cert = cert, date = dates, unit = "thousands of USD",
    assets = dt$ASSET, deposits = dt$DEP, equity_capital = dt$EQ
  )
  data.table::setorderv(out, "date")
  out
}

#' Read or Synchronize Local FDIC Financials
#' @inheritParams get_source_data_fdic
#' @param local_path Directory, defaulting to `FDIC.data_path`.
#' @return A data.table or NULL for a read, or a sync result.
#' @export
get_local_fdic_data <- function(cert, local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("fdic")
  .read_local_data_table(.fdic_financials_file(cert, local_path), "date")
}

#' @rdname get_local_fdic_data
#' @export
sync_local_fdic_data <- function(cert, from = "2020-01-01", to = Sys.Date(), local_path = NULL,
                                 page_size = 100L) {
  if (is.null(local_path)) local_path <- get_source_data_path("fdic")
  file <- .fdic_financials_file(cert, local_path)
  sync_local_data(get_source_data_fdic(cert, from, to, page_size), file, key_cols = "date")
}

#' Read or Synchronize the FDIC Registry
#' @inheritParams get_nyfed_registry
#' @inheritParams get_local_fdic_data
#' @param registry FDIC certificate registry.
#' @param to Inclusive report-date end bound.
#' @return A registry or per-bank summary data.table.
#' @export
get_fdic_registry <- function(registry_path = NULL) {
  .get_research_registry("fdic", registry_path, "cert")
}

#' @rdname get_fdic_registry
#' @export
sync_all_fdic_registry_data <- function(registry = get_fdic_registry(), local_path = NULL,
                                       to = Sys.Date(), page_size = 100L) {
  if (is.null(local_path)) local_path <- get_source_data_path("fdic")
  .sync_research_registry("fdic", registry, "cert", local_path, function(row) {
    sync_local_fdic_data(row$cert, from = row$start %||% "2020-01-01", to = to,
                        local_path = local_path, page_size = page_size)
  })
}
