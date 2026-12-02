.nyfed_spec <- function(dataset_id) {
  switch(dataset_id,
    repo_operations = list(path = "rp/results/search.json", envelope = c("repo", "operations"),
                           date = "operationDate", key = "operationId"),
    sofr = list(path = "rates/secured/sofr/search.json", envelope = "refRates",
                date = "effectiveDate", key = "effectiveDate"),
    primary_dealers = list(path = "pd/get/%s.json", envelope = c("pd", "timeseries"),
                          date = "asofdate", key = c("keyid", "asofdate")),
    stop("Unknown New York Fed dataset: ", dataset_id, call. = FALSE)
  )
}

#' Retrieve New York Fed Markets Data
#'
#' @param dataset_id One of `repo_operations`, `sofr`, or `primary_dealers`.
#' @param from,to Inclusive observation-date bounds.
#' @param series_ids Primary dealer series IDs. Defaults to the shipped panel.
#'
#' @return A data.table retaining provider fields, or NULL for a successful empty response.
#' @export
get_source_data_nyfed <- function(dataset_id, from = Sys.Date() - 30L, to = Sys.Date(),
                                  series_ids = c("PDPOSMBS-TOT", "PDSORA-UTSETTOT", "PDFTD-USTET")) {
  spec <- .nyfed_spec(dataset_id)
  from <- as.Date(from)
  to <- as.Date(to)
  stopifnot(length(from) == 1L, length(to) == 1L, !is.na(from), !is.na(to), from <= to)
  request <- function(path, query = NULL) {
    payload <- .http_get_json(paste0("https://markets.newyorkfed.org/api/", path), query = query)
    for (field in spec$envelope) {
      if (!is.list(payload) || !field %in% names(payload)) {
        stop("Unexpected New York Fed response for ", dataset_id, call. = FALSE)
      }
      payload <- payload[[field]]
    }
    if (!length(payload)) return(NULL)
    if (!is.data.frame(payload) || !all(c(spec$date, spec$key) %in% names(payload))) {
      stop("Invalid New York Fed records for ", dataset_id, call. = FALSE)
    }
    dt <- data.table::as.data.table(payload)
    dates <- as.Date(dt[[spec$date]])
    if (anyNA(dates) || any(vapply(dt[, spec$key, with = FALSE], function(x) {
      anyNA(x) || any(!nzchar(as.character(x)))
    }, logical(1)))) stop("Missing New York Fed observation key.", call. = FALSE)
    dt[["date"]] <- dates
    dt[dates >= from & dates <= to]
  }
  if (dataset_id == "primary_dealers") {
    stopifnot(length(series_ids) > 0L, !anyNA(series_ids), all(grepl("^[A-Za-z0-9_-]+$", series_ids)))
    pages <- lapply(unique(series_ids), function(id) request(sprintf(spec$path, id)))
  } else {
    # Bound historical queries independently of the requested backfill length.
    starts <- seq(from, to, by = "180 days")
    pages <- lapply(seq_along(starts), function(i) {
      request(spec$path, list(startDate = as.character(starts[i]),
                             endDate = as.character(min(starts[i] + 179L, to))))
    })
  }
  dt <- data.table::rbindlist(pages, use.names = TRUE, fill = TRUE)
  if (nrow(dt) == 0L) return(NULL)
  if (anyDuplicated(dt, by = spec$key)) stop("Duplicate New York Fed observation key.", call. = FALSE)
  dt[["source"]] <- "nyfed"
  data.table::setorderv(dt, c("date", spec$key))
  dt
}

#' Read or Synchronize Local New York Fed Markets Data
#'
#' @inheritParams get_source_data_nyfed
#' @param local_path Storage directory. Defaults to `NYFed.data_path`.
#' @return The reader returns a data.table or NULL. The synchronizer returns a sync result.
#' @export
get_local_nyfed_data <- function(dataset_id, local_path = NULL) {
  .nyfed_spec(dataset_id)
  if (is.null(local_path)) local_path <- get_source_data_path("nyfed")
  .read_local_data_table(file.path(local_path, paste0(dataset_id, ".rds")), sort_cols = "date")
}

#' @rdname get_local_nyfed_data
#' @export
sync_local_nyfed_data <- function(dataset_id, from = Sys.Date() - 30L, to = Sys.Date(),
                                 local_path = NULL,
                                 series_ids = c("PDPOSMBS-TOT", "PDSORA-UTSETTOT", "PDFTD-USTET")) {
  spec <- .nyfed_spec(dataset_id)
  if (is.null(local_path)) local_path <- get_source_data_path("nyfed")
  dt <- get_source_data_nyfed(dataset_id, from, to, series_ids)
  sync_local_data(dt, file.path(local_path, paste0(dataset_id, ".rds")),
                  key_cols = spec$key, order_cols = c("date", spec$key))
}

#' Get the New York Fed Markets Registry
#'
#' @param registry_path Optional JSON file. Defaults to the configured registry
#'   or the package seed.
#' @return A registry data.table.
#' @export
get_nyfed_registry <- function(registry_path = NULL) {
  .get_research_registry("nyfed", registry_path, "dataset_id")
}

#' Synchronize Registered New York Fed Markets Datasets
#'
#' @inheritParams get_local_nyfed_data
#' @param registry Dataset registry.
#' @return A per-dataset batch summary.
#' @export
sync_all_nyfed_registry_data <- function(registry = get_nyfed_registry(), local_path = NULL,
                                        from = Sys.Date() - 30L, to = Sys.Date()) {
  if (is.null(local_path)) local_path <- get_source_data_path("nyfed")
  .sync_research_registry("nyfed", registry, "dataset_id", local_path, function(row) {
    args <- list(dataset_id = row$dataset_id, from = from, to = to, local_path = local_path)
    ids <- unlist(row$series_ids, use.names = FALSE)
    if (length(ids) && !all(is.na(ids))) args$series_ids <- ids
    do.call(sync_local_nyfed_data, args)
  }, params = list(from = from, to = to))
}
