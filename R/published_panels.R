# These sources publish small, fixed panels. A malformed or empty panel is
# an error rather than a successful refresh of previously cached observations.
.published_panel <- function(rows, keys, label) {
  if (is.null(rows) || !nrow(rows) || !all(keys %in% names(rows)) ||
      any(vapply(rows[, keys, with = FALSE], function(x)
        anyNA(x) || (is.character(x) && any(!nzchar(x))), logical(1))) ||
      anyDuplicated(rows, by = keys)) {
    stop("Empty, invalid, or duplicate observation keys in ", label, ".", call. = FALSE)
  }
  data.table::setorderv(rows, keys)
  rows
}

.published_csv <- function(text, col_classes = NULL) {
  if (!is.character(text) || length(text) != 1L || !nzchar(trimws(text))) {
    stop("Empty published CSV.", call. = FALSE)
  }
  data.table::fread(text = paste0(text, "\n"), colClasses = col_classes,
                   na.strings = c("", "NA"), showProgress = FALSE)
}

.published_number <- function(raw, label, missing = c("", "NA")) {
  x <- trimws(as.character(raw))
  value <- suppressWarnings(as.numeric(gsub(",", "", x, fixed = TRUE)))
  absent <- is.na(x) | x %in% missing
  if (any(!absent & !is.finite(value))) stop("Invalid numeric values in ", label, ".", call. = FALSE)
  value[absent] <- NA_real_
  value
}

.sync_published_panel <- function(source, dataset, local_path, keys, fetch, params = list()) {
  started <- Sys.time()
  outcome <- tryCatch({
    rows <- fetch()
    fingerprint <- attr(rows, "archive_md5", exact = TRUE)
    if (!is.null(fingerprint)) {
      params[["archive_md5"]] <- fingerprint
      data.table::setattr(rows, "archive_md5", NULL)
    }
    res <- sync_local_data(rows, .research_cache_file(dataset, local_path), key_cols = keys)
    data.table::data.table(dataset_id = dataset, status = "success", updated = res$updated,
                           n_rows = res$n_rows, n_new_rows = res$n_new_rows)
  }, error = function(e) e)
  summary <- if (inherits(outcome, "error")) data.table::data.table(
    dataset_id = dataset, status = "error", updated = FALSE, error = conditionMessage(outcome),
    error_class = class(outcome)[[1L]], http_status = outcome$status_code %||% NA_integer_
  ) else outcome
  finished <- Sys.time()
  summary <- .normalize_sync_summary(summary, source, started, finished)
  .write_sync_run_log(source, summary, local_path, params, started, finished)
  if (inherits(outcome, "error")) stop(outcome)
  summary
}
