.get_research_registry <- function(source, registry_path, id_col) {
  if (is.null(registry_path)) {
    cfg <- tryCatch(get_source_config(source), error = function(e) list())
    registry_path <- cfg$registry_file %||% system.file(
      "extdata", "config", paste0(source, "_registry.json"), package = "investdatar"
    )
  }
  if (!file.exists(registry_path)) stop(source, " registry file is missing.", call. = FALSE)
  .read_json_registry(registry_path, empty_cols = id_col)
}

.research_cache_file <- function(id, local_path) {
  stopifnot(is.character(id), length(id) == 1L, !is.na(id),
            grepl("^[A-Za-z0-9_-]+$", id))
  file.path(local_path, paste0(id, ".rds"))
}

.sync_research_registry <- function(source, registry, id_col, local_path, sync_one, params = list()) {
  registry <- data.table::as.data.table(registry)
  stopifnot(id_col %in% names(registry))
  ids <- registry[[id_col]]
  stopifnot(is.character(ids), !anyNA(ids), all(nzchar(ids)), !anyDuplicated(ids))
  if ("active" %in% names(registry)) registry <- registry[registry$active %in% TRUE]
  started <- Sys.time()
  rows <- lapply(seq_len(nrow(registry)), function(i) {
    outcome <- tryCatch({
      res <- sync_one(registry[i])
      data.table::data.table(status = "success", updated = res$updated,
                             n_new_rows = res$n_new_rows %||% 0L, n_rows = res$n_rows %||% NA_integer_,
                             reason = res$reason %||% NA_character_)
    }, error = function(e) data.table::data.table(
      status = "error", updated = FALSE, error = conditionMessage(e),
      error_class = class(e)[[1L]], http_status = e$status_code %||% NA_integer_
    ))
    outcome[[id_col]] <- registry[[id_col]][[i]]
    outcome
  })
  finished <- Sys.time()
  summary <- .normalize_sync_summary(data.table::rbindlist(rows, fill = TRUE), source, started, finished)
  .write_sync_run_log(source, summary, local_path, params, started, finished)
  summary
}
