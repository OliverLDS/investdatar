args <- commandArgs(trailingOnly = TRUE)

fail <- function(message) {
  cat(jsonlite::toJSON(list(schema_version = 1L, error = message), auto_unbox = TRUE))
  quit(save = "no", status = 0L)
}

configured <- function() {
  path <- Sys.getenv("INVESTDATAR_MCP_CONFIG", unset = Sys.getenv("INVESTDATAR_CONFIG"))
  if (!nzchar(path)) fail("Set INVESTDATAR_CONFIG or INVESTDATAR_MCP_CONFIG.")
  tryCatch(investdatar::load_investdatar_config(path),
           error = function(e) fail("Could not load the Investdatar runtime YAML."))
}

catalog_entry <- function(id) {
  catalog <- investdatar::get_instrument_catalog(schema_version = "1.1.0")
  exact_id <- catalog$instrument_id == id
  match <- if (any(exact_id)) exact_id else catalog$canonical_symbol == id
  if (sum(match) != 1L) fail("No unique matching catalog instrument.")
  catalog[match]
}

sync_status <- function(source) {
  config <- configured()
  spec <- investdatar::get_source_config(source, config = config)
  if (is.null(spec$data_path)) return(list(source = source, status = "not_configured"))
  if (!is.character(spec$data_path) || length(spec$data_path) != 1L ||
      is.na(spec$data_path) || !nzchar(spec$data_path)) {
    return(list(source = source, status = "invalid_cache_path"))
  }
  path <- investdatar::get_source_data_path(source, config = config, create = FALSE)
  if (!dir.exists(path)) return(list(source = source, status = "cache_directory_missing"))
  run <- investdatar::get_latest_sync_run(source, local_path = path)
  if (is.null(run)) return(list(source = source, status = "no_readable_run_log"))
  status <- if (!investdatar::is_sync_run_successful(run)) "failed" else
    if (any(run$summary$status %in% "degraded_cache")) "degraded" else "success"
  list(source = source, status = status, run_finished_at = run$run_finished_at,
       item_count = nrow(run$summary))
}

completed_bars <- function(input) {
  entry <- catalog_entry(input$instrument)
  yahoo <- entry$provider_identifiers[[1L]][["yahoo"]]
  if (is.null(yahoo) || !"1d" %in% entry$supported_intervals[[1L]]) {
    fail("This instrument has no catalog-backed daily Yahoo series.")
  }
  today <- as.Date(Sys.time(), tz = "UTC")
  cutoff <- if (is.null(input$as_of)) today else as.Date(input$as_of)
  from <- if (is.null(input$from)) NULL else as.Date(input$from)
  to <- if (is.null(input$to)) NULL else as.Date(input$to)
  if (cutoff > today) fail("as_of cannot be later than today's UTC date.")
  if (!is.null(from) && !is.null(to) && from > to) fail("from must not be later than to.")
  config <- configured()
  path <- investdatar::get_source_data_path("yahoofinance", config = config, create = FALSE)
  rows <- investdatar::get_completed_local_quantmod_OHLC(yahoo, local_path = path,
                                                         as_of = cutoff)
  fields <- c("date", "open", "high", "low", "close", "volume", "source")
  if (!is.null(rows)) {
    if (!is.null(from)) rows <- rows[rows$date >= from]
    if (!is.null(to)) rows <- rows[rows$date <= to]
    rows <- rows[, intersect(fields, names(rows)), with = FALSE]
    rows <- rows[order(rows$date)]
  }
  limit <- if (is.null(input$limit)) 50L else input$limit
  count <- if (is.null(rows)) 0L else nrow(rows)
  list(instrument_id = entry$instrument_id[[1L]], yahoo_identifier = yahoo,
       as_of = cutoff, truncated = count > limit,
       rows = if (count) utils::tail(rows, limit) else list())
}

tryCatch({
  input <- jsonlite::fromJSON(args[[2L]], simplifyVector = TRUE)
  result <- switch(args[[1L]],
    lookup_instrument = list(instruments = catalog_entry(input$instrument)),
    sync_status = sync_status(input$source),
    read_completed_daily_bars = completed_bars(input),
    fail("Unknown operation.")
  )
  cat(jsonlite::toJSON(c(list(schema_version = 1L), result), auto_unbox = TRUE,
                       null = "null", na = "null", POSIXt = "ISO8601", digits = NA))
}, error = function(e) fail("Local Investdatar read failed. Check the configured cache and package version."))
