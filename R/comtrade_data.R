.comtrade_periods <- function(periods, frequency) {
  periods <- as.character(periods)
  pattern <- if (frequency == "M") "^[0-9]{4}(0[1-9]|1[0-2])$" else "^[0-9]{4}$"
  stopifnot(length(periods) > 0L, length(periods) <= 20L, !anyNA(periods),
            all(grepl(pattern, periods)))
  sort(unique(periods))
}

#' Retrieve a Bounded UN Comtrade Goods Series
#' @param reporter_code UN M49 reporter code.
#' @param partner_code UN M49 partner code, or zero for the world aggregate.
#' @param commodity_code HS product code or `TOTAL`.
#' @param flow `X` for exports or `M` for imports.
#' @param periods Up to 20 reporting periods, one request per period. Use YYYY
#'   for annual data and YYYYMM for monthly data.
#' @param frequency `A` (annual) or `M` (monthly).
#' @return A data.table of published trade aggregates, or NULL for no observations.
#' @export
get_source_data_comtrade <- function(reporter_code, partner_code, commodity_code,
                                      flow, periods, frequency = c("A", "M")) {
  frequency <- match.arg(frequency)
  flow <- match.arg(flow, c("X", "M"))
  reporter <- as.character(reporter_code)
  partner <- as.character(partner_code)
  stopifnot(length(reporter) == 1L, length(partner) == 1L,
            !anyNA(c(reporter, partner)), all(grepl("^[0-9]{1,3}$", c(reporter, partner))),
            as.integer(reporter) > 0L, is.character(commodity_code),
            length(commodity_code) == 1L, !is.na(commodity_code),
            grepl("^(TOTAL|[0-9]{2}|[0-9]{4}|[0-9]{6})$", commodity_code))
  reporter <- as.integer(reporter)
  partner <- as.integer(partner)
  periods <- .comtrade_periods(periods, frequency)
  url <- paste0("https://comtradeapi.un.org/public/v1/preview/C/", frequency, "/HS")
  pages <- lapply(periods, function(period) {
    # Pace public preview calls, including consecutive registry entries.
    Sys.sleep(1)
    res <- .http_get_json(url, query = list(
      reporterCode = reporter, partnerCode = partner, cmdCode = commodity_code,
      flowCode = flow, period = period, partner2Code = 0L, customsCode = "C00", motCode = 0L
    ))
    raw <- res$data
    if (!"data" %in% names(res) || length(res$count) != 1L || !is.numeric(res$count) ||
        is.na(res$count) || res$count < 0L) {
      stop("Invalid UN Comtrade response.", call. = FALSE)
    }
    if (res$count == 0L && !length(raw)) return(NULL)
    fields <- c("reporterCode", "partnerCode", "cmdCode", "flowCode", "period",
                "freqCode", "partner2Code", "customsCode", "motCode", "primaryValue",
                "classificationCode")
    if (!is.data.frame(raw) || nrow(raw) != 1L || res$count != 1L ||
        !all(fields %in% names(raw)) ||
        !all(c(raw$reporterCode %in% reporter, raw$partnerCode %in% partner,
               raw$cmdCode %in% commodity_code, raw$flowCode %in% flow,
               raw$period %in% period, raw$freqCode %in% frequency,
               raw$partner2Code %in% 0L, raw$customsCode %in% "C00", raw$motCode %in% 0L))) {
      stop("Non-unique or out-of-scope UN Comtrade observations.", call. = FALSE)
    }
    value <- suppressWarnings(as.numeric(raw$primaryValue))
    if (!is.na(raw$primaryValue) && !is.finite(value)) stop("Invalid UN Comtrade value.", call. = FALSE)
    date <- if (frequency == "A") paste0(period, "-01-01") else
      sprintf("%s-%s-01", substr(period, 1L, 4L), substr(period, 5L, 6L))
    row <- data.table::as.data.table(raw)
    row[["source"]] <- "comtrade_preview"
    row[["date"]] <- as.Date(date)
    row[["value"]] <- value
    row[["unit"]] <- "USD"
    row
  })
  out <- data.table::rbindlist(pages, use.names = TRUE, fill = TRUE)
  if (nrow(out)) out else NULL
}

#' Read or Synchronize Local UN Comtrade Data
#' @inheritParams get_source_data_comtrade
#' @param series_id Local registry identifier.
#' @param local_path Directory, defaulting to `Comtrade.data_path`.
#' @return A data.table or NULL for a read, or a sync result.
#' @export
get_local_comtrade_data <- function(series_id, local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("comtrade")
  .read_local_data_table(.research_cache_file(series_id, local_path), "date")
}

#' @rdname get_local_comtrade_data
#' @export
sync_local_comtrade_data <- function(series_id, reporter_code, partner_code, commodity_code,
                                      flow, periods, frequency = c("A", "M"), local_path = NULL) {
  frequency <- match.arg(frequency)
  if (is.null(local_path)) local_path <- get_source_data_path("comtrade")
  file <- .research_cache_file(series_id, local_path)
  rows <- get_source_data_comtrade(reporter_code, partner_code, commodity_code, flow, periods, frequency)
  old <- .safe_read_rds(file)
  if (!is.null(old) && !is.null(rows)) {
    for (col in c("reporterCode", "partnerCode", "cmdCode", "flowCode", "freqCode")) {
      if (!all(old[[col]] %in% rows[[col]])) stop("UN Comtrade cache belongs to a different query scope.", call. = FALSE)
    }
  }
  sync_local_data(rows, file, key_cols = "date")
}

#' Read or Synchronize the UN Comtrade Registry
#' @inheritParams get_nyfed_registry
#' @inheritParams get_local_comtrade_data
#' @param registry Annual UN Comtrade series registry.
#' @param years Optional annual reporting periods. Defaults to the registry start
#'   year through the most recently ended calendar year, capped at 20 years.
#' @return A registry or per-series summary data.table.
#' @export
get_comtrade_registry <- function(registry_path = NULL) {
  .get_research_registry("comtrade", registry_path, "series_id")
}

#' @rdname get_comtrade_registry
#' @export
sync_all_comtrade_registry_data <- function(registry = get_comtrade_registry(),
                                            years = NULL, local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("comtrade")
  .sync_research_registry("comtrade", registry, "series_id", local_path, function(row) {
    requested <- years
    if (is.null(requested)) {
      end <- as.integer(format(Sys.Date(), "%Y")) - 1L
      start <- max(as.integer(row$start), end - 19L)
      if (is.na(start) || start > end) stop("Invalid Comtrade registry start year.", call. = FALSE)
      requested <- seq.int(start, end)
    }
    sync_local_comtrade_data(row$series_id, row$reporter_code, row$partner_code,
                             row$commodity_code, row$flow, requested, "A", local_path)
  }, params = list(years = years))
}
