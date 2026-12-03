.parse_fhfa_hpi <- function(dt) {
  required <- c("hpi_type", "hpi_flavor", "frequency", "level", "place_name",
                "place_id", "yr", "period", "index_nsa", "index_sa")
  if (!all(required %in% names(dt))) stop("Missing fields in the FHFA master file.", call. = FALSE)
  select <- dt$hpi_type %in% "traditional" & dt$hpi_flavor %in% "purchase-only" &
    dt$frequency %in% c("monthly", "quarterly") &
    dt$level %in% c("USA or Census Division", "State", "MSA")
  dt <- dt[select]
  month <- dt$frequency == "monthly"
  valid <- grepl("^[0-9]{4}$", dt$yr) & (month & dt$period %in% 1:12 | !month & dt$period %in% 1:4)
  if (!all(valid)) stop("Invalid FHFA index period.", call. = FALSE)
  period <- ifelse(month, sprintf("%04d-%02d", as.integer(dt$yr), as.integer(dt$period)),
                   sprintf("%04d-Q%d", as.integer(dt$yr), as.integer(dt$period)))
  out <- data.table::data.table(source = "fhfa", frequency = dt$frequency, level = dt$level,
    place_name = dt$place_name, place_id = dt$place_id, period = period,
    date = .sdmx_period_date(period), index_nsa = .published_number(dt$index_nsa, "FHFA NSA"),
    index_sa = .published_number(dt$index_sa, "FHFA SA"))
  .published_panel(out, c("frequency", "level", "place_id", "date"), "FHFA")
}

#' Retrieve FHFA Purchase-Only House Price Indexes
#'
#' @param csv_path Optional local official FHFA master CSV. By default,
#'   download the master file once and keep traditional purchase-only series.
#' @return A data.table of monthly national and census division, and
#'   quarterly national, division, state and published metro indexes. The
#'   two seasonal adjustment variants remain distinct; absent values are NA.
#' @export
get_source_data_fhfa <- function(csv_path = NULL) {
  if (is.null(csv_path)) {
    csv_path <- tempfile(fileext = ".csv")
    on.exit(unlink(csv_path), add = TRUE)
    url <- "https://www.fhfa.gov/hpi/download/monthly/hpi_master.csv"
    writeBin(.http_request("GET", url, timeout_seconds = 90)$content, csv_path)
  }
  raw <- data.table::fread(file = csv_path, colClasses = c(place_id = "character"),
                           na.strings = c("", "NA"), showProgress = FALSE)
  out <- .parse_fhfa_hpi(raw)
  data.table::setattr(out, "archive_md5", unname(tools::md5sum(csv_path)))
  out
}

#' Read or Synchronize Local FHFA House Price Indexes
#' @inheritParams get_source_data_fhfa
#' @param local_path Directory, defaulting to `FHFA.data_path`.
#' @return A data.table (or NULL) for a read, or a batch summary for sync.
#' @export
get_local_fhfa_data <- function(local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("fhfa")
  .read_local_data_table(.research_cache_file("purchase_only_hpi", local_path), "date")
}

#' @rdname get_local_fhfa_data
#' @export
sync_local_fhfa_data <- function(local_path = NULL, csv_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("fhfa")
  .sync_published_panel("fhfa", "purchase_only_hpi", local_path,
    c("frequency", "level", "place_id", "date"), function() get_source_data_fhfa(csv_path))
}
