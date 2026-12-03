.dfa_asset_columns <- c(net_worth = "Net worth", assets = "Assets", liabilities = "Liabilities",
                        home_mortgages = "Home mortgages", consumer_credit = "Consumer credit")

.parse_dfa_levels <- function(raw) {
  fields <- c("Date", "Category", unname(.dfa_asset_columns))
  if (!all(fields %in% names(raw))) stop("Missing fields in the Fed DFA archive.", call. = FALSE)
  group <- trimws(as.character(raw[["Category"]]))
  period <- sub("^([0-9]{4}):", "\\1-", raw[["Date"]])
  date <- .sdmx_period_date(ifelse(grepl("^[0-9]{4}-Q[1-4]$", period), period, NA_character_))
  if (!all(group %in% c("TopPt1", "RemainingTop1", "Next9", "Next40", "Bottom50"))) {
    stop("Unexpected wealth percentile group in the Fed DFA archive.", call. = FALSE)
  }
  out <- data.table::data.table(source = "fed_dfa", wealth_group = group, period = period,
                                date = date, unit = "millions of USD")
  for (field in names(.dfa_asset_columns)) {
    out[[field]] <- .published_number(raw[[.dfa_asset_columns[[field]]]], "Fed DFA")
  }
  .published_panel(out, c("wealth_group", "date"), "Fed DFA")
}

#' Retrieve Federal Reserve Distributional Financial Accounts
#'
#' @param archive_path Optional local official DFA ZIP. Otherwise download the
#'   latest archive from the Federal Reserve Board.
#' @return Quarterly wealth-group levels for net worth, assets, liabilities,
#'   home mortgages, and consumer credit in millions of U.S. dollars. These are
#'   aggregate levels for wealth percentile groups, not survey microdata.
#' @export
get_source_data_dfa <- function(archive_path = NULL) {
  if (is.null(archive_path)) {
    archive_path <- tempfile(fileext = ".zip")
    on.exit(unlink(archive_path), add = TRUE)
    url <- "https://www.federalreserve.gov/releases/z1/dataviz/download/zips/dfa.zip"
    writeBin(.http_request("GET", url)$content, archive_path)
  }
  member <- "dfa-networth-levels.csv"
  files <- utils::unzip(archive_path, list = TRUE)
  size <- files$Length[files$Name == member]
  if (length(size) != 1L || is.na(size) || size < 1L || size > 5e6) {
    stop("Missing or invalid wealth-level CSV in the Fed DFA archive.", call. = FALSE)
  }
  con <- unz(archive_path, member, open = "rb")
  on.exit(close(con), add = TRUE, after = FALSE)
  bytes <- readBin(con, "raw", n = size)
  if (length(bytes) != size) stop("Truncated Fed DFA CSV.", call. = FALSE)
  out <- .parse_dfa_levels(.published_csv(rawToChar(bytes)))
  data.table::setattr(out, "archive_md5", unname(tools::md5sum(archive_path)))
  out
}

#' Read or Synchronize Federal Reserve Distributional Financial Accounts
#' @inheritParams get_source_data_dfa
#' @param local_path Directory, defaulting to `DFA.data_path`.
#' @return A data.table (or NULL) for a read, or a batch summary for sync.
#'   Sync upserts revised observations and records the input archive
#'   fingerprint in the run log. It does not create a point-in-time vintage panel.
#' @export
get_local_dfa_data <- function(local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("dfa")
  .read_local_data_table(.research_cache_file("wealth_levels", local_path), "date")
}

#' @rdname get_local_dfa_data
#' @export
sync_local_dfa_data <- function(local_path = NULL, archive_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("dfa")
  .sync_published_panel("dfa", "wealth_levels", local_path, c("wealth_group", "date"),
                        function() get_source_data_dfa(archive_path))
}
