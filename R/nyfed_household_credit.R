.nyfed_hhd_tables <- data.frame(
  dataset_id = c("balances", "mortgage_originations", "auto_originations",
                 "early_delinquency", "serious_delinquency"),
  sheet = paste("Page", c(3, 6, 8, 13, 14), "Data"),
  title = c("^Total Debt Balance and Its Composition$", "^Mortgage Origination Volume by ",
            "^Auto Loan Origination Volume by ", "^New Delinquent", "^New Seriously Delinquent"),
  workbook_unit = c("Trillions of $", "Billions of $", "Billions of $", "Percent", "Percent"),
  unit = c("trillions of USD", "billions of USD", "billions of USD", "percent", "percent")
)

.nyfed_hhd_url <- function(html) {
  links <- xml2::xml_attr(xml2::xml_find_all(xml2::read_html(html), "//a[@href]"), "href")
  path <- "/medialibrary/interactives/householdcredit/data/xls/hhd_c_report_[0-9]{4}q[1-4]\\.xlsx"
  selected <- grep(paste0("^(https://www\\.newyorkfed\\.org)?", path, "$"), links, value = TRUE)
  if (!length(selected)) stop("No official Household Debt and Credit workbook found.", call. = FALSE)
  links <- sort(unique(sub("^https://www\\.newyorkfed\\.org", "", selected)))
  paste0("https://www.newyorkfed.org", links[[length(links)]])
}

.nyfed_hhd_sheet <- function(raw, spec) {
  if (ncol(raw) < 2L || nrow(raw) < 4L ||
      !isTRUE(grepl(spec$title, raw[[1L]][[1L]], ignore.case = TRUE)) ||
      !identical(trimws(raw[[1L]][[2L]]), spec$workbook_unit)) {
    stop("Unexpected Household Debt and Credit worksheet: ", spec$sheet, ".", call. = FALSE)
  }
  labels <- trimws(raw[[1L]])
  idx <- which(grepl("^([0-9]{2}|[0-9]{4}):Q[1-4]$", labels))
  if (!length(idx) || min(idx) < 4L || any(diff(idx) != 1L)) {
    stop("Invalid Household Debt and Credit quarter rows.", call. = FALSE)
  }
  period <- sub("^([0-9]{2}):", "20\\1:", labels[idx])
  period <- sub(":", "-", period, fixed = TRUE)
  date <- .sdmx_period_date(period)
  headers <- trimws(unlist(raw[min(idx) - 1L, -1L], use.names = FALSE))
  cols <- which(!is.na(headers) & nzchar(headers))
  rows <- data.table::rbindlist(lapply(cols, function(j) {
    category <- headers[[j]]
    tagged <- grepl("_originations$", spec$dataset_id) && tolower(category) != "total"
    model <- if (tagged) ifelse(period >= "2026-Q1", "VantageScore 4.0", "Equifax Risk Score 3.0") else NA_character_
    data.table::data.table(source = "nyfed_household_credit", dataset_id = spec$dataset_id,
      category = category, period = period, date = date, unit = spec$unit,
      credit_score_model = model, value = .published_number(raw[[j + 1L]][idx], spec$sheet))
  }))
  .published_panel(rows, c("dataset_id", "category", "date"), spec$sheet)
}

#' Retrieve New York Fed Household Debt and Credit
#'
#' @param workbook_path Optional local official report workbook. By default,
#'   discover and download the latest workbook from the New York Fed Data Bank.
#' @return A data.table of quarterly balances, mortgage and auto originations,
#'   and flows into early and serious delinquency. Score-band rows distinguish
#'   the credit-score model change in 2026-Q1. Values are in published units.
#' @export
get_source_data_nyfed_household_credit <- function(workbook_path = NULL) {
  if (!requireNamespace("readxl", quietly = TRUE)) {
    stop("Install the optional readxl package to read the household credit workbook.", call. = FALSE)
  }
  if (is.null(workbook_path)) {
    page <- .http_request("GET", "https://www.newyorkfed.org/microeconomics/databank")
    url <- .nyfed_hhd_url(.http_response_text(page))
    workbook_path <- tempfile(fileext = ".xlsx")
    on.exit(unlink(workbook_path), add = TRUE)
    writeBin(.http_request("GET", url)$content, workbook_path)
  }
  out <- data.table::rbindlist(lapply(seq_len(nrow(.nyfed_hhd_tables)), function(i) {
    spec <- .nyfed_hhd_tables[i, ]
    raw <- readxl::read_excel(workbook_path, sheet = spec$sheet, col_names = FALSE,
                              col_types = "text", .name_repair = "minimal")
    .nyfed_hhd_sheet(raw, spec)
  }))
  out <- .published_panel(out, c("dataset_id", "category", "date"), "household credit")
  data.table::setattr(out, "archive_md5", unname(tools::md5sum(workbook_path)))
  out
}

#' Read or Synchronize New York Fed Household Debt and Credit
#' @inheritParams get_source_data_nyfed_household_credit
#' @param local_path Directory, defaulting to `NYFedHouseholdCredit.data_path`.
#' @return A data.table (or NULL) for a read, or a batch summary for sync.
#' @export
get_local_nyfed_household_credit <- function(local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("nyfed_household_credit")
  .read_local_data_table(.research_cache_file("household_credit", local_path), "date")
}

#' @rdname get_local_nyfed_household_credit
#' @export
sync_local_nyfed_household_credit <- function(local_path = NULL, workbook_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("nyfed_household_credit")
  .sync_published_panel("nyfed_household_credit", "household_credit", local_path,
    c("dataset_id", "category", "date"), function() get_source_data_nyfed_household_credit(workbook_path))
}
