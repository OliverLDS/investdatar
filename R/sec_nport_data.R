.sec_nport_accession <- function(accession_number) {
  stopifnot(is.character(accession_number), length(accession_number) == 1L,
            !is.na(accession_number), grepl("^([0-9]{18}|[0-9]{10}-[0-9]{2}-[0-9]{6})$", accession_number))
  gsub("-", "", accession_number, fixed = TRUE)
}

.parse_sec_nport_holdings <- function(raw, cik, accession_number) {
  doc <- xml2::read_xml(raw, options = "NONET")
  xml2::xml_ns_strip(doc)
  grab <- function(node, path) xml2::xml_text(xml2::xml_find_first(node, path), trim = TRUE)
  form <- grab(doc, "/edgarSubmission/headerData/submissionType")
  header <- xml2::xml_find_first(doc, "/edgarSubmission/formData/genInfo")
  report_date <- as.Date(grab(header, "./repPdDate"))
  series_id <- grab(header, "./seriesId")
  if (!form %in% c("NPORT-P", "NPORT-P/A") || is.na(report_date) || is.na(series_id) || !nzchar(series_id)) {
    stop("Invalid public SEC N-PORT filing or missing series metadata.", call. = FALSE)
  }
  nodes <- xml2::xml_find_all(doc, "/edgarSubmission/formData/invstOrSecs/invstOrSec")
  if (length(nodes) == 0L) return(NULL)
  field <- function(path) vapply(nodes, grab, character(1), path = path)
  number <- function(path) suppressWarnings(as.numeric(field(path)))
  data.table::data.table(
    source = "sec_nport", cik = .normalize_sec_cik(cik, TRUE),
    accession_number = accession_number, form = form, series_id = series_id,
    report_date = report_date, holding_id = seq_along(nodes),
    issuer_name = field("./name"), title = field("./title"), cusip = field("./cusip"),
    currency = field("./curCd"), balance = number("./balance"), units = field("./units"),
    value_usd = number("./valUSD"), percent_net_assets = number("./pctVal"),
    asset_category = field("./assetCat"), country = field("./invCountry"),
    payoff_profile = field("./payoffProfile")
  )
}

#' Retrieve Holdings From a Selected Public SEC N-PORT Filing
#'
#' @inheritParams sync_local_sec_filing_document
#' @return A data.table of as-filed holdings or NULL for a filing without rows.
#' @export
get_source_data_sec_nport <- function(cik, accession_number, primary_document = "primary_doc.xml", config = NULL) {
  accession <- .sec_nport_accession(accession_number)
  config <- .sec_api_config(config)
  url <- .sec_filing_document_url(cik, accession, primary_document, config)
  .parse_sec_nport_holdings(.sec_get_raw(url, config = config, accept = "application/xml"), cik, accession)
}

#' Read or Synchronize Local Holdings From an SEC N-PORT Filing
#'
#' @inheritParams get_source_data_sec_nport
#' @param local_path Storage directory. Defaults to the SEC cache's nport subdirectory.
#' @return A data.table or NULL for a read, or a synchronization result.
#' @export
get_local_sec_nport_data <- function(cik, accession_number, local_path = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("sec", subdir = "nport")
  id <- .sec_nport_accession(accession_number)
  path <- file.path(local_path, .normalize_sec_cik(cik, TRUE), paste0(id, ".rds"))
  .read_local_data_table(path, sort_cols = "holding_id")
}

#' @rdname get_local_sec_nport_data
#' @export
sync_local_sec_nport_data <- function(cik, accession_number, primary_document = "primary_doc.xml",
                                      local_path = NULL, config = NULL) {
  if (is.null(local_path)) local_path <- get_source_data_path("sec", subdir = "nport")
  id <- .sec_nport_accession(accession_number)
  path <- file.path(local_path, .normalize_sec_cik(cik, TRUE), paste0(id, ".rds"))
  sync_local_data(get_source_data_sec_nport(cik, id, primary_document, config), path,
                  key_cols = "holding_id")
}
