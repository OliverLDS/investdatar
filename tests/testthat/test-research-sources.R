test_that("New York Fed batch caches valid observations and reports failures independently", {
  local <- withr::local_tempdir()
  registry <- get_nyfed_registry()
  expect_equal(nrow(registry), 3L)
  testthat::local_mocked_bindings(.http_get_json = function(url, query = NULL, ...) {
    if (grepl("/rp/", url, fixed = TRUE)) {
      stop("request failed")
    }
    if (grepl("/sofr/", url, fixed = TRUE)) {
      expect_equal(query$startDate, "2026-01-01")
      return(list(refRates = data.frame(effectiveDate = "2026-01-02",
        percentRate = 4, volumeInBillions = 1000)))
    }
    list(pd = list(timeseries = list()))
  })
  out <- sync_all_nyfed_registry_data(registry, local, "2026-01-01", "2026-01-05")
  expect_equal(out$status, c("error", "success", "success"))
  expect_false(out$updated[1])
  expect_equal(out$n_new_rows[2:3], c(1L, 0L))
  expect_equal(get_local_nyfed_data("sofr", local)$volumeInBillions, 1000)
  expect_null(get_local_nyfed_data("primary_dealers", local))
  expect_false(is_sync_run_successful(get_latest_sync_run("nyfed", local)))
})

test_that("ALFRED paginates revisions and selects inclusive validity intervals", {
  local <- withr::local_tempdir()
  offsets <- integer()
  rows <- data.frame(date = "2025-01-01", value = c("10", "11"),
                     realtime_start = c("2025-02-01", "2025-03-01"),
                     realtime_end = c("2025-02-28", "9999-12-31"))
  testthat::local_mocked_bindings(.fetch_fred_json = function(url, query) {
    offsets <<- c(offsets, query$offset)
    expect_equal(query$output_type, 1L)
    expect_equal(query$series_id, "PAYEMS")
    list(count = 2L, observations = rows[query$offset + 1L, , drop = FALSE])
  })
  result <- sync_local_alfred_data("PAYEMS", list(api_key = "fixture"), local, page_size = 1L)
  expect_equal(result$n_rows, 2L)
  expect_equal(offsets, 0:1)
  expect_equal(get_local_alfred_data("PAYEMS", local, "2025-02-28")$value, 10)
  expect_equal(get_local_alfred_data("PAYEMS", local, "2025-03-01")$value, 11)
  expect_equal(nrow(get_local_alfred_data("PAYEMS", local, "2025-01-31")), 0)
})

test_that("OFR uses the correct monitor and retains suppressed observations", {
  testthat::local_mocked_bindings(.http_get_json = function(url, query, ...) {
    expect_match(url, "/hf/v1/series/timeseries", fixed = TRUE)
    expect_equal(query$start_date, "2025-01-01")
    list(list("2025-03-31", NULL), list("2025-06-30", 2.5))
  })
  local <- withr::local_tempdir()
  id <- "FPF-ALLQHF_GAVN10_LEVERAGERATIO_AVERAGE"
  expect_equal(sync_local_ofr_data(id, "hfm", from = "2025-01-01", local_path = local)$n_rows, 2L)
  expect_equal(get_local_ofr_data(id, "hfm", local)$value, c(NA_real_, 2.5))
})

test_that("TIC returns only selected series and keeps source units", {
  record <- list(source_id = "test", observations = list(list("2026-03-01", "4.5")),
                 metadata = list(title = "Test", units = "Millions of Dollars",
                                 additional = list(geography = list(name = "Japan"))))
  payload <- list(series = list(record), transmissionDt = "2026-05-01 00:00:00")
  result <- .parse_tic_cslt(payload, "test")
  expect_equal(result$value, 4.5)
  expect_equal(result$unit, "Millions of Dollars")
  expect_error(.parse_tic_cslt(payload, "absent"), "Unknown")
})

test_that("N-PORT preserves reporting period, fund series, and accession", {
  raw <- charToRaw(paste0(
    '<edgarSubmission xmlns="http://www.sec.gov/edgar/nport">',
    '<headerData><submissionType>NPORT-P/A</submissionType></headerData>',
    '<formData><genInfo><repPdDate>2026-03-31</repPdDate><seriesId>S000000001</seriesId></genInfo>',
    '<invstOrSecs><invstOrSec><name>Issuer</name><cusip>001234567</cusip>',
    '<valUSD>120.5</valUSD></invstOrSec></invstOrSecs></formData></edgarSubmission>'
  ))
  testthat::local_mocked_bindings(.sec_get_raw = function(url, ...) raw)
  local <- withr::local_tempdir()
  accession <- "0001410368-26-064978"
  cfg <- list(user_agent = "Fixture test@example.com")
  expect_true(sync_local_sec_nport_data("861929", accession, local_path = local, config = cfg)$updated)
  rows <- get_local_sec_nport_data("861929", accession, local)
  expect_equal(rows$form, "NPORT-P/A")
  expect_equal(rows$report_date, as.Date("2026-03-31"))
  expect_equal(rows$series_id, "S000000001")
  expect_equal(rows$cusip, "001234567")
  expect_equal(rows$value_usd, 120.5)
})
