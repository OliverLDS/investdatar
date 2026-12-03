test_that("household credit discovers only official workbooks and labels the score-model break", {
  html <- paste(
    '<a href="/medialibrary/interactives/householdcredit/data/xls/hhd_c_report_2025q4.xlsx">old</a>',
    '<a href="/medialibrary/interactives/householdcredit/data/xls/hhd_c_report_2026q1.xlsx">new</a>',
    '<a href="https://example.test/medialibrary/interactives/householdcredit/data/xls/hhd_c_report_2099q4.xlsx">no</a>'
  )
  expect_match(.nyfed_hhd_url(html), "newyorkfed.org/.+2026q1\\.xlsx$")
  spec <- .nyfed_hhd_tables[2L, ]
  raw <- data.frame(
    a = c("Mortgage Origination Volume by Riskscore", "Billions of $", "Contents", NA, "25:Q4", "26:Q1"),
    b = c(NA, NA, NA, "<620", "12", "13"),
    c = c(NA, NA, NA, "TOTAL", "20", "21")
  )
  result <- .nyfed_hhd_sheet(raw, spec)
  expect_equal(result$credit_score_model[result$category == "<620"],
               c("Equifax Risk Score 3.0", "VantageScore 4.0"))
  expect_true(all(is.na(result$credit_score_model[result$category == "TOTAL"])))
  expect_identical(result$unit[[1L]], "billions of USD")
  expect_error(.nyfed_hhd_sheet(raw, .nyfed_hhd_tables[1L, ]), "Unexpected")
})

test_that("DFA retains wealth groups, revisions, and cache on bad releases", {
  raw <- .published_csv(paste("Date,Category,Net worth,Assets,Liabilities,Home mortgages,Consumer credit",
    "2025:Q1,Next9,90,100,10,8,2", "2025:Q1,Bottom50,2,8,6,3,3", sep = "\n"))
  testthat::local_mocked_bindings(get_source_data_dfa = function(...) {
    out <- .parse_dfa_levels(raw)
    data.table::setattr(out, "archive_md5", "fixture")
    out
  })
  path <- withr::local_tempdir()
  first <- sync_local_dfa_data(path)
  expect_equal(first$n_new_rows, 2L)
  expect_identical(get_latest_sync_run("dfa", path)$params$archive_md5, "fixture")
  expect_false(sync_local_dfa_data(path)$updated)
  raw[["Net worth"]][1L] <- 92
  revised <- sync_local_dfa_data(path)
  expect_true(revised$updated)
  expect_equal(revised$n_new_rows, 0L)
  expect_identical(get_local_dfa_data(path)$unit[[1L]], "millions of USD")
  file <- file.path(path, "wealth_levels.rds")
  before <- tools::md5sum(file)
  raw <- rbind(raw, raw[1L])
  expect_error(sync_local_dfa_data(path), "duplicate observation")
  expect_identical(tools::md5sum(file), before)
  expect_false(is_sync_run_successful(get_latest_sync_run("dfa", path)))
})

test_that("BEA national requests are scoped by table, frequency and years", {
  seen <- NULL
  testthat::local_mocked_bindings(.http_get_json = function(url, query) {
    seen <<- query
    suffix <- if (query$Frequency == "Q") "Q1" else "M2"
    codes <- if (query$Frequency == "Q") c("A191RX", "A192RX") else c("DGOERG", "DGOERG")
    list(BEAAPI = list(Results = list(Data = data.frame(
      TableName = query$TableName, SeriesCode = codes, LineNumber = c("1", "2"),
      LineDescription = c("Example total", "Example component"), TimePeriod = paste0("2025", suffix),
      METRIC_NAME = "Level", CL_UNIT = "Published units", UNIT_MULT = "9", DataValue = c("1,234.5", "(NA)")
    ))))
  })
  config <- list(api_key = "fixture")
  x <- get_source_data_bea_national("real_gdp_components", 2025L, config)
  expect_identical(seen$datasetname, "NIPA")
  expect_identical(seen$TableName, "T10106")
  expect_identical(seen$Year, "2025")
  expect_equal(x$value, c(1234.5, NA_real_))
  expect_equal(x$unit_multiplier, c(9, 9))
  expect_identical(x$value_status, c(NA_character_, "(NA)"))
  y <- get_source_data_bea_national("pce_price_detail", 2025L, config)
  expect_identical(seen$datasetname, "NIUnderlyingDetail")
  expect_identical(seen$TableName, "U20404")
  expect_equal(y$date[[1L]], as.Date("2025-02-01"))
  expect_identical(unique(y$metric), "Level")
  expect_identical(y$series_code, c("DGOERG", "DGOERG"))
  expect_identical(y$line_number, c("1", "2"))
  path <- withr::local_tempdir()
  expect_equal(sync_local_bea_national_data("pce_price_detail", 2025L, config, path)$n_new_rows, 2L)
  expect_equal(nrow(get_local_bea_national_data("pce_price_detail", path)), 2L)
  expect_equal(sync_local_bea_national_data("pce_price_detail", 2025L, config, path)$n_new_rows, 0L)
  expect_error(get_source_data_bea_national("pce_price_detail", 2024L, config), "outside")
  expect_error(get_source_data_bea_national("pce_price_detail", 2000:2025, config), "up to 15")
})

test_that("FHFA keeps distinct monthly and quarterly purchase-only index variants", {
  raw <- .published_csv(paste(
    "hpi_type,hpi_flavor,frequency,level,place_name,place_id,yr,period,index_nsa,index_sa",
    "traditional,purchase-only,monthly,USA or Census Division,United States,USA,2025,1,110,111",
    "traditional,purchase-only,quarterly,MSA,Example metro,00123,2025,1,120,",
    "traditional,all-transactions,quarterly,MSA,Example metro,00123,2025,1,220,221",
    sep = "\n"), col_classes = c(place_id = "character"))
  x <- .parse_fhfa_hpi(raw)
  expect_equal(nrow(x), 2L)
  expect_identical(x$period, c("2025-01", "2025-Q1"))
  expect_identical(x$place_id, c("USA", "00123"))
  expect_equal(x$index_sa, c(111, NA_real_))
  expect_error(.parse_fhfa_hpi(rbind(raw, raw[1L])), "duplicate observation")
})

test_that("Econvitals separates target, issue, actual release, and first print", {
  data <- .published_csv(paste(
    "record,target_month,stage,estimated_at,bea_release_date,core,core_first_print",
    "r1,2026-01,post_cpi,2026-02-10T12:00-05:00,2026-02-28,0.3,0.28",
    "r2,2026-01,post_ppi,2026-02-15T12:00-05:00,2026-02-28,0.2,0.28",
    sep = "\n"))
  x <- .parse_econvitals_history(data, "pce", .econvitals_spec("pce"))
  expect_equal(x$date, rep(as.Date("2026-01-01"), 2L))
  expect_equal(x$forecast_at[1L], as.POSIXct("2026-02-10 17:00:00", tz = "UTC"))
  expect_equal(x$actual_release_date, rep(as.Date("2026-02-28"), 2L))
  expect_identical(unique(x$actual_vintage), "BEA first print")
  expect_identical(unique(x$record_type), "live")
  expect_error(get_source_data_econvitals("cpi-tracking-backtest"), "Unknown")
  expect_error(.parse_econvitals_history(rbind(data, data[1L]), "pce", .econvitals_spec("pce")), "duplicate")
  data[["estimated_at"]][1L] <- "2026-02-28T12:00-05:00"
  expect_error(.parse_econvitals_history(data, "pce", .econvitals_spec("pce")), "ordering")
})

test_that("standalone panel aliases resolve without affecting existing source configuration", {
  cfg <- list(NYFed = list(data_path = "markets"), NYFedHouseholdCredit = list(data_path = "credit"),
              BEA = list(api_key = "separate"), BEANational = list(data_path = "national"))
  expect_identical(get_source_config("nyfed_household_credit", cfg)$data_path, "credit")
  expect_identical(get_source_config("nyfed", cfg)$data_path, "markets")
  expect_identical(get_source_config("bea_national", cfg)$data_path, "national")
  expect_identical(get_source_config("bea", cfg)$api_key, "separate")
})
