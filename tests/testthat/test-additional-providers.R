test_that("BOJ preserves missing observations and interprets quarterly periods", {
  cursors <- character()
  testthat::local_mocked_bindings(.http_get_json = function(url, query) {
    cursor <- query$startPosition %||% ""
    cursors <<- c(cursors, cursor)
    jsonlite::fromJSON(if (!nzchar(cursor)) {
      '{"STATUS":200,"NEXTPOSITION":"2","RESULTSET":[{"SERIES_CODE":"test","FREQUENCY":"QUARTERLY","NAME_OF_TIME_SERIES":"Tankan","UNIT":"points","VALUES":{"SURVEY_DATES":[202501,202502],"VALUES":[8,null]}}]}'
    } else {
      '{"STATUS":200,"NEXTPOSITION":null,"RESULTSET":[{"SERIES_CODE":"test","FREQUENCY":"QUARTERLY","NAME_OF_TIME_SERIES":"Tankan","UNIT":"points","VALUES":{"SURVEY_DATES":[202503],"VALUES":[9]}}]}'
    })
  })
  result <- get_source_data_boj("CO", "test", from = "202501")
  expect_identical(cursors, c("", "2"))
  expect_identical(result$date, as.Date(c("2025-01-01", "2025-04-01", "2025-07-01")))
  expect_equal(result$value, c(8, NA, 9))
})

test_that("HKMA stops at the requested boundary and preserves balance columns", {
  offsets <- numeric()
  testthat::local_mocked_bindings(.http_get_json = function(url, query) {
    offsets <<- c(offsets, query$offset)
    days <- as.Date("2026-10-10") - query$offset - 0:1
    list(header = list(success = TRUE), result = list(records = data.frame(
      end_of_date = as.character(days), aggr_balance_bf_disc_win = 50,
      aggr_balance_af_disc_win = 51, outstanding_efbn = 120
    )))
  })
  result <- get_source_data_hkma("monetary_base", "2026-10-08", "2026-10-09", page_size = 2L)
  expect_equal(offsets, c(0, 2))
  expect_equal(result$date, as.Date(c("2026-10-08", "2026-10-09")))
  expect_equal(result$aggr_balance_af_disc_win, c(51, 51))
})

test_that("FDIC pages by report date and keeps certificates and units", {
  offsets <- numeric()
  testthat::local_mocked_bindings(.http_get_json = function(url, query) {
    offsets <<- c(offsets, query$offset)
    expect_match(query$filters, "CERT:628", fixed = TRUE)
    date <- c("20250331", "20250630")[query$offset + 1L]
    list(meta = list(total = 2L), data = list(data = data.frame(
      CERT = 628L, REPDTE = date, ASSET = 40, DEP = 30, EQ = 10
    )))
  })
  local_path <- withr::local_tempdir()
  synced <- sync_local_fdic_data("628", to = "2025-06-30", local_path = local_path, page_size = 1L)
  rows <- get_local_fdic_data("628", local_path)
  expect_equal(synced$n_new_rows, 2L)
  expect_equal(offsets, c(0, 1))
  expect_equal(rows$date, as.Date(c("2025-03-31", "2025-06-30")))
  expect_identical(unique(rows$unit), "thousands of USD")
})

test_that("Census trade scopes annual queries and maps the monthly trade measure", {
  periods <- character()
  testthat::local_mocked_bindings(.http_request = function(method, url, query, ...) {
    periods <<- c(periods, query$time)
    expect_match(url, "/imports/hs", fixed = TRUE)
    expect_identical(query$get, "GEN_VAL_MO")
    expect_identical(query$I_COMMODITY, "8542")
    expect_identical(query$CTY_CODE, "5830")
    fixture <- if (query$time == "2025-12") {
      '[["GEN_VAL_MO","time","CTY_CODE","I_COMMODITY"],["111","2025-12","5830","8542"]]'
    } else {
      '[["GEN_VAL_MO","time","CTY_CODE","I_COMMODITY"],["222","2026-01","5830","8542"]]'
    }
    list(status_code = 200L, content = charToRaw(fixture))
  })
  config <- list(api_key = "fixture")
  rows <- get_source_data_census_trade("imports", "5830", "8542", "2025-12", "2026-02", config)
  expect_identical(periods, c("2025-12", "from 2026-01 to 2026-02"))
  expect_equal(rows$value, c(111, 222))
  expect_identical(unique(rows$measure), "GEN_VAL_MO")
})

test_that("Census trade records a safe HTTP error and preserves its cache", {
  local_path <- withr::local_tempdir()
  registry <- data.table::data.table(series_id = "fixture", direction = "exports",
    country_code = "1220", commodity_code = "88", start = "2025-12")
  file <- file.path(local_path, "fixture.rds")
  saveRDS(data.table::data.table(direction = "exports", country_code = "1220",
    commodity_code = "88", date = as.Date("2025-12-01"), value = 5), file)
  original <- tools::md5sum(file)
  testthat::local_mocked_bindings(.http_request = function(...) {
    stop(structure(list(message = "HTTP 403, key=fixture-secret", status_code = 403L, call = NULL),
                   class = c("investdatar_http_error", "error", "condition")))
  })
  out <- sync_all_census_trade_registry_data(registry, "2025-12",
    list(api_key = "fixture-secret"), local_path)
  expect_identical(out$status, "error")
  expect_identical(out$http_status, 403L)
  expect_identical(out$error_message, "Census trade returned HTTP 403.")
  expect_identical(tools::md5sum(file), original)
})

test_that("Census trade identifies the Invalid Key redirect after an HTTP 200", {
  testthat::local_mocked_bindings(.http_request = function(...) {
    list(status_code = 200L, url = "https://api.census.gov/data/invalid_key.html",
         content = charToRaw("<html><title>Invalid Key</title></html>"))
  })
  expect_error(
    get_source_data_census_trade("imports", "5830", "8542", "2025-12", "2025-12",
                                  list(api_key = "fixture")),
    "Census rejected the API key", class = "investdatar_census_key_error"
  )
})
