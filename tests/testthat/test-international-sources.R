test_that("new SDMX seeds preserve dimensions and format repeat-sync bounds", {
  registry <- get_sdmx_registry(system.file(
    "extdata", "config", "sdmx_series_registry.json", package = "investdatar"
  ))
  seeds <- registry[registry$provider %in% c("adb", "imf_sdmx")]
  expect_equal(nrow(seeds), 2L)
  requests <- list()
  testthat::local_mocked_bindings(.http_request = function(method, url, query, ...) {
    requests[[length(requests) + 1L]] <<- list(url = url, query = query)
    csv <- if (grepl("kidb.adb.org", url, fixed = TRUE)) {
      paste(
        "FREQ,INDICATOR,ECONOMY_CODE,COUNTERPART_AREA,CURRENCY,TIME_PERIOD,OBS_VALUE",
        "A,XG_FOB_USD,PHI,JPN,USD,2025,123",
        "A,XG_FOB_USD,PHI,SIN,USD,2025,456", sep = "\n"
      )
    } else {
      paste(
        "ACTION,COUNTRY,INDICATOR,FXR_CURRENCY,TYPE_OF_TRANSFORMATION,FREQUENCY,TIME_PERIOD,OBS_VALUE",
        "R,,,,,,,",
        "R,G001,AFXRA,CI_USD,SHRO_PT,Q,2026-Q2,56.7",
        "R,G001,AFXRA,CI_EUR,SHRO_PT,Q,2026-Q2,20.3", sep = "\n"
      )
    }
    list(content = charToRaw(csv))
  })
  local_path <- withr::local_tempdir()
  first <- sync_all_sdmx_registry_data(seeds, local_path = local_path)
  second <- sync_all_sdmx_registry_data(seeds, local_path = local_path)
  expect_equal(first$n_new_rows, c(2L, 2L))
  expect_equal(second$n_new_rows, c(0L, 0L))
  expect_match(requests[[2L]]$url, "/data/dataflow/IMF.STA/COFER/7.0.1/", fixed = TRUE)
  expect_identical(requests[[3L]]$query$startPeriod, "2024")
  expect_identical(requests[[4L]]$query[["c[TIME_PERIOD]"]], "ge:2026-Q1")
  expect_true(all(!is.na(get_local_sdmx_data(seeds$series_id[[2L]], local_path)$date)))
})

test_that("OECD confidence seed is bounded and explicitly opt-in", {
  registry <- get_sdmx_registry(system.file(
    "extdata", "config", "sdmx_series_registry.json", package = "investdatar"
  ))
  row <- registry[registry$series_id == "oecd_manufacturing_business_confidence"]
  expect_identical(row$active, FALSE)
  expect_identical(row$key, "USA+DEU+JPN.M.BCICP...AA...H")
  testthat::local_mocked_bindings(.http_request = function(method, url, query, ...) {
    expect_match(url, row$key, fixed = TRUE)
    expect_identical(query$dimensionAtObservation, "AllDimensions")
    expect_false("dimension_at_observation" %in% names(query))
    expect_identical(query$format, "csvfile")
    list(content = charToRaw(paste(
      "REF_AREA,MEASURE,UNIT_MEASURE,ADJUSTMENT,TIME_PERIOD,OBS_VALUE",
      "JPN,BCICP,IX,AA,2026-01,101", sep = "\n"
    )))
  })
  row[["active"]] <- TRUE
  result <- sync_all_sdmx_registry_data(row, local_path = withr::local_tempdir())
  expect_identical(result$n_new_rows, 1L)
})

test_that("QEDS pages the expected source and preserves quarterly observation keys", {
  pages <- integer()
  testthat::local_mocked_bindings(.http_get_json = function(url, query) {
    pages <<- c(pages, query$page)
    expect_identical(query$source, "22")
    date <- c("2025Q4", "2025Q3")[[query$page]]
    jsonlite::fromJSON(sprintf(
      '[{"page":%d,"pages":2,"total":2,"sourceid":"22"},[{"indicator":{"id":"DT.DOD.DECT.CD.AR.US","value":"Total external debt"},"country":{"id":"PHL"},"date":"%s","value":10}]]',
      query$page, date
    ))
  })
  result <- get_source_data_qeds("22", "PHL", "DT.DOD.DECT.CD.AR.US", from = "2025-Q4", page_size = 1L)
  expect_equal(pages, 1:2)
  expect_identical(result$source_id, "22")
  expect_identical(result$date, as.Date("2025-10-01"))
})

test_that("UN Comtrade retains classification and rejects non-unique aggregate rows", {
  result <- data.frame(
    reporterCode = 36L, partnerCode = 392L, cmdCode = "2601", flowCode = "X",
    period = "2024", freqCode = "A", partner2Code = 0L, customsCode = "C00",
    motCode = 0L, primaryValue = 123, classificationCode = "H6"
  )
  testthat::local_mocked_bindings(.http_get_json = function(url, query) {
    expect_match(url, "/preview/C/A/HS", fixed = TRUE)
    expect_identical(query$period, "2024")
    list(count = nrow(result), data = result)
  })
  rows <- get_source_data_comtrade(36L, 392L, "2601", "X", "2024")
  expect_identical(rows$classificationCode, "H6")
  expect_equal(rows$value, 123)
  result <- rbind(result, result)
  expect_error(get_source_data_comtrade(36L, 392L, "2601", "X", "2024"), "Non-unique")
})
