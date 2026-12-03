test_that("endpoint access defaults and local overrides merge field by field", {
  defaults <- get_endpoint_access(config = list(), endpoint_ids = c("sdmx.oecd", "custom"))
  expect_identical(defaults$vpn, c("restricted", "unknown"))
  expect_identical(defaults$hk, c("unknown", "unknown"))
  effective <- get_endpoint_access(config = list(EndpointAccess = list(
    sdmx.oecd = list(hk = "allowed"), custom = list(china = "restricted")
  )), endpoint_ids = c("custom", "sdmx.oecd"))
  expect_identical(effective$endpoint_id, c("custom", "sdmx.oecd"))
  expect_identical(effective$china, c("restricted", "unknown"))
  expect_identical(effective$vpn, c("unknown", "restricted"))
  expect_identical(effective$hk, c("unknown", "allowed"))
  expect_equal(nrow(get_endpoint_access(config = list(), endpoint_ids = character())), 0L)
})

test_that("endpoint access refuses malformed overrides", {
  for (entry in list(list(hk = TRUE), list(hk = "china"), list(HK = "allowed"),
                     list(hk = NULL), list(hk = "allowed", hk = "unknown"),
                     "allowed")) {
    expect_error(get_endpoint_access(list(EndpointAccess = list(fred = entry))),
                 "Invalid EndpointAccess entry for fred")
  }
  expect_error(get_endpoint_access(list(EndpointAccess = list(list(hk = "allowed")))),
               "mapping keyed by endpoint ID")
})

test_that("Census Trade YAML resolves independently of Census credentials", {
  cfg <- list(Census = list(api_key = "test"), CensusTrade = list(data_path = tempdir()))
  expect_identical(get_source_data_path("census_trade", config = cfg),
                   normalizePath(tempdir(), winslash = "/"))
  expect_identical(get_source_config("census_trade", config = list()), list())
})
