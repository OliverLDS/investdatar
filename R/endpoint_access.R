.endpoint_access_fields <- c("china", "vpn", "hk")
.endpoint_access_values <- c("allowed", "restricted", "unknown")

.validate_endpoint_access <- function(entries) {
  if (is.null(entries)) return(list())
  ids <- names(entries)
  if (!is.list(entries) || (length(entries) && is.null(ids)) ||
      anyDuplicated(ids) || anyNA(ids) ||
      any(!grepl("^[a-z][a-z0-9_.-]*$", ids))) {
    stop("EndpointAccess must be a mapping keyed by endpoint ID.", call. = FALSE)
  }
  for (id in ids) {
    row <- entries[[id]]
    fields <- names(row)
    if (!is.list(row) || (length(row) && is.null(fields)) ||
        anyDuplicated(fields) || !all(fields %in% .endpoint_access_fields) ||
        !all(vapply(row, function(x) is.character(x) && length(x) == 1L &&
          x %in% .endpoint_access_values, logical(1)))) {
      stop("Invalid EndpointAccess entry for ", id,
           ". Use china, vpn, or hk with allowed, restricted, or unknown.", call. = FALSE)
    }
  }
  entries
}

#' Read Endpoint Access Settings
#'
#' Merge packaged defaults with field-level overrides under `EndpointAccess`
#' in the runtime YAML. The `china` field means mainland China, `hk` means
#' Hong Kong, and `vpn` means VPN egress. Settings are advisory and have no
#' effect on Investdatar requests, routing, or synchronization.
#'
#' @param config Optional parsed package configuration. When omitted, use the
#'   loaded configuration or the file specified by `INVESTDATAR_CONFIG`.
#'   If neither is set, return packaged defaults.
#' @param endpoint_ids Optional vector of endpoint IDs to return in order.
#'   Unregistered IDs return `unknown` in every access column.
#' @return A data.frame with columns `endpoint_id`, `china`, `vpn`, and
#'   `hk`. Access values are `allowed`, `restricted`, or `unknown`.
#' @export
get_endpoint_access <- function(config = NULL, endpoint_ids = NULL) {
  if (is.null(config)) {
    config <- if (is.null(getOption("investdatar.config")) &&
                  !nzchar(Sys.getenv("INVESTDATAR_CONFIG"))) list() else
      get_investdatar_config()
  }
  if (!is.list(config)) stop("config must be a configuration list.", call. = FALSE)
  path <- system.file("extdata", "config", "endpoint_access.json", package = "investdatar")
  defaults <- .validate_endpoint_access(jsonlite::read_json(path))
  overrides <- .validate_endpoint_access(config[["EndpointAccess"]])
  if (is.null(endpoint_ids)) endpoint_ids <- union(names(defaults), names(overrides))
  if (!is.character(endpoint_ids) || anyNA(endpoint_ids) || any(!nzchar(endpoint_ids))) {
    stop("endpoint_ids must contain nonempty endpoint IDs.", call. = FALSE)
  }
  out <- data.frame(endpoint_id = endpoint_ids, stringsAsFactors = FALSE)
  for (field in .endpoint_access_fields) {
    out[[field]] <- vapply(endpoint_ids, function(id) {
      overrides[[id]][[field]] %||% defaults[[id]][[field]] %||% "unknown"
    }, character(1), USE.NAMES = FALSE)
  }
  out
}
