#!/usr/bin/env Rscript

usage <- function() {
  cat(paste0("Usage: Rscript scripts/edit_endpoint_access.R [list | ",
             "set ID FIELD VALUE | reset ID FIELD]\n",
             "Uses INVESTDATAR_CONFIG. Fields: china, vpn, hk. ",
             "Values: allowed, restricted, unknown.\n"))
}

main <- function(args) {
  if (length(args) && args[[1L]] %in% c("-h", "--help")) return(usage())
  path <- normalizePath(Sys.getenv("INVESTDATAR_CONFIG"), mustWork = TRUE)
  lines <- readLines(path, warn = FALSE)
  parse <- function(x) tryCatch(yaml::yaml.load(paste(x, collapse = "\n")),
    error = function(e) stop("Could not parse INVESTDATAR_CONFIG YAML."))
  config <- parse(lines)
  settings <- investdatar::get_endpoint_access(config = config)
  if (!length(args) || identical(args, "list")) {
    print(settings, row.names = FALSE)
    return(invisible(NULL))
  }
  setting <- identical(args[[1L]], "set") && length(args) == 4L
  resetting <- identical(args[[1L]], "reset") && length(args) == 3L
  if (!setting && !resetting) stop("Use list, set ID FIELD VALUE, or reset ID FIELD.")
  id <- args[[2L]]
  field <- args[[3L]]
  if (!grepl("^[a-z][a-z0-9_.-]*$", id) || !field %in% c("china", "vpn", "hk")) {
    stop("Invalid endpoint ID or field.")
  }
  value <- if (setting) args[[4L]] else NULL
  if (setting && !value %in% c("allowed", "restricted", "unknown")) stop("Invalid access value.")
  overrides <- config[["EndpointAccess"]]
  if (!setting && is.null(overrides[[id]][[field]])) return(invisible(NULL))
  overrides[[id]][[field]] <- value
  if (!length(overrides[[id]])) overrides[[id]] <- NULL
  config[["EndpointAccess"]] <- if (length(overrides)) overrides else NULL

  section <- grep("^EndpointAccess[[:blank:]]*:", lines)
  expected_section <- "EndpointAccess" %in% names(parse(lines))
  if (length(section) != as.integer(expected_section) ||
      any(grepl("^(---|\\.\\.\\.)[[:blank:]]*(#.*)?$", lines))) {
    stop("Unsupported YAML layout. Edit EndpointAccess manually.")
  }
  first <- if (length(section)) section[[1L]] else length(lines) + 1L
  tail_lines <- lines[seq_along(lines) > first]
  next_key <- which(grepl("^[^[:space:]#]", tail_lines))[1L]
  if (is.na(next_key)) next_key <- length(tail_lines) + 1L
  old_section <- tail_lines[seq_along(tail_lines) < next_key]
  keep <- old_section[grepl("^[[:blank:]]*(#|$)", old_section)]
  header <- if (expected_section) lines[[first]] else ""
  if (grepl("#", header, fixed = TRUE)) keep <- c(sub("^[^#]*", "", header), keep)
  body <- if (length(overrides)) strsplit(yaml::as.yaml(
    list(EndpointAccess = overrides)), "\n", fixed = TRUE)[[1L]] else character()
  candidate <- c(lines[seq_along(lines) < first], body, keep,
                 tail_lines[seq_along(tail_lines) >= next_key])
  parsed <- parse(candidate)
  # Refuse unexpected changes, including YAML aliases that depend on the old section.
  if (!identical(parsed[setdiff(names(parsed), "EndpointAccess")],
                 config[setdiff(names(config), "EndpointAccess")]) ||
      !identical(parsed[["EndpointAccess"]], config[["EndpointAccess"]])) {
    stop("Could not safely edit the YAML. Edit EndpointAccess manually.")
  }
  updated <- investdatar::get_endpoint_access(config = parsed, endpoint_ids = id)
  tmp <- tempfile(".endpoint-access-", tmpdir = dirname(path))
  on.exit(unlink(tmp), add = TRUE)
  if (!file.create(tmp) || !Sys.chmod(tmp, mode = file.info(path)$mode)) {
    stop("Could not create a temporary file with the original permissions.")
  }
  writeLines(candidate, tmp, useBytes = TRUE)
  if (!identical(lines, readLines(path, warn = FALSE)) || !file.rename(tmp, path)) {
    stop("The YAML changed during editing or could not be written.")
  }
  print(updated, row.names = FALSE)
}

tryCatch(main(commandArgs(trailingOnly = TRUE)), error = function(e) {
  message(conditionMessage(e))
  quit(status = 1L)
})
