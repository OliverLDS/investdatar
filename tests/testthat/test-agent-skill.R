test_that("the installed skill resolves its documented public APIs", {
  path <- system.file("agent-skills", "investdatar", "SKILL.md", package = "investdatar")
  expect_true(file.exists(path))
  lines <- readLines(path, warn = FALSE)
  delim <- which(lines == "---")
  expect_equal(delim[1L], 1L)
  metadata <- yaml::yaml.load(paste(lines[seq.int(2L, delim[2L] - 1L)], collapse = "\n"))
  expect_identical(metadata$name, "investdatar")
  expect_true(nzchar(metadata$description))
  body <- paste(lines[-seq_len(delim[2L])], collapse = "\n")
  mentions <- regmatches(body, gregexpr("investdatar::[a-zA-Z0-9_]+", body))[[1L]]
  expect_gt(length(mentions), 0L)
  expect_true(all(sub("investdatar::", "", mentions) %in% getNamespaceExports("investdatar")))
})
