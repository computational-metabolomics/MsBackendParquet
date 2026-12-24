# Validation of written manifests against the specification's JSON Schema.
#
# The schemas live in the mzstack-spec repository, not in this package. They
# are found through the `MZSTACK_SPEC_SCHEMAS` environment variable, or else
# in an `mzstack-spec/schemas` directory beside any parent of the test
# directory. Tests that need them skip when neither is there, or when
# jsonvalidate (a Suggests) is not installed.

#' The spec's schema `name`, or `NA` when it cannot be found.
#'
#' @noRd
.spec_schema_file <- function(name = "manifest.schema.json") {
    env <- Sys.getenv("MZSTACK_SPEC_SCHEMAS")
    if (nzchar(env) && file.exists(file.path(env, name)))
        return(file.path(env, name))
    d <- normalizePath(getwd(), mustWork = FALSE)
    repeat {
        f <- file.path(d, "mzstack-spec", "schemas", name)
        if (file.exists(f))
            return(f)
        up <- dirname(d)
        if (identical(up, d))
            return(NA_character_)
        d <- up
    }
}

#' Skip unless the manifest schema and a Draft 2020-12 validator are at hand.
#'
#' @noRd
.skip_without_manifest_schema <- function() {
    testthat::skip_if_not_installed("jsonvalidate")
    if (is.na(.spec_schema_file()))
        testthat::skip(paste("mzstack-spec/schemas not found; set",
                             "MZSTACK_SPEC_SCHEMAS"))
}

#' Validate a dataset's `mzStack.json` against manifest.schema.json.
#'
#' @return a `data.frame` with one row per error: `instancePath`, `keyword`,
#'     `missing` (the missing property of a `required` error) and `message`.
#'     No rows when the manifest is valid.
#'
#' @noRd
.manifest_schema_errors <- function(ds) {
    v <- suppressWarnings(
        jsonvalidate::json_schema$new(.spec_schema_file(), engine = "ajv"))
    json <- paste(readLines(file.path(ds, "mzStack.json"), warn = FALSE),
                  collapse = "\n")
    ok <- v$validate(json, verbose = TRUE)
    e <- attr(ok, "errors")
    if (isTRUE(ok) || is.null(e) || !NROW(e))
        return(data.frame(instancePath = character(), keyword = character(),
                          missing = character(), message = character()))
    data.frame(instancePath = e$instancePath, keyword = e$keyword,
               missing = e$params$missingProperty %||% NA_character_,
               message = e$message)
}
