# Reading HUPO-PSI mzPeak archives.
#
# An mzPeak archive holds ONE mass spectrometry run. It is either a plain
# directory or an uncompressed ZIP containing:
#
#   mzpeak_index.json          lists every other member and says what it holds
#   spectra_metadata.parquet   one row per spectrum
#   spectra_metadata_*.parquet side tables (scans, precursors, selected ions)
#                              referencing the spectrum row by `source_index`
#   spectra_data.parquet       profile signal, ONE ROW PER DATA POINT
#   spectra_peaks.parquet      centroid signal, same shape
#
# Members are resolved through `mzpeak_index.json` by what they *contain*
# (`entity_type` + `data_kind`), never by file name: the specification is
# explicit that a reader must not depend on member names other than the index
# itself.

.MZPEAK_INDEX_FILE <- "mzpeak_index.json"

# Signal layouts. `point` stores one row per data point and is what this
# package reads. `chunk` packs a spectrum into delta- or Numpress-encoded
# blocks, which needs a decoder we do not have yet.
.MZPEAK_LAYOUTS <- c("point", "chunk")

#' @noRd
.mzpeak_index_path <- function(dir) {
    file.path(dir, .MZPEAK_INDEX_FILE)
}

#' Is `dir` an unpacked mzPeak archive?
#'
#' Cheap enough to call in a loop: one `file.exists()`.
#'
#' @noRd
.mzpeak_is_archive <- function(dir) {
    length(dir) == 1L && dir.exists(dir) &&
        file.exists(.mzpeak_index_path(dir))
}

#' Parse an archive's `mzpeak_index.json`.
#'
#' @param dir `character(1)` path to the unpacked archive directory.
#'
#' @return `list` with elements `files` (a `data.frame` with one row per
#'     member) and `metadata` (the archive-level metadata object, carrying
#'     `version`, `cv_list`, `run`, `file_description` and friends).
#'
#' @noRd
.mzpeak_read_index <- function(dir) {
    fl <- .mzpeak_index_path(dir)
    if (!file.exists(fl))
        mzstackError("archive",
                     "'", dir, "' is not an mzPeak archive: no ",
                     .MZPEAK_INDEX_FILE, ".")
    idx <- tryCatch(
        jsonlite::fromJSON(fl, simplifyVector = TRUE,
                           simplifyDataFrame = TRUE),
        error = function(e)
            mzstackError("archive",
                         "Could not parse '", fl, "': ", conditionMessage(e)))
    if (!is.list(idx) || is.null(idx$files))
        mzstackError("archive",
                     "'", fl, "' has no 'files' member.")
    files <- idx$files
    if (!is.data.frame(files))
        files <- as.data.frame(files, stringsAsFactors = FALSE)
    if (!all(c("name", "entity_type", "data_kind") %in% colnames(files)))
        mzstackError("archive",
                     "'", fl, "' entries must have 'name', 'entity_type' and ",
                     "'data_kind'.")
    idx$files <- files
    idx
}

#' Normalise an `entity_type` / `data_kind` token.
#'
#' The specification writes these inconsistently; the prose tables use
#' `data arrays` and `wavelength spectrum` while the JSON examples use
#' `data_arrays` and `wavelength_spectrum`. Both mean the same thing, so
#' compare on a canonical form rather than on the literal string.
#'
#' @noRd
.mzpeak_token <- function(x) {
    gsub("[^a-z0-9]+", "_", tolower(as.character(x)))
}

#' Resolve archive members by what they contain.
#'
#' @param idx parsed index, as returned by `.mzpeak_read_index()`.
#'
#' @param entity_type `character(1)`, e.g. `"spectrum"`.
#'
#' @param data_kind `character(1)`, e.g. `"metadata"` or `"data_arrays"`.
#'
#' @return `character` with the matching member names (relative to the
#'     archive root); empty when the archive has no such member, which is
#'     legal: an archive may omit chromatograms, centroids, or any facet.
#'
#' @noRd
.mzpeak_member <- function(idx, entity_type, data_kind) {
    f <- idx$files
    keep <- .mzpeak_token(f$entity_type) == .mzpeak_token(entity_type) &
        .mzpeak_token(f$data_kind) == .mzpeak_token(data_kind)
    keep[is.na(keep)] <- FALSE
    as.character(f$name[keep])
}

#' Absolute path of a single archive member, or `NA_character_`.
#'
#' Errors when the index names a member that is not on disk: a conformant
#' archive must reference only present files, and silently ignoring the
#' mismatch would surface later as a confusing SQL error.
#'
#' @noRd
.mzpeak_member_path <- function(dir, idx, entity_type, data_kind) {
    nm <- .mzpeak_member(idx, entity_type, data_kind)
    if (!length(nm))
        return(NA_character_)
    p <- file.path(dir, nm[1L])
    if (!file.exists(p))
        mzstackError("archive",
                     "'", .MZPEAK_INDEX_FILE, "' of '", dir, "' lists '",
                     nm[1L], "' but the file does not exist.")
    p
}

#' Column names and types of a Parquet file.
#'
#' @return `data.frame` with `column_name` and `column_type`.
#'
#' @noRd
.mzpeak_columns <- function(file) {
    con <- .duckdb_con()
    res <- DBI::dbGetQuery(con, paste0(
        "DESCRIBE SELECT * FROM read_parquet(",
        DBI::dbQuoteString(con, file), ")"))
    res[, c("column_name", "column_type"), drop = FALSE]
}

#' Value of one Parquet footer metadata key, or `NA_character_`.
#'
#' Parquet files carry a small map of string keys to string values at the
#' end of the file. mzPeak uses it for the *array index*: a JSON description
#' of what each signal column actually is (m/z or intensity, its unit, its
#' data type, and how it was encoded).
#'
#' @noRd
.mzpeak_kv_value <- function(file, key) {
    con <- .duckdb_con()
    res <- tryCatch(
        DBI::dbGetQuery(con, paste0(
            "SELECT decode(value) AS v FROM parquet_kv_metadata(",
            DBI::dbQuoteString(con, file), ") WHERE decode(key) = ",
            DBI::dbQuoteString(con, key))),
        error = function(e) NULL)
    if (is.null(res) || !nrow(res))
        return(NA_character_)
    as.character(res$v[1L])
}

#' Signal layout of a data/peaks file: `"point"`, `"chunk"` or `NA`.
#'
#' Read from the array index in the Parquet footer, whose `prefix` names the
#' layout. Falls back to checking the schema when the footer is absent or
#' unparseable, because a top-level `point` / `chunk` group is itself a
#' reliable signal.
#'
#' @noRd
.mzpeak_layout <- function(file, entity_type = "spectrum") {
    key <- paste0(.mzpeak_token(entity_type), "_array_index")
    raw <- .mzpeak_kv_value(file, key)
    if (!is.na(raw)) {
        ai <- tryCatch(jsonlite::fromJSON(raw, simplifyVector = TRUE),
                       error = function(e) NULL)
        pre <- ai$prefix
        if (length(pre) == 1L && !is.na(pre) && nzchar(pre)) {
            pre <- .mzpeak_token(pre)
            if (pre %in% .MZPEAK_LAYOUTS)
                return(pre)
        }
    }
    cols <- .mzpeak_token(.mzpeak_columns(file)$column_name)
    if (any(cols == "chunk") || any(grepl("_chunk_", cols, fixed = TRUE)))
        return("chunk")
    if (any(cols == "point") || any(cols == "mz"))
        return("point")
    NA_character_
}

# Controlled-vocabulary terms naming the two arrays every spectrum has.
.MS_MZ_ARRAY <- "MS:1000514"
.MS_INTENSITY_ARRAY <- "MS:1000515"

#' The array index of a signal file, as a `data.frame`.
#'
#' This is mzPeak's description of what each signal column *is*, i.e., which one
#' holds m/z, which holds intensity, in what unit, encoded how. A conformant
#' reader is required to resolve arrays through it rather than by guessing
#' from column names.
#'
#' @return `data.frame` with at least `path` and `array_type`, or a zero-row
#'     frame when the file carries no array index.
#'
#' @noRd
.mzpeak_array_index <- function(file, entity_type = "spectrum") {
    empty <- data.frame(path = character(), array_type = character(),
                        array_name = character(), buffer_format = character(),
                        buffer_priority = character(), unit = character(),
                        stringsAsFactors = FALSE)
    key <- paste0(.mzpeak_token(entity_type), "_array_index")
    raw <- .mzpeak_kv_value(file, key)
    if (is.na(raw))
        return(empty)
    ai <- tryCatch(jsonlite::fromJSON(raw, simplifyVector = TRUE,
                                      simplifyDataFrame = TRUE),
                   error = function(e) NULL)
    e <- ai$entries
    if (is.null(e) || !NROW(e))
        return(empty)
    if (!is.data.frame(e))
        e <- as.data.frame(e, stringsAsFactors = FALSE)
    col <- function(nm) if (nm %in% colnames(e)) as.character(e[[nm]])
                        else rep(NA_character_, nrow(e))
    data.frame(path = col("path"), array_type = col("array_type"),
               array_name = col("array_name"),
               buffer_format = col("buffer_format"),
               buffer_priority = col("buffer_priority"),
               unit = col("unit"), stringsAsFactors = FALSE)
}

# Tokens Parquet inserts to express repetition. They are part of the
# physical path but not of the logical one, and mzPeak's own `path`
# convention omits them ("delimited at nesting levels by '.', omitting
# [list, item|element] tokens").
.PARQUET_STRUCTURAL <- c("list", "element", "item")

# How DuckDB joins the tokens of a nested column path in `path_in_schema`.
.PATH_SEP <- ",\\s*"

#' Turn a Parquet leaf path into a DuckDB expression.
#'
#' `path` arrives as the token vector DuckDB reports, e.g.
#' `c("scan_windows", "list", "element", "scan_window_lower_limit")`.
#' A run of structural tokens becomes `[1]`: we take the first entry of a
#' repeated group, which is the flattening this index deliberately performs.
#'
#' `struct_extract()` is used rather than dotted syntax because a top-level
#' group named `point` would otherwise be ambiguous with a table alias.
#'
#' @noRd
.path_expr <- function(path) {
    expr <- NULL
    i <- 1L
    n <- length(path)
    while (i <= n) {
        if (path[i] %in% .PARQUET_STRUCTURAL) {
            while (i <= n && path[i] %in% .PARQUET_STRUCTURAL) i <- i + 1L
            expr <- paste0(expr, "[1]")
            next
        }
        expr <- if (is.null(expr)) .quote_ident(path[i])
                else paste0("struct_extract(", expr, ", '", path[i], "')")
        i <- i + 1L
    }
    expr
}

#' Every leaf column of a Parquet file, logical path and access expression.
#'
#' This is how the ingest step finds a column without assuming whether the
#' writer nested it. `isolation_window_target` may sit at the top level or
#' inside an `isolation_window` group; both appear here, and the caller
#' matches on the logical path.
#'
#' @return `data.frame` with `path` (dotted, structural tokens removed) and
#'     `expr` (SQL).
#'
#' @noRd
.mzpeak_leaf_paths <- function(file) {
    con <- .duckdb_con()
    # DuckDB reports a nested column's path as its tokens joined with ", "
    # -- `parquet_metadata.path_in_schema` is a VARCHAR, not a list, so the
    # separator is all we get. That is unambiguous here because mzPeak
    # column names are identifier-safe: the specification requires
    # non-identifier characters to be replaced with `_`, so no name can
    # contain a comma.
    res <- tryCatch(
        DBI::dbGetQuery(con, paste0(
            "SELECT DISTINCT path_in_schema AS p FROM parquet_metadata(",
            DBI::dbQuoteString(con, file), ")")),
        error = function(e) NULL)
    if (is.null(res) || !nrow(res))
        return(data.frame(path = character(), expr = character(),
                          stringsAsFactors = FALSE))
    paths <- strsplit(as.character(res$p), .PATH_SEP)
    data.frame(
        path = vapply(paths, function(p)
            paste(setdiff(p, .PARQUET_STRUCTURAL), collapse = "."),
            character(1)),
        expr = vapply(paths, .path_expr, character(1)),
        stringsAsFactors = FALSE)
}

#' SQL for the first leaf column matching any of `paths`, else `NULL`.
#'
#' Candidates are tried in order, so a caller can prefer the nested,
#' specification-shaped location and fall back to a flattened one.
#'
#' @noRd
.mzpeak_col_expr <- function(leaves, paths) {
    for (p in paths) {
        hit <- which(leaves$path == p)
        if (length(hit))
            return(leaves$expr[hit[1L]])
    }
    tail_of <- sub("^.*\\.", "", leaves$path)
    for (p in paths) {
        hit <- which(tail_of == sub("^.*\\.", "", p))
        if (length(hit))
            return(leaves$expr[hit[1L]])
    }
    NULL
}

#' Locate the index, m/z and intensity columns of a signal file.
#'
#' Resolution order follows the specification: the m/z and intensity columns
#' come from the array index by CV term, preferring the entry marked
#' `primary`. The entity index column is not in the array index; the
#' specification fixes its name (`spectrum_index` for spectra) and requires
#' it to be the first column of the layout group.
#'
#' Falls back to plain column names for files that carry no array index,
#' which the specification permits readers to reject but which is cheap to
#' tolerate.
#'
#' @return `list(index=, mz=, intensity=)` of SQL expressions.
#'
#' @noRd
.mzpeak_signal_columns <- function(file, entity_type = "spectrum") {
    leaves <- .mzpeak_leaf_paths(file)
    ai <- .mzpeak_array_index(file, entity_type)

    by_term <- function(term) {
        hit <- which(ai$array_type == term)
        if (!length(hit))
            return(NULL)
        # Several arrays may share a type (different units or precisions);
        # the writer marks the everyday one `primary`.
        prim <- hit[!is.na(ai$buffer_priority[hit]) &
                    ai$buffer_priority[hit] == "primary"]
        .mzpeak_col_expr(leaves, ai$path[if (length(prim)) prim[1L]
                                         else hit[1L]])
    }

    # The layout group, if the writer used one. The specification keeps that
    # node precisely so the layout is visible from the schema.
    prefix <- NA_character_
    top <- unique(sub("\\..*$", "", leaves$path))
    if (any(top %in% .MZPEAK_LAYOUTS))
        prefix <- top[top %in% .MZPEAK_LAYOUTS][1L]
    qualify <- function(nm)
        if (is.na(prefix)) nm else c(paste0(prefix, ".", nm), nm)

    idx_name <- paste0(.mzpeak_token(entity_type), "_index")
    list(index = .mzpeak_col_expr(leaves, qualify(idx_name)),
         # The array index is authoritative; names are the fallback for
         # files that carry none.
         mz = by_term(.MS_MZ_ARRAY) %||% .mzpeak_col_expr(leaves,
                                                          qualify("mz")),
         intensity = by_term(.MS_INTENSITY_ARRAY) %||%
             .mzpeak_col_expr(leaves, qualify("intensity")))
}

#' Validate that an archive is one this package can ingest.
#'
#' Returns a small `list` describing the archive, or stops with a message
#' that names the archive and the specific problem.
#'
#' @noRd
.mzpeak_validate <- function(dir) {
    idx <- .mzpeak_read_index(dir)
    meta <- .mzpeak_member_path(dir, idx, "spectrum", "metadata")
    if (is.na(meta))
        mzstackError("archive",
                     "Archive '", dir, "' has no spectrum metadata table.")
    profile <- .mzpeak_member_path(dir, idx, "spectrum", "data_arrays")
    centroid <- .mzpeak_member_path(dir, idx, "spectrum", "peaks")
    if (is.na(profile) && is.na(centroid))
        mzstackError("archive",
                     "Archive '", dir, "' has neither spectrum signal data ",
                     "nor peak data.")

    layout <- NA_character_
    for (sig in c(profile, centroid)) {
        if (is.na(sig)) next
        l <- .mzpeak_layout(sig)
        if (identical(l, "chunk"))
            mzstackError("archive",
                         "Archive '", dir, "' stores signal in the chunked ",
                         "layout, which MsBackendParquet cannot read yet. ",
                         "Only the point layout is supported.")
        if (is.na(layout)) layout <- l
    }
    if (is.na(layout))
        mzstackError("archive",
                     "Could not determine the signal layout of archive '",
                     dir, "'.")

    list(dir = dir,
         index = idx,
         metadata = meta,
         scans = .mzpeak_member_path(dir, idx, "spectrum", "scans"),
         precursors = .mzpeak_member_path(dir, idx, "spectrum", "precursors"),
         selected_ions = .mzpeak_member_path(dir, idx, "spectrum",
                                             "selected_ions"),
         profile = profile,
         centroid = centroid,
         layout = layout)
}

#' The archive's own run identifier, or `NA_character_`.
#'
#' @noRd
.mzpeak_run_id <- function(idx) {
    id <- idx$metadata$run$id
    if (length(id) != 1L || is.na(id) || !nzchar(id)) {
        return(NA_character_)
    }
    as.character(id)
}

#' Union of an archive's column mappings.
#'
#' Each entry ties a Parquet column to a controlled-vocabulary term, e.g.
#' `ms_level` to `MS:1000511`. We keep these so a later reader (or an export
#' back to mzPeak) can recover what a column means without guessing from its
#' name.
#'
#' @return `data.frame` with `file`, `path`, `name`, `accession`, `unit`.
#'
#' @noRd
.mzpeak_column_mapping <- function(idx) {
    f <- idx$files
    cm <- f$column_mapping
    empty <- data.frame(file = character(), path = character(),
                        name = character(), accession = character(),
                        unit = character(), stringsAsFactors = FALSE)
    if (is.null(cm))
        return(empty)
    out <- lapply(seq_len(nrow(f)), function(i) {
        m <- cm[[i]]
        if (is.null(m) || !NROW(m))
            return(NULL)
        if (!is.data.frame(m))
            m <- as.data.frame(m, stringsAsFactors = FALSE)
        col <- function(nm) if (nm %in% colnames(m))
            as.character(m[[nm]]) else rep(NA_character_, nrow(m))
        data.frame(file = as.character(f$name[i]),
                   path = col("path"), name = col("name"),
                   accession = col("accession"), unit = col("unit"),
                   stringsAsFactors = FALSE)
    })
    out <- do.call(rbind, out)
    if (is.null(out)) empty else out
}

#' Locate the archive inside a `.mzpeak` ZIP from its member names.
#'
#' A ZIP may store its members at the root or wrap them in a single top-level
#' directory; both are accepted, and a leading `./` on member names is
#' ignored. `.mzpeak_zip_index()` (the run id pre-check, D-076) and
#' `.mzpeak_unpack()` both locate the archive here, so the run id checked
#' before ingest writes anything is the one ingest records.
#'
#' @param members `character` member names, as `utils::unzip(list = TRUE)`
#'     lists them.
#'
#' @return `list` with `member`, the index's member name as stored, and
#'     `root`, the archive directory relative to where the ZIP unpacks (`""`
#'     for the root); `NULL` when there is no single index to find.
#'
#' @noRd
.mzpeak_zip_locate <- function(members) {
    rel <- sub("^(\\./)+", "", members)
    hit <- which(rel == .MZPEAK_INDEX_FILE)
    if (length(hit) != 1L)
        hit <- which(dirname(rel) != "." & !grepl("/", dirname(rel)) &
                     basename(rel) == .MZPEAK_INDEX_FILE)
    if (length(hit) != 1L)
        return(NULL)
    root <- dirname(rel[hit])
    list(member = members[hit], root = if (root == ".") "" else root)
}

#' The members of a `.mzpeak` ZIP, located with `.mzpeak_zip_locate()`.
#'
#' @noRd
.mzpeak_zip_root <- function(zipfile) {
    members <- tryCatch(
        utils::unzip(zipfile, list = TRUE)$Name,
        error = function(e)
            mzstackError("archive",
                         "Could not read '", zipfile, "' as a ZIP: ",
                         conditionMessage(e)))
    loc <- .mzpeak_zip_locate(members)
    if (is.null(loc))
        mzstackError("archive",
                     "No ", .MZPEAK_INDEX_FILE, " found in '", zipfile, "'.")
    loc
}

#' Unpack a `.mzpeak` ZIP into `dest`, returning the archive directory.
#'
#' mzPeak ZIPs store their members uncompressed, so this is a copy rather
#' than a decompression. Archives that are already directories are never
#' touched -- see `.ingest_archive()`.
#'
#' @noRd
.mzpeak_unpack <- function(zipfile, dest) {
    loc <- .mzpeak_zip_root(zipfile)
    if (!dir.exists(dest))
        dir.create(dest, recursive = TRUE)
    utils::unzip(zipfile, exdir = dest)
    dir <- if (nzchar(loc$root)) file.path(dest, loc$root) else dest
    if (!.mzpeak_is_archive(dir))
        mzstackError("archive",
                     "No ", .MZPEAK_INDEX_FILE, " found after unpacking '",
                     zipfile, "'.")
    dir
}

#' Read a `.mzpeak` ZIP's index without unpacking it into the dataset.
#'
#' Only `mzpeak_index.json` is extracted, into a temporary directory outside
#' the dataset, so the run id can be resolved and checked (D-076) before
#' ingest writes anything under the dataset (D-069).
#'
#' @return `list` with `index` (as `.mzpeak_read_index()` returns it) and
#'     `root`, as `.mzpeak_zip_locate()` returns it.
#'
#' @noRd
.mzpeak_zip_index <- function(zipfile) {
    loc <- .mzpeak_zip_root(zipfile)
    tmp <- tempfile("mzpeak-index-")
    on.exit(unlink(tmp, recursive = TRUE), add = TRUE)
    utils::unzip(zipfile, files = loc$member, exdir = tmp)
    dir <- if (nzchar(loc$root)) file.path(tmp, loc$root) else tmp
    list(index = .mzpeak_read_index(dir), root = loc$root)
}
