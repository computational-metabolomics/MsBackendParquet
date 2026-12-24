## The mzStack manifest, and the distinction it carries.
##
## Both dataset kinds keep their manifest at `<dataset>/mzStack.json`, so the
## file name says nothing about what the dataset holds. The kind is recorded
## *in* the manifest and everything routes on that. These tests pin that down,
## because getting it wrong sends a natively converted dataset into the mzPeak
## read path looking for archives that do not exist.

.native_dataset <- function(root, partitioning = character()) {
    sd <- S4Vectors::DataFrame(
        msLevel = c(1L, 1L, 2L), rtime = c(1, 2, 3),
        dataOrigin = c("file-a", "file-a", "file-b"))
    sd$mz <- IRanges::NumericList(c(100, 110), c(101, 111), c(102, 112),
                                  compress = FALSE)
    sd$intensity <- IRanges::NumericList(c(10, 20), c(11, 21), c(12, 22),
                                         compress = FALSE)
    path <- file.path(root, "native")
    backendInitialize(MsBackendParquet(), path = path, data = sd,
                      partitioning = partitioning)
}

test_that("a converted dataset is an mzStack dataset of kind native", {
    root <- tempfile()
    dir.create(root)
    be <- .native_dataset(root)
    path <- .path(be)

    expect_true(file.exists(file.path(path, "mzStack.json")))
    ## The sentinel that earlier versions wrote and never read is gone.
    expect_false(file.exists(file.path(path, "MsBackendParquet.json")))
    expect_true(.is_mzstack_dataset(path))
    expect_identical(.dataset_kind(path), "native")

    m <- .manifest_read(path)
    expect_identical(m$format, "mzStack")
    expect_identical(.semver_major(m$version), .semver_major(.MZSTACK_VERSION))
    ## One run per source file, blocks tiling 1..N in write order.
    expect_length(m$runs, 2L)
    expect_identical(.manifest_runs(m)$run_id, c("file-a", "file-b"))
    expect_identical(.manifest_runs(m)$n_spectra, c(2L, 1L))
    expect_identical(.manifest_runs(m)$uid_base, c(1L, 3L))
    expect_identical(.manifest_runs(m)$layout, rep("list", 2L))
    expect_identical(.manifest_n_spectra(m), 3L)
})

test_that("an mzPeak-backed dataset is an mzStack dataset of kind mzpeak", {
    root <- tempfile()
    dir.create(root)
    a <- file.path(root, "QC01")
    .make_mzpeak_archive(a, n = 4L, run_id = "QC01")
    ds <- file.path(root, "ds")
    createMzPeakDataset(a, path = ds, verbose = FALSE)

    expect_true(file.exists(file.path(ds, "mzStack.json")))
    expect_true(.is_mzstack_dataset(ds))
    expect_identical(.dataset_kind(ds), "mzpeak")
})

test_that("each kind reads its peaks from the right place", {
    root <- tempfile()
    dir.create(root)

    ## Native: peaks are list columns beside the metadata. If the kind were
    ## mis-detected this would go looking for mzPeak archives and fail.
    be <- .native_dataset(root)
    expect_equal(peaksData(be)[[1L]][, "mz"], c(100, 110))
    expect_equal(as.numeric(mz(be)[[3L]]), c(102, 112))

    ## mzPeak: peaks come from the archive, one row per data point.
    a <- file.path(root, "QC01")
    .make_mzpeak_archive(a, n = 4L, run_id = "QC01")
    ds <- file.path(root, "ds")
    createMzPeakDataset(a, path = ds, verbose = FALSE)
    be2 <- backendInitialize(MsBackendParquet(), path = ds)
    expect_equal(peaksData(be2)[[1L]][, "mz"], 100 + 1:4)
})

test_that("a dataset without a manifest is refused, not half-opened", {
    root <- tempfile()
    dir.create(root)
    be <- .native_dataset(root)

    ## A directory holding only `spectra/`, as written before mzStack naming.
    legacy <- file.path(root, "legacy")
    dir.create(file.path(legacy, "spectra"), recursive = TRUE)
    file.copy(list.files(.spectra_path(.path(be)), full.names = TRUE,
                         recursive = TRUE),
              file.path(legacy, "spectra"))

    expect_false(.is_mzstack_dataset(legacy))
    expect_error(backendInitialize(MsBackendParquet(), path = legacy),
                 "not an mzStack dataset")
    expect_error(backendInitialize(MsBackendParquet(), path = legacy),
                 "mzStack.json", fixed = TRUE)
    expect_error(backendInitialize(MsBackendParquet(), path = legacy),
                 "re-created")
    expect_error(backendInitialize(MsBackendParquet(), path = legacy),
                 class = "mzstack_format")
})

test_that("a manifest of a foreign format or major version is rejected", {
    root <- tempfile()
    dir.create(root)

    other <- file.path(root, "other")
    dir.create(other)
    writeLines(jsonlite::toJSON(
        list(format = "somethingElse", version = "0.1.0", generation = 1L,
             runs = list()), auto_unbox = TRUE),
        file.path(other, "mzStack.json"))
    expect_error(.manifest_read(other), "declares format")
    expect_error(.manifest_read(other), class = "mzstack_format")

    future <- file.path(root, "future")
    dir.create(future)
    writeLines(jsonlite::toJSON(
        list(format = "mzStack", version = "99.0.0", generation = 1L,
             runs = list()), auto_unbox = TRUE),
        file.path(future, "mzStack.json"))
    expect_error(.manifest_read(future), "mzStack version 99.0.0")
})

test_that("Hive partitioning survives a manifest round trip", {
    root <- tempfile()
    dir.create(root)
    be <- .native_dataset(root, partitioning = "msLevel")
    m <- .manifest_read(.path(be))
    ## Recorded under the on-disk (mzPeak) column name, against every run.
    expect_identical(.manifest_partitioning(m, "file-a"), "ms_level")
    expect_identical(.manifest_partitioning(m, "file-b"), "ms_level")
    ## and the dataset still reads back correctly
    expect_identical(length(be), 3L)
    expect_identical(length(filterDataOrigin(be, "file-a")), 2L)
})

test_that("no partitioning recorded means no partitioning key", {
    root <- tempfile()
    dir.create(root)
    be <- .native_dataset(root)
    expect_identical(.manifest_partitioning(.manifest_read(.path(be)),
                                            "file-a"), character())
})

test_that("projections are refused on a natively converted dataset", {
    root <- tempfile()
    dir.create(root)
    be <- .native_dataset(root)
    expect_error(buildProjection(.path(be), verbose = FALSE),
                 "built from mzPeak archives")
})

test_that("a mixed-kind manifest is rejected rather than guessed at", {
    root <- tempfile()
    dir.create(root)
    ds <- file.path(root, "mixed")
    dir.create(ds)
    m <- .manifest_add_run(.manifest_new(), "A", "mzpeak", "/tmp/a", 2L,
                           "point")
    m <- .manifest_add_run(m, "B", "native", "/tmp/b", 2L, "list")
    .manifest_write(ds, m)
    expect_error(.dataset_kind(ds), "mixes run kinds")
    expect_error(.dataset_kind(ds), class = "mzstack_format")
})

## [D-013] Each run entry carries every field that applies to it, among them
## `data_origins` ([D-017]) and `index` ([D-038]); manifest.schema.json makes
## both required. Arrays stay arrays when they hold one element.

.raw_runs <- function(path)
    jsonlite::fromJSON(file.path(path, "mzStack.json"),
                       simplifyVector = FALSE)$runs

test_that("[D-017] native run entries list their data origins in order", {
    root <- tempfile()
    dir.create(root)
    be <- .native_dataset(root)
    runs <- .raw_runs(.path(be))
    expect_identical(lapply(runs, `[[`, "data_origins"),
                     list(list("file-a"), list("file-b")))

    ## A run holding several origins lists each once, in order of first
    ## appearance, and leaves out a missing one.
    sd <- S4Vectors::DataFrame(
        msLevel = rep(1L, 4L), rtime = as.numeric(1:4),
        dataOrigin = c("b", NA, "a", "b"), run_id = rep("r1", 4L))
    sd$mz <- IRanges::NumericList(lapply(1:4, function(i) 100 + i),
                                  compress = FALSE)
    sd$intensity <- IRanges::NumericList(lapply(1:4, function(i) 10),
                                         compress = FALSE)
    path <- file.path(root, "mixed-origins")
    backendInitialize(MsBackendParquet(), path = path, data = sd)
    runs <- .raw_runs(path)
    expect_length(runs, 1L)
    expect_identical(runs[[1L]]$data_origins, list("b", "a"))
})

test_that("[D-013] [D-017] [D-038] mzPeak run entries carry index and data_origins", {
    root <- tempfile()
    dir.create(root)
    a <- file.path(root, "QC01")
    b <- file.path(root, "QC02")
    .make_mzpeak_archive(a, n = 4L, run_id = "QC01")
    .make_mzpeak_archive(b, n = 3L, run_id = "QC02")
    ds <- file.path(root, "ds")
    createMzPeakDataset(a, path = ds, verbose = FALSE)
    addMzPeakArchives(ds, b, verbose = FALSE)

    ## The fields manifest.schema.json requires of every run.
    required <- c("run_id", "kind", "n_spectra", "uid_base", "ingested_at",
                  "data_origins", "index", "signal")
    runs <- .raw_runs(ds)
    expect_length(runs, 2L)
    for (r in runs) {
        expect_true(all(required %in% names(r)), info = r$run_id)
        ## [D-038] The index file holds the run's rows, in the row groups
        ## named, counted from 0.
        expect_identical(r$index$path,
                         file.path("index", "spectra",
                                   paste0("run_id=", r$run_id),
                                   "part-0.parquet"))
        f <- file.path(ds, r$index$path)
        expect_true(file.exists(f))
        rdr <- arrow::ParquetFileReader$create(f)
        expect_identical(r$index$row_groups,
                         list(0L, as.integer(rdr$num_row_groups) - 1L))
        expect_identical(as.integer(rdr$num_rows), r$n_spectra)
        ## [D-017] One archive, one data origin: the value the view presents.
        expect_length(r$data_origins, 1L)
    }
    be <- backendInitialize(MsBackendParquet(), path = ds)
    expect_identical(unlist(lapply(runs, `[[`, "data_origins")),
                     unique(dataOrigin(be)))

    ## A rewrite of the manifest keeps both fields and their array shape.
    writeManifest(ds, readManifest(ds))
    expect_identical(lapply(.raw_runs(ds), `[`, c("data_origins", "index")),
                     lapply(runs, `[`, c("data_origins", "index")))
})

## Written manifests are validated against the specification's
## manifest.schema.json (Draft 2020-12), not only checked for key names: the
## schema also constrains each field's shape, e.g. `row_groups` as two
## non-negative integers and `data_origins` as an array of unique strings.

test_that("[D-013] [D-017] [D-038] written mzPeak manifests pass manifest.schema.json", {
    .skip_without_manifest_schema()
    root <- tempfile()
    dir.create(root)
    a <- file.path(root, "QC01")
    b <- file.path(root, "QC02")
    .make_mzpeak_archive(a, n = 4L, run_id = "QC01")
    .make_mzpeak_archive(b, n = 3L, run_id = "QC02", centroid = TRUE)
    ds <- file.path(root, "ds")
    createMzPeakDataset(a, path = ds, verbose = FALSE)
    expect_identical(nrow(.manifest_schema_errors(ds)), 0L)
    addMzPeakArchives(ds, b, verbose = FALSE)
    expect_identical(nrow(.manifest_schema_errors(ds)), 0L)
})

test_that("[D-017] native manifests pass manifest.schema.json but for the index [D-037] still owes", {
    ## Native datasets have no derived index yet ([D-037]), so their runs
    ## cannot name one ([D-038]). Every other field the schema constrains,
    ## `data_origins` among them, must already validate. When the native
    ## index lands, this test must expect no errors at all.
    .skip_without_manifest_schema()
    for (partitioning in list(character(), "msLevel")) {
        root <- tempfile()
        dir.create(root)
        ds <- .path(.native_dataset(root, partitioning = partitioning))
        e <- .manifest_schema_errors(ds)
        info <- paste(partitioning, collapse = ",")
        expect_identical(e$keyword, rep("required", 2L), info = info)
        expect_identical(e$missing, rep("index", 2L), info = info)
        expect_identical(e$instancePath, c("/runs/0", "/runs/1"),
                         info = info)
    }
})

test_that("[D-038] a run of no spectra has a null index and validates", {
    root <- tempfile()
    dir.create(root)
    a <- file.path(root, "EMPTY")
    b <- file.path(root, "QC01")
    .make_mzpeak_archive(a, n = 0L, run_id = "EMPTY")
    .make_mzpeak_archive(b, n = 3L, run_id = "QC01")
    ds <- file.path(root, "ds")
    createMzPeakDataset(a, path = ds, verbose = FALSE)
    addMzPeakArchives(ds, b, verbose = FALSE)
    runs <- .raw_runs(ds)
    r <- runs[[1L]]
    expect_identical(r$n_spectra, 0L)
    ## Written as null: the field is present, not left out, and names no
    ## row groups, since the run has no rows in any index file.
    expect_true("index" %in% names(r))
    expect_null(r$index)
    expect_identical(r$data_origins, list())
    expect_identical(runs[[2L]]$index$row_groups, list(0L, 0L))
    expect_true(grepl('"index": null',
                      paste(readLines(file.path(ds, "mzStack.json")),
                            collapse = "\n"), fixed = TRUE))
    ## A rewrite keeps the null.
    writeManifest(ds, readManifest(ds))
    expect_identical(.raw_runs(ds), runs)
    ## A file of no rows names no row groups.
    expect_null(.run_index_entry(ds, file.path(
        ds, "index", "spectra", "run_id=EMPTY", "part-0.parquet")))
    .skip_without_manifest_schema()
    expect_identical(nrow(.manifest_schema_errors(ds)), 0L)
})

test_that("[D-038] the index entry names the file the index build wrote", {
    root <- tempfile()
    dir.create(file.path(root, "index", "spectra", "blk"), recursive = TRUE)
    f <- file.path(root, "index", "spectra", "blk", "runs-0-3.parquet")
    arrow::write_parquet(data.frame(spectrum_id_ = 1:5), f,
                         chunk_size = 2L)
    e <- .run_index_entry(root, f)
    expect_identical(e$path, "index/spectra/blk/runs-0-3.parquet")
    expect_identical(e$row_groups, c(0L, 2L))
    ## A file outside the dataset cannot be named relative to it.
    out <- tempfile(fileext = ".parquet")
    arrow::write_parquet(data.frame(spectrum_id_ = 1L), out)
    expect_error(.run_index_entry(root, out), "not inside the dataset")
})

test_that("[D-017] data origins without spectrum_id_ to order them are a Format error", {
    root <- tempfile()
    dir.create(root)
    f <- file.path(root, "part-0.parquet")
    arrow::write_parquet(data.frame(data_origin = c("a", "b")), f)
    expect_error(.parquet_data_origins(f), class = "mzstack_format")
    ## No `data_origin` column at all: the spectra hold no origins.
    g <- file.path(root, "part-1.parquet")
    arrow::write_parquet(data.frame(spectrum_id_ = 1:2), g)
    expect_identical(.parquet_data_origins(g), character())
})
