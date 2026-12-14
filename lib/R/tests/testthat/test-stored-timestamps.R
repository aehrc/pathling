#  Copyright © 2018-2026 Commonwealth Scientific and Industrial Research
#  Organisation (CSIRO) ABN 41 687 119 230.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

# The range annotations must be stored at microseconds, as the Parquet on FHIR
# layout requires, when the connection the user supplied writes timestamps as
# INT96.

# Sets INT96 as the Parquet timestamp type of the shared test connection, as a
# user's own connection would have it, and returns a function that restores the
# previous setting. The connection is shared by every test, so it is neither
# created with its own settings nor disconnected here.
set_int96 <- function(spark) {
  conf <- spark %>%
    sparklyr::spark_session() %>%
    sparklyr::invoke("conf")
  key <- "spark.sql.parquet.outputTimestampType"
  previous <- conf %>% sparklyr::invoke("get", key)
  conf %>% sparklyr::invoke("set", key, "INT96")
  function() conf %>% sparklyr::invoke("set", key, previous)
}

# Lists the Parquet files of a resource type that a sink wrote to a directory,
# whether as files or as the files within a table directory.
parquet_files <- function(root, resource) {
  files <- list.files(root, pattern = "\\.parquet$", recursive = TRUE)
  files <- files[startsWith(files, resource)]
  file.path(root, files)
}

# Reads the schema of a Parquet file from its footer, as a message type string,
# using the Parquet library that Spark bundles.
footer_schema <- function(spark, file) {
  conf <- spark %>%
    sparklyr::spark_context() %>%
    sparklyr::invoke("hadoopConfiguration")
  path <- sparklyr::invoke_new(spark, "org.apache.hadoop.fs.Path", paste0("file:", file))
  input <- sparklyr::invoke_static(
    spark, "org.apache.parquet.hadoop.util.HadoopInputFile", "fromPath", path, conf
  )
  reader <- sparklyr::invoke_static(
    spark, "org.apache.parquet.hadoop.ParquetFileReader", "open", input
  )
  on.exit(sparklyr::invoke(reader, "close"))
  reader %>%
    sparklyr::invoke("getFooter") %>%
    sparklyr::invoke("getFileMetaData") %>%
    sparklyr::invoke("getSchema") %>%
    sparklyr::invoke("toString")
}

# Returns the lines of a schema that declare range annotation leaf columns.
range_leaves <- function(schema) {
  lines <- trimws(strsplit(schema, "\n")[[1]])
  lines[grepl(" __(start|end)[ ;]", lines)]
}

expect_micros <- function(leaves) {
  expect_gt(length(leaves), 0)
  expect_true(all(startsWith(leaves, "optional int64 ")))
  expect_true(all(grepl("(TIMESTAMP(MICROS,true))", leaves, fixed = TRUE)))
}

test_that("a plain Spark write from the connection stores INT96", {
  spark <- def_spark()
  restore <- set_int96(spark)
  on.exit(restore(), add = TRUE)

  path <- file.path(tempdir(), "int96-control")
  spark %>%
    sparklyr::sdf_sql("SELECT TIMESTAMP '2020-01-01 00:00:00' AS `__start`") %>%
    sparklyr::spark_write_parquet(path, mode = "overwrite")

  leaves <- range_leaves(footer_schema(spark, parquet_files(path, "")[[1]]))
  expect_length(leaves, 1)
  expect_match(leaves, "^(optional|required) int96 ")
})

test_that("the sinks store the range annotations at microseconds", {
  spark <- def_spark()
  restore <- set_int96(spark)
  on.exit(restore(), add = TRUE)
  pc <- pathling_connect(spark = spark)

  parquet_dir <- file.path(tempdir(), "stored-parquet")
  delta_dir <- file.path(tempdir(), "stored-delta")
  data_source <- pc %>% pathling_read_ndjson(test_path("testdata", "ndjson"))
  data_source %>% ds_write_parquet(parquet_dir)
  data_source %>% ds_write_delta(delta_dir)

  for (root in c(parquet_dir, delta_dir)) {
    for (resource in c("Patient", "Condition")) {
      files <- parquet_files(root, resource)
      expect_gt(length(files), 0)
      for (file in files) {
        expect_micros(range_leaves(footer_schema(spark, file)))
      }
    }
  }

  # The connection keeps the setting that the user supplied.
  setting <- spark %>%
    sparklyr::spark_session() %>%
    sparklyr::invoke("conf") %>%
    sparklyr::invoke("get", "spark.sql.parquet.outputTimestampType")
  expect_equal(setting, "INT96")
})
