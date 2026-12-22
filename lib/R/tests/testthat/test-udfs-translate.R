test_that("translate", {
  spark <- def_spark()
  pc <- def_pathling_context(spark)

  df <- spark %>% to_sdf(
    id = c("id-1", "id-2", "id-3"),
    code = c(
      snomed_coding_row("368529001"),
      loinc_coding_row("55915-3"),
      NA
    )
  )

  result_df <- df %>%
    select_expr(
      id,
      result = !!tx_translate(code, "http://snomed.info/sct?fhir_cm=100")
    )

  expect_equal(
    sdf_collect(result_df),
    tibble::tibble(
      id = c("id-1", "id-2", "id-3"),
      result = list(
        list(snomed_coding_result("368529002")),
        list(),
        NA
      )
    )
  )

  result_df <- df %>%
    select_expr(
      id,
      result = !!tx_translate(
        code,
        "http://snomed.info/sct?fhir_cm=100",
        equivalences = c("equivalent", "relatedto")
      )
    )

  expect_equal(
    sdf_collect(result_df),
    tibble::tibble(
      id = c("id-1", "id-2", "id-3"),
      result = list(
        list(snomed_coding_result("368529002"), loinc_coding_result("55916-3")),
        list(),
        NA
      )
    )
  )

  result_df <- df %>%
    select_expr(
      id,
      result = !!tx_translate(
        code,
        "http://snomed.info/sct?fhir_cm=100",
        equivalences = c("equivalent", "relatedto"),
        target = LOINC_URI
      )
    )

  expect_equal(
    sdf_collect(result_df),
    tibble::tibble(
      id = c("id-1", "id-2", "id-3"),
      result = list(
        list(loinc_coding_result("55916-3")),
        list(),
        NA
      )
    )
  )

  result_df <- df %>%
    select_expr(
      id,
      result = !!tx_translate(
        code,
        "http://snomed.info/sct?fhir_cm=200",
        equivalences = c("equivalent", "relatedto")
      )
    )

  expect_equal(
    sdf_collect(result_df),
    tibble::tibble(
      id = c("id-1", "id-2", "id-3"),
      result = list(
        list(),
        list(),
        NA
      )
    )
  )

  result_df <- df %>%
    head(1) %>%
    select_expr(
      id,
      result = !!tx_translate(
        !!tx_to_coding("55915-3", LOINC_URI),
        "http://snomed.info/sct?fhir_cm=200",
        reverse = TRUE,
        equivalences = "relatedto"
      )
    )

  expect_equal(
    sdf_collect(result_df),
    tibble::tibble(
      id = "id-1",
      result = list(
        list(snomed_coding_result("368529002"))
      )
    )
  )
})

test_that("tx_to_coding and tx_translate results have the System Coding fields", {
  spark <- def_spark()
  pc <- def_pathling_context(spark)

  result_df <- spark %>%
    sdf_len(1) %>%
    select_expr(
      coding = !!tx_to_coding("368529001", SNOMED_URI),
      translation = !!tx_translate(
        !!tx_to_coding("368529001", SNOMED_URI),
        "http://snomed.info/sct?fhir_cm=100"
      )
    )

  # Only the field names matter here, so the field types are removed.
  schema <- result_df %>%
    spark_dataframe() %>%
    invoke("schema") %>%
    invoke("catalogString")
  fields <- "struct<system,version,code,display>"
  expect_equal(
    gsub(":(string|void)", "", schema),
    sprintf("struct<coding:%s,translation:array<%s>>", fields, fields)
  )
})
