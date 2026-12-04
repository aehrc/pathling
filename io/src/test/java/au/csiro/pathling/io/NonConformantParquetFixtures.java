/*
 * Copyright © 2018-2026 Commonwealth Scientific and Industrial Research
 * Organisation (CSIRO) ABN 41 687 119 230.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package au.csiro.pathling.io;

import jakarta.annotation.Nonnull;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;

/**
 * The tables of the shared non-conformant corpus that only a writer other than Pathling's ingest
 * can produce: stored schemas that do not comply, invalid values with and without annotations, and
 * null positions with and without primitive metadata. Each method gives the content of one table in
 * the caller's session, for the caller to write in the kind of storage it tests.
 *
 * <p>Each table is parsed from JSON rows with an explicit schema, so that its schema is exactly the
 * one given. A field of a row that the schema does not hold is ignored, which is how one set of
 * rows serves a variant with annotations or metadata and one without.
 */
public final class NonConformantParquetFixtures {

  @Nonnull
  private static final String ANNOTATED_DATE = "STRUCT<__start: TIMESTAMP, __end: TIMESTAMP>";

  @Nonnull
  private static final String EXTENSIONS = "ARRAY<STRUCT<url: STRING, valueString: STRING>>";

  @Nonnull
  private static final String METADATA = "STRUCT<id: STRING, extension: " + EXTENSIONS + ">";

  /** The annotations of a decimal and a Quantity, as Pathling stores them. */
  @Nonnull
  private static final String ANNOTATED_QUANTITY =
      "STRUCT<value: STRING, _value: STRUCT<__numeric: DECIMAL(38,6)>, __canonical_code: STRING,"
          + " __canonical_value_exact: STRUCT<value: DECIMAL(38,0), scale: INT>>";

  /** The extension that the metadata groups of the rows carry. */
  @Nonnull
  private static final String EXTENSION =
      "{\"url\": \"http://example.org/note\", \"valueString\": \"x\"}";

  private NonConformantParquetFixtures() {}

  /** Returns Patients with {@code multipleBirthInteger} stored as {@code bigint} (US1 10). */
  @Nonnull
  public static Dataset<Row> multipleBirthIntegerAsLong(@Nonnull final SparkSession spark) {
    return table(
        spark,
        "resourceType STRING, id STRING, multipleBirthInteger BIGINT",
        "{\"resourceType\": \"Patient\", \"id\": \"p1\", \"multipleBirthInteger\": 2}");
  }

  /**
   * Returns Patients with an extension's {@code valueDecimal} stored as a Parquet decimal (US1 10).
   */
  @Nonnull
  public static Dataset<Row> decimalAsParquetDecimal(@Nonnull final SparkSession spark) {
    return table(
        spark,
        "resourceType STRING, id STRING, extension ARRAY<STRUCT<url: STRING, valueDecimal:"
            + " DECIMAL(10,2)>>",
        "{\"resourceType\": \"Patient\", \"id\": \"p1\", \"extension\": [{\"url\":"
            + " \"http://example.org/weight\", \"valueDecimal\": 1.50}]}");
  }

  /** Returns Patients with a top-level {@code _rescued_data} column (US1 10). */
  @Nonnull
  public static Dataset<Row> rescuedDataColumn(@Nonnull final SparkSession spark) {
    return table(
        spark,
        "resourceType STRING, id STRING, gender STRING, _rescued_data STRING",
        "{\"resourceType\": \"Patient\", \"id\": \"p1\", \"gender\": \"male\", \"_rescued_data\":"
            + " \"{\\\"extra\\\": 1}\"}");
  }

  /** Returns Patients holding only some of the fields of the layout (US1 11). */
  @Nonnull
  public static Dataset<Row> layoutSubset(@Nonnull final SparkSession spark) {
    return table(
        spark,
        "resourceType STRING, id STRING, gender STRING",
        "{\"resourceType\": \"Patient\", \"id\": \"p1\", \"gender\": \"female\"}");
  }

  /** Returns Observations with a {@code __numeric} annotation stored as a string (US1 12). */
  @Nonnull
  public static Dataset<Row> numericAnnotationAsString(@Nonnull final SparkSession spark) {
    return table(
        spark,
        "resourceType STRING, id STRING, valueQuantity STRUCT<value: STRING, _value:"
            + " STRUCT<__numeric: STRING>>",
        "{\"resourceType\": \"Observation\", \"id\": \"o1\", \"valueQuantity\": {\"value\":"
            + " \"1.5\", \"_value\": {\"__numeric\": \"1.5\"}}}");
  }

  /** Returns Observations with an unknown annotation {@code __foo} beside {@code __numeric}. */
  @Nonnull
  public static Dataset<Row> unknownAnnotation(@Nonnull final SparkSession spark) {
    return table(
        spark,
        "resourceType STRING, id STRING, valueQuantity STRUCT<value: STRING, _value:"
            + " STRUCT<__numeric: DECIMAL(38,6), __foo: STRING>>",
        "{\"resourceType\": \"Observation\", \"id\": \"o1\", \"valueQuantity\": {\"value\":"
            + " \"1.5\", \"_value\": {\"__numeric\": 1.5, \"__foo\": \"bar\"}}}");
  }

  /**
   * Returns Patients with the invalid {@code birthDate} {@code 2020-02-30} ({@code p1}) and the
   * valid {@code 2000-01-01} ({@code p2}). Annotated, each carries the range annotations Pathling
   * computes, written as null literals for the invalid date (US5).
   */
  @Nonnull
  public static Dataset<Row> invalidPatients(
      @Nonnull final SparkSession spark, final boolean annotated) {
    return table(
        spark,
        "resourceType STRING, id STRING, birthDate STRING"
            + (annotated ? ", _birthDate " + ANNOTATED_DATE : ""),
        "{\"resourceType\": \"Patient\", \"id\": \"p1\", \"birthDate\": \"2020-02-30\","
            + " \"_birthDate\": {\"__start\": null, \"__end\": null}}",
        "{\"resourceType\": \"Patient\", \"id\": \"p2\", \"birthDate\": \"2000-01-01\","
            + " \"_birthDate\": {\"__start\": \"2000-01-01T00:00:00Z\", \"__end\":"
            + " \"2000-01-01T23:59:59.999999Z\"}}");
  }

  /**
   * Returns Observations with invalid values and decimals (US5): an invalid timed dateTime, instant
   * and time ({@code o1}); the decimal {@code abc} ({@code o2}); the valid decimal {@code 1.50}
   * ({@code o3}); a valid decimal beyond {@code DECIMAL(38,6)} ({@code o4}); and the decimals
   * {@code 1.5} and {@code abc} in two components ({@code o5}). Annotated, each carries the
   * annotations Pathling computes, null where a value is invalid or out of range.
   */
  @Nonnull
  public static Dataset<Row> invalidObservations(
      @Nonnull final SparkSession spark, final boolean annotated) {
    final String quantity = annotated ? ANNOTATED_QUANTITY : "STRUCT<value: STRING>";
    final String range = annotated ? " " + ANNOTATED_DATE + "," : "";
    return table(
        spark,
        "resourceType STRING, id STRING, effectiveDateTime STRING,"
            + (annotated ? " _effectiveDateTime" + range : "")
            + " issued STRING,"
            + (annotated ? " _issued" + range : "")
            + " valueTime STRING, valueQuantity "
            + quantity
            + ", component ARRAY<STRUCT<valueQuantity: "
            + quantity
            + ">>",
        "{\"resourceType\": \"Observation\", \"id\": \"o1\", \"effectiveDateTime\":"
            + " \"2020-01-01T25:00\", \"_effectiveDateTime\": {\"__start\": null, \"__end\": null},"
            + " \"issued\": \"2020-13-01T10:00:00Z\", \"_issued\": {\"__start\": null, \"__end\":"
            + " null}, \"valueTime\": \"25:61:00\"}",
        "{\"resourceType\": \"Observation\", \"id\": \"o2\", \"valueQuantity\": {\"value\":"
            + " \"abc\", \"_value\": {\"__numeric\": null}}}",
        "{\"resourceType\": \"Observation\", \"id\": \"o3\", \"valueQuantity\": {\"value\":"
            + " \"1.50\", \"_value\": {\"__numeric\": 1.5}}}",
        "{\"resourceType\": \"Observation\", \"id\": \"o4\", \"valueQuantity\": {\"value\":"
            + " \"123456789012345678901234567890123.5\", \"_value\": {\"__numeric\": null}}}",
        "{\"resourceType\": \"Observation\", \"id\": \"o5\", \"component\": [{\"valueQuantity\":"
            + " {\"value\": \"1.5\", \"_value\": {\"__numeric\": 1.5}}}, {\"valueQuantity\":"
            + " {\"value\": \"abc\", \"_value\": {\"__numeric\": null}}}]}");
  }

  /**
   * Returns Patients whose valid {@code birthDate} {@code 2000-01-01} has range annotations that
   * are null ({@code n1}) or that disagree with it, giving 1990-01-01 ({@code n2}) (FR-016).
   */
  @Nonnull
  public static Dataset<Row> annotationsAtOdds(@Nonnull final SparkSession spark) {
    return table(
        spark,
        "resourceType STRING, id STRING, birthDate STRING, _birthDate " + ANNOTATED_DATE,
        "{\"resourceType\": \"Patient\", \"id\": \"n1\", \"birthDate\": \"2000-01-01\","
            + " \"_birthDate\": {\"__start\": null, \"__end\": null}}",
        "{\"resourceType\": \"Patient\", \"id\": \"n2\", \"birthDate\": \"2000-01-01\","
            + " \"_birthDate\": {\"__start\": \"1990-01-01T00:00:00Z\", \"__end\":"
            + " \"1990-01-01T23:59:59.999999Z\"}}");
  }

  /**
   * Returns Patients with null positions (US4), with or without the {@code _given} metadata groups:
   * {@code given} of {@code ["Ann", null, "Peter"]} ({@code a1}); {@code [null, "Bob"]} with one
   * extension at the null ({@code a2}), with an id and an extension at the null and an id at {@code
   * "Bob"} ({@code a3}), and with an empty extension array at the null ({@code a4}); null items in
   * {@code name}, {@code maritalStatus.coding}, {@code contact.telecom} and {@code meta.profile}
   * ({@code a5}); an extension with a null item ({@code a6}); and one string and one boolean
   * extension ({@code a7}).
   */
  @Nonnull
  public static Dataset<Row> nullPositions(
      @Nonnull final SparkSession spark, final boolean metadata) {
    return table(
        spark,
        "resourceType STRING, id STRING, meta STRUCT<profile: ARRAY<STRING>>, extension"
            + " ARRAY<STRUCT<url: STRING, valueBoolean: BOOLEAN, valueString: STRING>>, name"
            + " ARRAY<STRUCT<family: STRING, given: ARRAY<STRING>"
            + (metadata ? ", _given: ARRAY<" + METADATA + ">" : "")
            + ">>, maritalStatus STRUCT<coding: ARRAY<STRUCT<code: STRING>>>, contact"
            + " ARRAY<STRUCT<telecom: ARRAY<STRUCT<value: STRING>>>>",
        "{\"resourceType\": \"Patient\", \"id\": \"a1\", \"name\": [{\"given\": [\"Ann\", null,"
            + " \"Peter\"], \"_given\": [{\"id\": \"g0\"}, null, {\"id\": \"g2\"}]}]}",
        "{\"resourceType\": \"Patient\", \"id\": \"a2\", \"name\": [{\"given\": [null, \"Bob\"],"
            + " \"_given\": [{\"extension\": ["
            + EXTENSION
            + "]}, null]}]}",
        "{\"resourceType\": \"Patient\", \"id\": \"a3\", \"name\": [{\"given\": [null, \"Bob\"],"
            + " \"_given\": [{\"id\": \"g0\", \"extension\": ["
            + EXTENSION
            + "]}, {\"id\": \"g1\"}]}]}",
        "{\"resourceType\": \"Patient\", \"id\": \"a4\", \"name\": [{\"given\": [null, \"Bob\"],"
            + " \"_given\": [{\"extension\": []}, null]}]}",
        "{\"resourceType\": \"Patient\", \"id\": \"a5\", \"meta\": {\"profile\": [\"http://a\","
            + " null]}, \"name\": [{\"family\": \"A\"}, null], \"maritalStatus\": {\"coding\":"
            + " [{\"code\": \"M\"}, null]}, \"contact\": [{\"telecom\": [{\"value\": \"555\"},"
            + " null]}]}",
        "{\"resourceType\": \"Patient\", \"id\": \"a6\", \"extension\": [{\"url\": \"u\","
            + " \"valueString\": \"s\"}, null]}",
        "{\"resourceType\": \"Patient\", \"id\": \"a7\", \"extension\": [{\"url\": \"s\","
            + " \"valueString\": \"s\"}, {\"url\": \"b\", \"valueBoolean\": true}]}");
  }

  /**
   * Returns Observations with repeating dates in {@code effectiveTiming.event}, with or without the
   * {@code _event} metadata groups: {@code 2020-13-45}, {@code 2020-13-45}, {@code abc}, two nulls
   * each backed by an extension, and {@code 2020-01-01} ({@code d1}); {@code 2020-01-01} and {@code
   * 2020-02-30} ({@code d2}); and an invalid timed value twice beside a valid one ({@code d3}).
   */
  @Nonnull
  public static Dataset<Row> dateArrays(@Nonnull final SparkSession spark, final boolean metadata) {
    return table(
        spark,
        "resourceType STRING, id STRING, effectiveTiming STRUCT<event: ARRAY<STRING>"
            + (metadata ? ", _event: ARRAY<" + METADATA + ">" : "")
            + ">",
        "{\"resourceType\": \"Observation\", \"id\": \"d1\", \"effectiveTiming\": {\"event\":"
            + " [\"2020-13-45\", \"2020-13-45\", \"abc\", null, null, \"2020-01-01\"], \"_event\":"
            + " [null, null, null, {\"extension\": ["
            + EXTENSION
            + "]}, {\"extension\": ["
            + EXTENSION
            + "]}, null]}}",
        "{\"resourceType\": \"Observation\", \"id\": \"d2\", \"effectiveTiming\": {\"event\":"
            + " [\"2020-01-01\", \"2020-02-30\"]}}",
        "{\"resourceType\": \"Observation\", \"id\": \"d3\", \"effectiveTiming\": {\"event\":"
            + " [\"2020-01-01T25:00\", \"2020-01-01T25:00\", \"2020-01-01T10:00:00Z\"]}}");
  }

  @Nonnull
  private static Dataset<Row> table(
      @Nonnull final SparkSession spark,
      @Nonnull final String schema,
      @Nonnull final String... rows) {
    return spark
        .read()
        .schema(StructType.fromDDL(schema))
        .option("mode", "FAILFAST")
        .json(spark.createDataset(List.of(rows), Encoders.STRING()));
  }
}
