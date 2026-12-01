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

package au.csiro.pathling.fhirpath.column;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.utilities.SystemDecimal;
import jakarta.annotation.Nonnull;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests that a numeric annotation stored at a type other than the engine's System.Decimal is read
 * as System.Decimal, for a singular and a repeating decimal, nested and at the root (FR-022). A
 * traversed decimal is held as its text and its annotation, and its number is read through {@link
 * StoredDecimal#number}.
 *
 * <p>A value that the stored type holds exactly but System.Decimal does not is rounded, or is null
 * where it is out of range, as decoding its text would make it. No R4 element is a repeating
 * decimal, so the data is synthetic.
 */
@SpringBootUnitTest
class StoredNumericAnnotationTest {

  @Autowired SparkSession spark;

  @Nonnull
  static Stream<Arguments> cases() {
    return Stream.of(
        // Rounded to the six fractional digits System.Decimal holds.
        arguments("decimal(38,8)", "0.12345678", "0.123457"),
        // Beyond the 32 integer digits System.Decimal holds.
        arguments("decimal(38,0)", "1e33", null));
  }

  @ParameterizedTest
  @MethodSource("cases")
  void aSingularDecimalNested(
      @Nonnull final String type, @Nonnull final String text, final String expected) {
    final Dataset<Row> data =
        spark.sql(
            "SELECT named_struct('x', '"
                + text
                + "', '_x', named_struct('__numeric', "
                + stored(text, type)
                + ")) AS s");
    final ColumnRepresentation decimal =
        new DefaultRepresentation(data.col("s"))
            .traverse("x", Optional.of(FHIRDefinedType.DECIMAL), DataTypes.StringType);
    assertDecimals(data, decimal, false, expected, type);
  }

  @ParameterizedTest
  @MethodSource("cases")
  void aSingularDecimalAtTheRoot(
      @Nonnull final String type, @Nonnull final String text, final String expected) {
    final Dataset<Row> data =
        spark.sql(
            "SELECT 'r' AS id, '"
                + text
                + "' AS x, named_struct('__numeric', "
                + stored(text, type)
                + ") AS _x");
    final ColumnRepresentation decimal =
        ResourceRepresentation.withIdColumn()
            .traverse("x", Optional.of(FHIRDefinedType.DECIMAL), DataTypes.StringType);
    assertDecimals(data, decimal, false, expected, type);
  }

  @ParameterizedTest
  @MethodSource("cases")
  void aRepeatingDecimalNested(
      @Nonnull final String type, @Nonnull final String text, final String expected) {
    final Dataset<Row> data =
        spark.sql(
            "SELECT named_struct('x', array('2.5', '"
                + text
                + "'), '_x', array(named_struct('__numeric', "
                + stored("2.5", type)
                + "),"
                + " named_struct('__numeric', "
                + stored(text, type)
                + "))) AS s");
    final ColumnRepresentation decimals =
        new DefaultRepresentation(data.col("s"))
            .traverse(
                "x",
                Optional.of(FHIRDefinedType.DECIMAL),
                DataTypes.createArrayType(DataTypes.StringType));
    assertDecimals(data, decimals, true, expected, type);
  }

  @ParameterizedTest
  @MethodSource("cases")
  void aRepeatingDecimalAtTheRoot(
      @Nonnull final String type, @Nonnull final String text, final String expected) {
    final Dataset<Row> data =
        spark.sql(
            "SELECT 'r' AS id, array('2.5', '"
                + text
                + "') AS x, array(named_struct('__numeric', "
                + stored("2.5", type)
                + "),"
                + " named_struct('__numeric', "
                + stored(text, type)
                + ")) AS _x");
    final ColumnRepresentation decimals =
        ResourceRepresentation.withIdColumn()
            .traverse(
                "x",
                Optional.of(FHIRDefinedType.DECIMAL),
                DataTypes.createArrayType(DataTypes.StringType));
    assertDecimals(data, decimals, true, expected, type);
  }

  @Test
  void aRepeatingDecimalReadsOnlyTheNumericAnnotationOfItsGroups(@TempDir final Path dir) {
    final String path = dir.resolve("s").toString();
    spark
        .sql(
            "SELECT named_struct('x', array('2.5'), '_x', array(named_struct('id', 'i',"
                + " 'extension', array(named_struct('url', 'u')), '__numeric',"
                + " cast(2.5 as decimal(38,6))))) AS s")
        .write()
        .parquet(path);
    final Dataset<Row> data = spark.read().parquet(path);
    final ColumnRepresentation decimals =
        new DefaultRepresentation(data.col("s"))
            .traverse(
                "x",
                Optional.of(FHIRDefinedType.DECIMAL),
                DataTypes.createArrayType(DataTypes.StringType));

    assertThat(data.select(decimals.getValue()).queryExecution().executedPlan().toString())
        .contains(
            "ReadSchema:"
                + " struct<s:struct<x:array<string>,_x:array<struct<__numeric:decimal(38,6)>>>>");
  }

  /**
   * Read without its id and extensions, a repeating decimal under a repeating parent whose array of
   * values is absent beside present metadata groups is no element, rather than an item for each
   * group.
   */
  @Test
  void aRepeatingDecimalWithAnAbsentArrayOfValuesUnderARepeatingParent() {
    final Dataset<Row> data =
        spark.sql(
            "SELECT array(named_struct('x', cast(null as array<string>), '_x',"
                + " array(named_struct('__numeric', cast(1.5 as decimal(38,6))),"
                + " named_struct('__numeric', cast(2.5 as decimal(38,6)))))) AS s");
    final ColumnRepresentation decimals =
        new DefaultRepresentation(data.col("s"))
            .traverse(
                "x",
                Optional.of(FHIRDefinedType.DECIMAL),
                DataTypes.createArrayType(DataTypes.StringType));
    assertThat(data.select(decimals.getValue()).first().getList(0)).isEmpty();
  }

  /**
   * The number of a decimal decoded from its text is the one read from the annotation computed from
   * the same text: rounded half up to eight fractional digits, then to six (FR-004).
   */
  @ParameterizedTest
  @MethodSource("decodingCases")
  void aDecimalDecodedFromItsTextIsTheOneReadFromItsAnnotation(
      @Nonnull final String text, @Nonnull final String expected) {
    final Dataset<Row> data =
        spark.sql(
            "SELECT named_struct('x', '"
                + text
                + "') AS unannotated, named_struct('x', '"
                + text
                + "', '_x', named_struct('__numeric', try_cast('"
                + text
                + "' as decimal(38,8)))) AS annotated");
    for (final String column : new String[] {"unannotated", "annotated"}) {
      final ColumnRepresentation decimal =
          new DefaultRepresentation(data.col(column))
              .traverse("x", Optional.of(FHIRDefinedType.DECIMAL), DataTypes.StringType);
      assertDecimals(data, decimal, false, expected, "decimal(38,8)");
    }
  }

  @Nonnull
  static Stream<Arguments> decodingCases() {
    return Stream.of(
        arguments("0.1234565", "0.123457"),
        // Rounded to the eight places first, so rounded up at six.
        arguments("0.123456495", "0.123457"));
  }

  /** Returns the SQL of a value stored as an annotation at a type. */
  @Nonnull
  private static String stored(@Nonnull final String value, @Nonnull final String type) {
    return "cast(" + value + " as " + type + ")";
  }

  /**
   * Asserts that the numbers of a traversal are System.Decimal, and hold the expected value. A
   * repeating decimal holds a first value of 2.5 at the same stored type, which is 3 where that
   * type has no fractional digits.
   */
  private static void assertDecimals(
      @Nonnull final Dataset<Row> data,
      @Nonnull final ColumnRepresentation decimals,
      final boolean repeating,
      final String expected,
      @Nonnull final String storedType) {
    final Dataset<Row> result =
        data.select(decimals.transform(StoredDecimal::number).getValue().alias("d"));
    final DataType type = result.schema().apply("d").dataType();
    final BigDecimal value = expected == null ? null : new BigDecimal(expected);
    if (repeating) {
      assertThat(type).isEqualTo(DataTypes.createArrayType(SystemDecimal.TYPE));
      assertThat(result.first().<BigDecimal>getList(0))
          .containsExactlyElementsOf(
              Arrays.asList(
                  new BigDecimal(storedType.endsWith(",0)") ? "3.000000" : "2.500000"), value));
    } else {
      assertThat(type).isEqualTo(SystemDecimal.TYPE);
      assertThat(result.first().<BigDecimal>getAs(0)).isEqualTo(value);
    }
  }
}
