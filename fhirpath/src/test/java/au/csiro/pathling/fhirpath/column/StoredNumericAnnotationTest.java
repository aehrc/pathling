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
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests how a traversed decimal reads the numeric annotations of its metadata groups. A numeric
 * annotation stored at a type other than the engine's System.Decimal, or the legacy type that
 * {@code DecimalNumericKindTest} covers, is refused by the stored check (FR-007, R35), so it is not
 * read here. No R4 element is a repeating decimal, so the data is synthetic.
 */
@SpringBootUnitTest
class StoredNumericAnnotationTest {

  @Autowired SparkSession spark;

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
   * the same text: rounded half up once, to eight fractional digits (FR-004).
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
      assertDecimal(data, decimal, expected);
    }
  }

  @Nonnull
  static Stream<Arguments> decodingCases() {
    return Stream.of(
        arguments("0.1234565", "0.12345650"),
        // Rounded once, to eight places.
        arguments("0.123456495", "0.12345650"));
  }

  /** Asserts that the number of a traversal is System.Decimal, and holds the expected value. */
  private static void assertDecimal(
      @Nonnull final Dataset<Row> data,
      @Nonnull final ColumnRepresentation decimal,
      @Nonnull final String expected) {
    final Dataset<Row> result =
        data.select(decimal.transform(StoredDecimal::number).getValue().alias("d"));
    assertThat(result.schema().apply("d").dataType()).isEqualTo(SystemDecimal.TYPE);
    assertThat(result.first().<BigDecimal>getAs(0)).isEqualTo(new BigDecimal(expected));
  }
}
