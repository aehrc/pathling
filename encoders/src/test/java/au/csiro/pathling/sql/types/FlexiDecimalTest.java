/*
 * This is a modified version of the Bunsen library, originally published at
 * https://github.com/cerner/bunsen.
 *
 * Bunsen is copyright 2017 Cerner Innovation, Inc., and is licensed under
 * the Apache License, version 2.0 (http://www.apache.org/licenses/LICENSE-2.0).
 *
 * These modifications are copyright 2018-2026 Commonwealth Scientific
 * and Industrial Research Organisation (CSIRO) ABN 41 687 119 230.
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
package au.csiro.pathling.sql.types;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import au.csiro.pathling.utilities.SystemDecimal;
import java.math.BigDecimal;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

class FlexiDecimalTest {

  @Test
  void toDecimalGivesSystemDecimal() {
    // A flexible decimal converts to System.Decimal, DECIMAL(38,8), rounded half up to its scale.
    final SparkSession spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("FlexiDecimalTest")
            .config("spark.driver.bindAddress", "localhost")
            .config("spark.driver.host", "localhost")
            .config("spark.ui.enabled", "false")
            .getOrCreate();
    try {
      final Dataset<Row> values =
          spark.createDataFrame(
              List.of(
                  RowFactory.create(FlexiDecimal.toValue(new BigDecimal("1.123456785"))),
                  RowFactory.create(FlexiDecimal.toValue(new BigDecimal("-0.5")))),
              new StructType().add("value", FlexiDecimal.DATA_TYPE));
      final Dataset<Row> decimals =
          values.select(FlexiDecimal.toDecimal(functions.col("value")).alias("decimal"));
      assertEquals(SystemDecimal.TYPE, decimals.schema().apply("decimal").dataType());
      assertEquals(
          List.of(new BigDecimal("1.12345679"), new BigDecimal("-0.50000000")),
          decimals.collectAsList().stream().map(row -> row.getDecimal(0)).toList());
      assertEquals(DataTypes.createDecimalType(38, 8), SystemDecimal.TYPE);
    } finally {
      spark.stop();
    }
  }

  @Test
  void testNormalize() {
    // Normalize big decimal with negative scale
    assertEquals(new BigDecimal("123000"), FlexiDecimal.normalize(new BigDecimal("1.23E+5")));
    assertEquals(
        new BigDecimal("99900000000000000000000000000000000000"),
        FlexiDecimal.normalize(new BigDecimal("9.99E+37")));
    // To many significant digits --> null
    assertNull(FlexiDecimal.normalize(new BigDecimal("1.0E+38")));

    // normalize decimals to reduced precision
    final BigDecimal normalized =
        FlexiDecimal.normalize(new BigDecimal("0.010000000000000000000000000000000000000000000"));
    assertNotNull(normalized);
    assertEquals(new BigDecimal("0.010000000000000000000000000000000000000"), normalized);
    assertEquals(FlexiDecimal.MAX_PRECISION, normalized.precision());

    assertEquals(
        new BigDecimal("0.015555555555555555555555555555555555556"),
        FlexiDecimal.normalize(
            new BigDecimal(
                "0.01555555555555555555555555555555555555555555555555555555555555555555555555")));

    // Rounding that carries into a new integer digit stays within the precision.
    final BigDecimal carried = FlexiDecimal.normalize(new BigDecimal("0." + "9".repeat(39)));
    assertNotNull(carried);
    assertEquals(new BigDecimal("1." + "0".repeat(37)), carried);
    assertEquals(FlexiDecimal.MAX_PRECISION, carried.precision());
    assertNull(FlexiDecimal.normalize(new BigDecimal("9".repeat(38) + ".9")));
  }
}
