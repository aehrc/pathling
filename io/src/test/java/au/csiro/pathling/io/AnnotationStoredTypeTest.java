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

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.struct;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import au.csiro.pathling.schema.annotation.AnnotationKind;
import au.csiro.pathling.schema.annotation.AnnotationRegistry;
import au.csiro.pathling.schema.annotation.kinds.DateRangeKind;
import au.csiro.pathling.schema.annotation.kinds.DecimalNumericKind;
import au.csiro.pathling.schema.annotation.kinds.QuantityCanonicalKind;
import jakarta.annotation.Nonnull;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests that each field of each annotation kind is computed at the type it is stored at, which is
 * the type the schema check requires of a stored annotation (FR-007).
 */
class AnnotationStoredTypeTest {

  /** A realistic stored value of the element each built-in kind annotates. */
  @Nonnull
  private static final Map<AnnotationKind, Column> VALUES =
      Map.of(
          DecimalNumericKind.INSTANCE,
          lit("1.25"),
          DateRangeKind.INSTANCE,
          lit("2020-01-01T10:00:00+10:00"),
          QuantityCanonicalKind.INSTANCE,
          struct(
              lit("1.25").as("value"),
              lit("mg").as("unit"),
              lit("http://unitsofmeasure.org").as("system"),
              lit("mg").as("code")));

  @Nonnull
  static Stream<Arguments> fields() {
    return AnnotationRegistry.BUILT_IN_KINDS.stream()
        .flatMap(kind -> kind.getFields().stream().map(field -> Arguments.of(kind, field)));
  }

  @ParameterizedTest
  @MethodSource("fields")
  void computesEachFieldAtItsStoredType(
      @Nonnull final AnnotationKind kind, @Nonnull final String field) {
    final Column value = VALUES.get(kind);
    assertNotNull(
        value, "No sample value for the built-in kind " + kind.getClass().getSimpleName());
    final Dataset<Row> computed =
        TransformFixtures.spark()
            .range(1)
            .select(value.as("value"))
            .select(kind.compute(field, col("value")).as(field));
    // The row is evaluated, so that the type is the one the computation gives at run time too.
    computed.collectAsList();
    assertEquals(kind.getStoredType(field), computed.schema().apply(field).dataType());
  }
}
