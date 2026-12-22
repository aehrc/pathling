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

package au.csiro.pathling.fhirpath.encoding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.fhirpath.literal.CodingLiteral;
import jakarta.annotation.Nonnull;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Coding;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests that a System.Coding has a system, version, code and display alone, in its structure and in
 * its literal, whatever else the Coding it is made from has (issue #2919).
 */
class SystemCodingTest {

  @Nonnull
  private static Coding fullCoding() {
    final Coding coding = new Coding("http://s", "a", "Alpha").setVersion("v1");
    coding.setUserSelected(true);
    coding.setId("c1");
    return coding;
  }

  @Test
  void structureHasFourFieldsInOrder() {
    assertArrayEquals(
        new String[] {"system", "version", "code", "display"}, CodingSchema.DATA_TYPE.fieldNames());
  }

  @Test
  void encodingLeavesOutIdAndUserSelected() {
    assertEquals(
        RowFactory.create("http://s", "v1", "a", "Alpha"), CodingSchema.encode(fullCoding()));
    assertNull(CodingSchema.encode(null));
  }

  @Test
  void storedCodingDecodesWithoutUserSelected() {
    final StructType stored =
        new StructType()
            .add("id", DataTypes.StringType)
            .add("system", DataTypes.StringType)
            .add("code", DataTypes.StringType)
            .add("userSelected", DataTypes.BooleanType);
    final Row row = new GenericRowWithSchema(new Object[] {"c1", "http://s", "a", true}, stored);

    final Coding decoded = CodingSchema.decode(row);

    assertNotNull(decoded);
    assertEquals("http://s", decoded.getSystem());
    assertEquals("a", decoded.getCode());
    assertFalse(decoded.hasUserSelected());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"s|a|v|d|true", "s|a|v|d|false", "s|a|v|d|x", "s|a|||'true'", "s|a|||", "||||"})
  void literalWithAFifthComponentIsAnError(@Nonnull final String literal) {
    final IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> CodingLiteral.fromString(literal));
    assertTrue(error.getMessage().contains("must not have a fifth component"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"|", "||", "|||", "''|''", "''|''|''", "''|''||''"})
  void literalWithEveryComponentEmptyIsAnError(@Nonnull final String literal) {
    final IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> CodingLiteral.fromString(literal));
    assertTrue(error.getMessage().contains("must have a component that is not empty"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"http://s|", "|a", "||v", "|||d"})
  void literalWithOneComponentRoundTrips(@Nonnull final String literal) {
    assertEquals(literal, CodingLiteral.toLiteral(CodingLiteral.fromString(literal)));
  }

  @Test
  void literalWithFourComponentsIsParsed() {
    final Coding coding = CodingLiteral.fromString("http://s|a|v1|Alpha");
    assertEquals("http://s", coding.getSystem());
    assertEquals("a", coding.getCode());
    assertEquals("v1", coding.getVersion());
    assertEquals("Alpha", coding.getDisplay());
  }

  @Test
  void literalOfACodingNeverHasAFifthComponent() {
    assertEquals("http://s|a|v1|Alpha", CodingLiteral.toLiteral(fullCoding()));
    final Coding withoutDisplay = new Coding("http://s", "a", null);
    withoutDisplay.setUserSelected(false);
    assertEquals("http://s|a", CodingLiteral.toLiteral(withoutDisplay));
  }
}
