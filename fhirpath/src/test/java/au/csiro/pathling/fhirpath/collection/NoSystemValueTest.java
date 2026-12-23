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

package au.csiro.pathling.fhirpath.collection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.test.SpringBootUnitTest;
import ca.uhn.fhir.context.FhirContext;
import jakarta.annotation.Nonnull;
import java.util.stream.Stream;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests a stored Coding with none of the fields of a System.Coding, and a stored Quantity with none
 * of the fields of a System.Quantity. Each is an item like any other, and has no System value
 * (issue #2919).
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class NoSystemValueTest {

  /**
   * A resource whose schema carries the fields of a System value, because other items have them.
   */
  private static final String AMONG_OTHERS =
      """
      {"resourceType":"Observation","id":"o1","status":"final",
       "method":{"coding":[{"id":"n1","extension":[{"url":"http://e","valueString":"x"}]}]},
       "code":{"coding":[{"id":"n2"},{"id":"c1","system":"http://s","code":"a"}]},
       "bodySite":{"coding":[{"id":"n3"},{"id":"n4"}]},
       "valueQuantity":{"id":"n1","extension":[{"url":"http://e","valueString":"x"}]},
       "component":[
         {"code":{"text":"c"},"valueQuantity":{"id":"n2"}},
         {"code":{"text":"c"},"valueQuantity":{"id":"n3"}},
         {"code":{"text":"c"},"valueQuantity":{"id":"q1","unit":"mg"}},
         {"code":{"text":"c"},"valueQuantity":{"id":"q2","value":5,"unit":"mg",
           "system":"http://unitsofmeasure.org","code":"mg"}}]}\
      """;

  /** A resource whose schema carries none of the fields of a System value. */
  private static final String ALONE =
      """
      {"resourceType":"Observation","id":"o1","status":"final",
       "method":{"coding":[{"id":"n1","extension":[{"url":"http://e","valueString":"x"}]}]},
       "component":[{"code":{"text":"c"},"valueQuantity":{"comparator":"<"}}],
       "valueQuantity":{"id":"n1","extension":[{"url":"http://e","valueString":"x"}]}}\
      """;

  private static final String CODING = "method.coding";
  private static final String QUANTITY = "value.ofType(Quantity)";

  @Autowired SparkSession spark;

  @Autowired FhirContext fhirContext;

  private StoredResource amongOthers;

  private StoredResource alone;

  @BeforeAll
  void setUp() {
    amongOthers = StoredResource.of(spark, fhirContext, ResourceType.OBSERVATION, AMONG_OTHERS);
    alone = StoredResource.of(spark, fhirContext, ResourceType.OBSERVATION, ALONE);
  }

  /**
   * An item with no System value, the System type it would convert to, and a value of that type.
   */
  @Nonnull
  Stream<Arguments> items() {
    return Stream.of(amongOthers, alone)
        .flatMap(
            resource ->
                Stream.of(
                    arguments(resource, CODING, "System.Coding", "http://s|a"),
                    arguments(resource, CODING + "[0]", "System.Coding", "http://s|a"),
                    arguments(resource, QUANTITY, "System.Quantity", "5 'mg'")));
  }

  @ParameterizedTest(name = "{1}")
  @MethodSource("items")
  void isAnItemLikeAnyOther(
      @Nonnull final StoredResource resource,
      @Nonnull final String item,
      @Nonnull final String type) {
    assertEquals("true", resource.evaluate(item + ".exists()"));
    assertEquals("1", resource.evaluate(item + ".count()"));
    assertEquals("true", resource.evaluate(item + ".id = 'n1'"));
    assertEquals("true", resource.evaluate(item + ".extension.value.ofType(string) = 'x'"));
    assertEquals("true", resource.evaluate(item + " is " + type));
  }

  @ParameterizedTest(name = "{1}")
  @MethodSource("items")
  void convertsToEmpty(
      @Nonnull final StoredResource resource,
      @Nonnull final String item,
      @Nonnull final String type,
      @Nonnull final String value) {
    Stream.of(
            "%1$s.ofType(%2$s)",
            "%1$s.as(%2$s)",
            "%1$s.toString()",
            "%1$s = %1$s",
            "%1$s != %1$s",
            "%1$s = %3$s",
            "%3$s != %1$s",
            "%1$s in (%3$s)")
        .map(template -> template.formatted(item, type, value))
        .forEach(expression -> assertTrue(resource.isEmpty(expression), expression));
    assertEquals("false", resource.evaluate(item + ".convertsToString()"));
  }

  @ParameterizedTest(name = "{1}")
  @MethodSource("items")
  void isLeftOutOfACombinationWithASystemValue(
      @Nonnull final StoredResource resource,
      @Nonnull final String item,
      @Nonnull final String type,
      @Nonnull final String value) {
    assertEquals("1", resource.evaluate("(%s | %s).count()".formatted(item, value)));
    assertEquals("1", resource.evaluate("(%s | %s).count()".formatted(value, item)));
    assertEquals("1", resource.evaluate("%s.combine(%s).count()".formatted(item, value)));
    assertEquals("1", resource.evaluate("(%s | {}).count()".formatted(item)));
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = ';',
      quoteCharacter = '"',
      value = {
        // The item keeps its position beside one that has a System value.
        "code.coding.id; [\"n2\",\"c1\"]",
        "code.coding[1].code = 'a'; true",
        "code.coding.ofType(System.Coding).code; [\"a\"]",
        "http://s|a in code.coding; true",
        "component.value.ofType(Quantity).id; [\"n2\",\"n3\",\"q1\",\"q2\"]",
        // Two such items are never equal, so neither is a duplicate of the other.
        "bodySite.coding.distinct().id; [\"n3\",\"n4\"]",
        "(bodySite.coding | method.coding).id; [\"n3\",\"n4\",\"n1\"]",
        "component.value.ofType(Quantity).distinct().id; [\"n2\",\"n3\",\"q1\",\"q2\"]",
      })
  void isKeptBesideOtherItems(@Nonnull final String expression, @Nonnull final String expected) {
    assertEquals(expected, amongOthers.evaluate(expression));
  }

  @Test
  void quantityWithOnlyAComparatorHasNoSystemValue() {
    final String quantity = "component[0].value.ofType(Quantity)";
    assertEquals("true", alone.evaluate(quantity + ".exists()"));
    assertTrue(alone.isEmpty(quantity + ".ofType(System.Quantity)"));
    assertEquals("1", alone.evaluate("(%s | 5 'mg').count()".formatted(quantity)));
  }

  @Test
  void quantityWithOnlyAUnitHasASystemValue() {
    assertEquals(
        "{\"value\":null,\"unit\":\"mg\",\"code\":null,\"system\":null}",
        amongOthers.evaluate("component[2].value.ofType(System.Quantity)"));
    assertEquals(
        "2", amongOthers.evaluate("(component[2].value.ofType(Quantity) | 5 'mg').count()"));
    assertEquals(
        "[\"mg\",\"mg\"]", amongOthers.evaluate("component.value.ofType(System.Quantity).unit"));
  }
}
