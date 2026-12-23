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

import static au.csiro.pathling.sql.Terminology.designation;
import static au.csiro.pathling.sql.Terminology.display;
import static au.csiro.pathling.sql.Terminology.member_of;
import static au.csiro.pathling.sql.Terminology.property_of;
import static au.csiro.pathling.sql.Terminology.subsumed_by;
import static au.csiro.pathling.sql.Terminology.subsumes;
import static au.csiro.pathling.sql.Terminology.translate;
import static org.apache.spark.sql.functions.col;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.fhirpath.encoding.CodingSchema;
import au.csiro.pathling.terminology.TerminologyService;
import au.csiro.pathling.terminology.TerminologyService.Translation;
import au.csiro.pathling.test.SharedMocks;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.helpers.TerminologyServiceHelpers;
import ca.uhn.fhir.context.FhirContext;
import jakarta.annotation.Nonnull;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Coding;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.hl7.fhir.r4.model.codesystems.ConceptMapEquivalence;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests the terminology functions over stored Codings that hold more than a System.Coding does, or
 * nothing that it holds. A Coding the functions return is always a System.Coding, whatever their
 * input (issue #2919).
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class SystemCodingTerminologyTest {

  private static final String UCUM = "http://unitsofmeasure.org";

  private static final String VALUE_SET = "uuid:vs";

  private static final String CONCEPT_MAP = "uuid:cm";

  private static final Coding A = new Coding("http://s", "a", null);

  private static final Coding X = new Coding("http://t", "x", "X-ray");

  private static final Coding Y = new Coding("http://t", "y", null);

  private static final String X_JSON =
      "{\"system\":\"http://t\",\"version\":null,\"code\":\"x\",\"display\":\"X-ray\"}";

  private static final String Y_JSON =
      "{\"system\":\"http://t\",\"version\":null,\"code\":\"y\",\"display\":null}";

  private static final String A_JSON =
      "{\"system\":\"http://s\",\"version\":null,\"code\":\"a\",\"display\":null}";

  /**
   * The method holds only a Coding with none of the fields of a System.Coding, the body site holds
   * it beside one that has them, and the reason for absence holds only the latter.
   */
  private static final String OBSERVATION =
      """
      {"resourceType":"Observation","id":"o1","status":"final",
       "code":{"coding":[
         {"id":"c1","system":"http://s","code":"a","userSelected":true,
           "extension":[{"url":"http://e","valueString":"x"}]},
         {"id":"c2","system":"http://s","code":"b"},
         {"id":"c3","system":"http://s","code":"c"}]},
       "method":{"coding":[{"id":"n1"}]},
       "bodySite":{"coding":[{"id":"n1"},{"id":"c1","system":"http://s","code":"a"}]},
       "dataAbsentReason":{"coding":[{"id":"c1","system":"http://s","code":"a"}]},
       "valueQuantity":{"value":5,"unit":"mg","system":"http://unitsofmeasure.org","code":"mg"}}\
      """;

  @Autowired SparkSession spark;

  @Autowired FhirContext fhirContext;

  @Autowired TerminologyService terminologyService;

  private StoredResource observation;

  @BeforeAll
  void setUp() {
    observation = StoredResource.of(spark, fhirContext, ResourceType.OBSERVATION, OBSERVATION);
  }

  @BeforeEach
  void setUpTerminology() {
    SharedMocks.resetAll();
    final Translation toX = Translation.of(ConceptMapEquivalence.EQUIVALENT, X);
    final Translation toY = Translation.of(ConceptMapEquivalence.EQUIVALENT, Y);
    TerminologyServiceHelpers.setupTranslate(terminologyService)
        .withTranslations(A, CONCEPT_MAP, toX)
        .withTranslations(new Coding("http://s", "c", null), CONCEPT_MAP, toX, toY)
        .withTranslations(new Coding(UCUM, "mg", null), CONCEPT_MAP, toX);
    TerminologyServiceHelpers.setupValidate(terminologyService).withValueSet(VALUE_SET, A);
    TerminologyServiceHelpers.setupSubsumes(terminologyService);
    TerminologyServiceHelpers.setupLookup(terminologyService)
        .withDisplay(A, "Alpha")
        .withProperty(A, "parent", null, X)
        .withDesignation(A, null, null, "Alef")
        .done();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "(http://s|a).translate('uuid:cm')",
        "code.coding[0].translate('uuid:cm')",
        "dataAbsentReason.translate('uuid:cm')",
        "value.ofType(Quantity).translate('uuid:cm')",
        "(http://s|a).property('parent', 'Coding')",
        "code.coding[0].property('parent', 'Coding')"
      })
  void resultIsASystemCoding(@Nonnull final String expression) {
    assertEquals("[" + X_JSON + "]", observation.evaluate(expression));
    assertEquals("[\"System\"]", observation.evaluate(expression + ".type().namespace"));
    assertEquals("[\"Coding\"]", observation.evaluate(expression + ".type().name"));
    // The fields of the result can be traversed.
    assertEquals("[\"x\"]", observation.evaluate(expression + ".code"));
  }

  @Test
  void translateSkipsExpandsAndMergesConcepts() {
    // The first Coding has one translation, the second has none, and the third has two, of which
    // one is also that of the first.
    final String expected = "[" + X_JSON + "," + Y_JSON + "]";
    assertEquals(expected, observation.evaluate("code.coding.translate('uuid:cm')"));
    assertEquals(expected, observation.evaluate("code.translate('uuid:cm')"));
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = ';',
      value = {
        "code.coding.translate('uuid:cm') | dataAbsentReason.coding; true",
        "dataAbsentReason.coding | code.coding.translate('uuid:cm'); false",
        "code.coding.translate('uuid:cm').combine(dataAbsentReason.coding); true",
        "dataAbsentReason.coding.combine(code.coding.translate('uuid:cm')); false"
      })
  void resultCombinedWithStoredCodingsIsASystemCoding(
      @Nonnull final String expression, final boolean translatedFirst) {
    final String translated = X_JSON + "," + Y_JSON;
    assertEquals(
        "[" + (translatedFirst ? translated + "," + A_JSON : A_JSON + "," + translated) + "]",
        observation.evaluate(expression));
  }

  @ParameterizedTest
  @ValueSource(strings = {"method.coding[0]", "method.coding", "method"})
  void conceptWithNoUsableCodingMatchesNothing(@Nonnull final String concept) {
    // A result over an array of one Coding is an array of one item.
    assertEquals("true", observation.evaluate(concept + ".memberOf('uuid:vs') = false"));
    assertEquals("true", observation.evaluate(concept + ".subsumes(http://s|a) = false"));
    assertEquals("true", observation.evaluate(concept + ".subsumedBy(http://s|a) = false"));
    assertEquals("false", observation.evaluate("(http://s|a).subsumes(%s)".formatted(concept)));
    assertTrue(observation.isEmpty(concept + ".translate('uuid:cm')"));
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = ';',
      value = {
        "memberOf('uuid:vs'); true",
        "subsumes(http://s|a); true",
        "subsumedBy(http://s|a); true",
        "subsumes(http://s|b); false",
        "translate('uuid:cm').code; [\"x\"]"
      })
  void unusableCodingDoesNotAffectItsConcept(
      @Nonnull final String function, @Nonnull final String expected) {
    assertEquals(expected, observation.evaluate("dataAbsentReason." + function));
    assertEquals(expected, observation.evaluate("bodySite." + function));
  }

  @Test
  void sixFieldCodingIsAcceptedByEveryFunction() {
    final Dataset<Row> codings =
        spark.sql(
            "SELECT named_struct('id', 'c1', 'system', 'http://s', 'version', string(NULL),"
                + " 'code', 'a', 'display', string(NULL), 'userSelected', true) AS coding");
    final Row result =
        codings
            .select(
                member_of(col("coding"), VALUE_SET),
                subsumes(col("coding"), col("coding")),
                subsumed_by(col("coding"), col("coding")),
                display(col("coding")),
                property_of(col("coding"), "parent", "Coding"),
                designation(col("coding")),
                translate(col("coding"), CONCEPT_MAP, false, null))
            .head();
    assertEquals(true, result.get(0));
    assertEquals(true, result.get(1));
    assertEquals(true, result.get(2));
    assertEquals("Alpha", result.get(3));
    assertEquals(CodingSchema.encode(X), result.<Row>getList(4).get(0));
    assertEquals("Alef", result.getList(5).get(0));
    assertEquals(CodingSchema.encode(X), result.<Row>getList(6).get(0));
  }
}
