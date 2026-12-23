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

import au.csiro.pathling.test.SpringBootUnitTest;
import ca.uhn.fhir.context.FhirContext;
import jakarta.annotation.Nonnull;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests that a stored Coding or Quantity is evaluated once as it is converted to its System type,
 * which reads it once for each of its fields (issue #2919).
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class SystemConversionTraceTest {

  private static final String OBSERVATION =
      """
      {"resourceType":"Observation","id":"o1","status":"final",
       "code":{"coding":[{"id":"c1","system":"http://s","code":"a","userSelected":true}]},
       "method":{"coding":[{"id":"n1"}]},
       "valueQuantity":{"id":"q1","value":5,"unit":"mg",
         "system":"http://unitsofmeasure.org","code":"mg"}}\
      """;

  @Autowired SparkSession spark;

  @Autowired FhirContext fhirContext;

  private StoredResource observation;

  @BeforeAll
  void setUp() {
    observation = StoredResource.of(spark, fhirContext, ResourceType.OBSERVATION, OBSERVATION);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "code.coding[0].trace('t')",
        "code.coding[0].trace('t').ofType(System.Coding)",
        "code.coding[0].trace('t').as(System.Coding)",
        "code.coding[0].trace('t') as System.Coding",
        "code.coding[0].trace('t') | http://s|x",
        "http://s|x | code.coding[0].trace('t')",
        "code.coding[0].trace('t') = http://s|a",
        "http://s|a = code.coding[0].trace('t')",
        "code.coding[0].trace('t') = code.coding[0]",
        "code.coding[0].trace('t') != http://s|a",
        "code.coding[0].trace('t') in (http://s|a)",
        "code.coding[0].trace('t').toString()",
        // The input is an array with one item.
        "code.coding.trace('t').ofType(System.Coding)",
        "code.coding.trace('t').as(System.Coding)",
        "code.coding.trace('t') | http://s|x",
        "code.coding.trace('t') = http://s|a",
        "code.coding.trace('t').toString()",
        // The input has no System value.
        "method.coding[0].trace('t').ofType(System.Coding)",
        "method.coding[0].trace('t') | http://s|x",
        "method.coding[0].trace('t') = http://s|a",
        "method.coding[0].trace('t').toString()",
        "value.ofType(Quantity).trace('t').ofType(System.Quantity)",
        "value.ofType(Quantity).trace('t').as(System.Quantity)",
        "value.ofType(Quantity).trace('t') | 7 'mg'",
        "value.ofType(Quantity).trace('t') = 5 'mg'",
        "value.ofType(Quantity).trace('t').toString()"
      })
  void inputIsEvaluatedOnce(@Nonnull final String expression) {
    assertEquals(1, observation.traces(expression).size());
  }
}
