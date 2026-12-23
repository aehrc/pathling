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

import static org.assertj.core.api.Assertions.assertThat;

import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluator;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluatorBuilder;
import au.csiro.pathling.fhirpath.parser.Parser;
import au.csiro.pathling.search.SearchColumnBuilder;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.layout.PofDatasets;
import au.csiro.pathling.utilities.SparkTypes;
import ca.uhn.fhir.context.FhirContext;
import jakarta.annotation.Nonnull;
import java.util.List;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests the Spark structure of a stored Coding, and of the System.Coding it is converted to (issue
 * #2919).
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class StoredCodingConversionTest {

  private static final Parser PARSER = new Parser();

  private static final String ENCOUNTER =
      """
      {"resourceType":"Encounter","id":"e1","status":"finished",
       "extension":[{"url":"http://c","valueCoding":{"id":"c2","system":"http://s","code":"a",
         "userSelected":true,"extension":[{"url":"http://e","valueString":"z"}]}}],
       "class":{"id":"c0","system":"http://s","code":"a","userSelected":true,
         "extension":[{"url":"http://e","valueString":"x"}]},
       "type":[{"coding":[{"id":"c1","system":"http://s","code":"a","userSelected":true,
         "extension":[{"url":"http://e","valueString":"y"}]}]}]}\
      """;

  @Autowired SparkSession spark;

  @Autowired FhirContext fhirContext;

  private Dataset<Row> dataset;

  @BeforeAll
  void setUp() {
    dataset = PofDatasets.fromJson(spark, fhirContext, "Encounter", List.of(ENCOUNTER));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "http://s|x",
        "class | http://s|x",
        "http://s|x | class",
        "type.coding | http://s|x",
        "http://s|x | type.coding",
        "class.combine(http://s|x)",
        "(http://s|x).combine(type.coding)",
        "class.as(System.Coding)",
        "class as System.Coding",
        "type.coding.ofType(System.Coding)",
        "extension.value.ofType(System.Coding)",
        "extension[0].value.as(System.Coding)"
      })
  void systemCodingHasFourFields(@Nonnull final String expression) {
    assertThat(fieldsOf(evaluate(expression)))
        .containsExactly("system", "version", "code", "display");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "class",
        "type.coding",
        "class | type.coding",
        "class.combine(type.coding)",
        "class.as(Coding)",
        "type.coding.ofType(Coding)",
        "type.coding.ofType(FHIR.Coding)",
        "extension.value.ofType(Coding)"
      })
  void storedCodingKeepsItsShape(@Nonnull final String expression) {
    assertThat(fieldsOf(evaluate(expression)))
        .contains("id", "system", "code", "userSelected", "extension");
  }

  @ParameterizedTest
  @ValueSource(strings = {"class", "type.coding"})
  void storedCodingGivenAsAColumnKeepsItsShape(@Nonnull final String expression) {
    final Column column =
        SearchColumnBuilder.withDefaultRegistry(fhirContext)
            .fromExpression(ResourceType.ENCOUNTER, expression);
    assertThat(fieldsOf(column)).contains("id", "system", "code", "userSelected", "extension");
  }

  @Nonnull
  private Column evaluate(@Nonnull final String expression) {
    final DatasetEvaluator evaluator =
        DatasetEvaluatorBuilder.create(ResourceType.ENCOUNTER, fhirContext)
            .withDataset(dataset)
            .build();
    return evaluator.evaluateToCollection(PARSER.parse(expression)).getOutputColumn().getValue();
  }

  /** Returns the names of the fields of the structures in a column, once it has been collected. */
  @Nonnull
  private String[] fieldsOf(@Nonnull final Column column) {
    final Dataset<Row> result = dataset.select(column);
    assertThat(result.collectAsList()).hasSize(1);
    return ((StructType) SparkTypes.elementTypeOf(result.schema().fields()[0].dataType()))
        .fieldNames();
  }
}
