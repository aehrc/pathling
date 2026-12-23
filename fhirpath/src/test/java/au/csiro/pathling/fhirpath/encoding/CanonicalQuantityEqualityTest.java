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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluatorBuilder;
import au.csiro.pathling.fhirpath.parser.Parser;
import au.csiro.pathling.schema.SchemaConfiguration;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.layout.AnnotatedDatasets;
import au.csiro.pathling.test.layout.PofDatasets;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests that quantities which are equal in different units compare equal, whether their units
 * convert by an offset or by a factor that does not terminate, and that a query gives the same
 * answer where the canonical value is stored and where it is computed.
 */
@SpringBootUnitTest
@TestInstance(Lifecycle.PER_CLASS)
class CanonicalQuantityEqualityTest {

  private static final Parser PARSER = new Parser();

  private static final List<String> OBSERVATIONS =
      List.of(
          observation("o1", "95", "[degF]"),
          observation("o2", "98.6", "[degF]"),
          observation("o3", "1", "kg/mol"),
          observation("o4", "7.4", "[pH]"));

  @Autowired SparkSession spark;

  @Autowired FhirEncoders fhirEncoders;

  @TempDir static Path tempDir;

  private Map<String, Dataset<Row>> datasets;

  @Nonnull
  private static String observation(
      @Nonnull final String id, @Nonnull final String value, @Nonnull final String code) {
    return "{\"resourceType\":\"Observation\",\"id\":\""
        + id
        + "\",\"status\":\"final\",\"code\":{\"text\":\"x\"},\"valueQuantity\":{\"value\":"
        + value
        + ",\"system\":\"http://unitsofmeasure.org\",\"code\":\""
        + code
        + "\"}}";
  }

  @BeforeAll
  void setUp() {
    datasets =
        Map.of(
            "stored",
            dataset("stored", SchemaConfiguration.builder().build()),
            "computed",
            dataset(
                "computed",
                SchemaConfiguration.builder().enableCanonicalAnnotation(false).build()));
  }

  @Nonnull
  private Dataset<Row> dataset(
      @Nonnull final String name, @Nonnull final SchemaConfiguration configuration) {
    return AnnotatedDatasets.stored(
        fhirEncoders.getContext(),
        "Observation",
        PofDatasets.fromJson(spark, fhirEncoders.getContext(), "Observation", OBSERVATIONS),
        Optional.of(configuration),
        tempDir.resolve(name).toString());
  }

  @Nonnull
  static Stream<Arguments> cases() {
    final String value = "value.ofType(Quantity)";
    final List<String> all = List.of("o1=true", "o2=true", "o3=true", "o4=true");
    final List<String> none = List.of("o1=false", "o2=false", "o3=false", "o4=false");
    return Stream.of(
            arguments("95 '[degF]' = 35 'Cel'", all),
            arguments("1 'kg/mol' = 1000 'g/mol'", all),
            arguments("98.6 '[degF]' = 37 'Cel'", all),
            arguments("1 'ng/d' = 1000 'pg/d'", all),
            // The factor of /[ly]4 is carried to 100 fractional digits, 37 of them significant, so
            // these equal quantities differ. This is an accepted departure from the specification.
            arguments("1 '/[ly]4' = 1 '[ly]-4'", none),
            // A value above 10,000 in a logarithmic unit is not converted, which is an accepted
            // departure from the specification.
            arguments("(10 '[pH]').toQuantity('mol/L').exists()", all),
            arguments("(20000 '[pH]').toQuantity('mol/L').exists()", none),
            arguments(value + " = 35 'Cel'", List.of("o1=true", "o2=false", "o3=null", "o4=null")),
            arguments(value + " = 37 'Cel'", List.of("o1=false", "o2=true", "o3=null", "o4=null")),
            arguments(value + " < 37 'Cel'", List.of("o1=true", "o2=false", "o3=null", "o4=null")),
            arguments(
                value + " = 1000 'g/mol'", List.of("o1=null", "o2=null", "o3=true", "o4=null")),
            arguments(value + " = 7.4 '[pH]'", List.of("o1=null", "o2=null", "o3=null", "o4=true")))
        .flatMap(
            arguments ->
                Stream.of("stored", "computed")
                    .map(name -> arguments(name, arguments.get()[0], arguments.get()[1])));
  }

  @ParameterizedTest(name = "{1} over {0}")
  @MethodSource("cases")
  void equalQuantitiesCompareEqual(
      @Nonnull final String dataset,
      @Nonnull final String expression,
      @Nonnull final List<String> expected) {
    final List<String> results =
        DatasetEvaluatorBuilder.create(ResourceType.OBSERVATION, fhirEncoders.getContext())
            .withDataset(datasets.get(dataset))
            .build()
            .evaluate(PARSER.parse(expression))
            .toCanonical()
            .toIdValueDataset()
            .collectAsList()
            .stream()
            .map(row -> row.getString(0) + "=" + Objects.toString(row.get(1)))
            .toList();
    assertThat(results).containsExactlyInAnyOrderElementsOf(expected);
  }
}
