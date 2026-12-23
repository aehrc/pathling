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

package au.csiro.pathling.projection;

import static org.assertj.core.api.Assertions.assertThat;

import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.datasource.DatasetDataSource;
import au.csiro.pathling.test.layout.PofDatasets;
import au.csiro.pathling.views.FhirView;
import au.csiro.pathling.views.FhirViewExecutor;
import ca.uhn.fhir.context.FhirContext;
import com.google.gson.Gson;
import jakarta.annotation.Nonnull;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Tests that a view reads a field of a System.Coding in a select that has a sibling (issue #2919).
 */
@SpringBootUnitTest
class SystemCodingViewTest {

  private static final String ENCOUNTER =
      """
      {"resourceType":"Encounter","id":"e1","status":"finished",
       "class":{"id":"c1","system":"http://s","code":"a"},
       "type":[{"coding":[{"id":"c2","system":"http://s","code":"a"}]}]}\
      """;

  @Autowired SparkSession spark;

  @Autowired FhirContext fhirContext;

  @Autowired Gson gson;

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"column\": [{\"name\": \"code\", \"path\": \"class.ofType(System.Coding).code\"}]}",
        "{\"column\": [{\"name\": \"code\", \"path\": \"(http://s|a).code\"}]}",
        "{\"forEach\": \"type.coding\","
            + " \"column\": [{\"name\": \"code\", \"path\": \"ofType(System.Coding).code\"}]}"
      })
  void fieldOfASystemCodingIsReadBesideASiblingSelect(@Nonnull final String select) {
    final Dataset<Row> encounters =
        PofDatasets.fromJson(spark, fhirContext, "Encounter", List.of(ENCOUNTER));
    final FhirView view =
        gson.fromJson(
            "{\"resource\": \"Encounter\", \"select\": ["
                + "{\"column\": [{\"name\": \"id\", \"path\": \"id\"}]}, "
                + select
                + "]}",
            FhirView.class);
    assertThat(
            new FhirViewExecutor(
                    fhirContext, new DatasetDataSource(Map.of("Encounter", encounters)))
                .buildQuery(view)
                .collectAsList())
        .containsExactly(RowFactory.create("e1", "a"));
  }
}
