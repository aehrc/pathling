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

package au.csiro.pathling.search;

import static org.assertj.core.api.Assertions.assertThat;

import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.io.NonConformantParquetFixtures;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.test.datasource.PrunedSchemaReader;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * A search over a stored invalid date does not match it, and succeeds, with Pathling's annotations
 * stored and without them (US5 scenario 7).
 */
@SpringBootUnitTest
class NonConformantSearchTest {

  @Autowired SparkSession spark;

  @Autowired FhirEncoders fhirEncoders;

  @TempDir Path tempDir;

  @Test
  void aBirthdateSearchDoesNotMatchAnInvalidDate() {
    for (final boolean annotated : List.of(false, true)) {
      final Dataset<Row> patients =
          PrunedSchemaReader.write(
                  NonConformantParquetFixtures.invalidPatients(spark, annotated),
                  tempDir.resolve("patients" + annotated).toString())
              .read();
      assertThat(search(patients, "birthdate=2020")).isEmpty();
      assertThat(search(patients, "birthdate=ge1900")).containsExactly("p2");
      assertThat(search(patients, "birthdate=lt2100")).containsExactly("p2");
      assertThat(search(patients, "birthdate=ne1990")).containsExactly("p2");
    }
  }

  @Nonnull
  private List<String> search(@Nonnull final Dataset<Row> patients, @Nonnull final String query) {
    return patients
        .filter(
            SearchColumnBuilder.withDefaultRegistry(fhirEncoders.getContext())
                .fromQueryString(ResourceType.PATIENT, query))
        .select("id")
        .collectAsList()
        .stream()
        .map(row -> row.getString(0))
        .toList();
  }
}
