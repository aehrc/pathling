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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import au.csiro.pathling.schema.SchemaConfiguration;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;

/**
 * Tests what ingest stores for non-conformant values whose schema complies, over the shared
 * non-conformant corpus (US3, FR-016).
 */
class NonConformantIngestTest {

  /**
   * US3 scenario 3: an invalid date is stored as received, with null range annotations, and the
   * load succeeds.
   */
  @Test
  void anInvalidDateIsStoredAsReceivedWithNullAnnotations() throws Exception {
    final Row patient =
        annotated(
                "Patient",
                TransformFixtures.reader()
                    .read("Patient", corpus("values/invalid-birth-date.ndjson")))
            .selectExpr("birthDate", "_birthDate.__start", "_birthDate.__end")
            .first();

    assertEquals("2020-02-30", patient.get(0));
    assertNull(patient.get(1));
    assertNull(patient.get(2));
  }

  /**
   * US3 scenario 3: an invalid decimal is stored as received, with a null numeric annotation, and
   * the load succeeds.
   */
  @Test
  void anInvalidDecimalIsStoredAsReceivedWithANullAnnotation() throws Exception {
    final Row patient =
        annotated(
                "Patient",
                TransformFixtures.fhirReader()
                    .xml()
                    .read("Patient", corpus("values/decimal-not-number.xml")))
            .selectExpr("extension[0].valueDecimal", "extension[0]._valueDecimal.__numeric")
            .first();

    assertEquals("abc", patient.get(0));
    assertNull(patient.get(1));
  }

  /** Annotates resources with every annotation, as ingest does with annotations enabled. */
  @Nonnull
  private static Dataset<Row> annotated(
      @Nonnull final String resourceType, @Nonnull final Dataset<Row> resources) {
    return Annotator.of(TransformFixtures.DEFINITIONS, SchemaConfiguration.builder().build())
        .annotate(resourceType, resources);
  }

  /** The documents of a file of the corpus, one per line. */
  @Nonnull
  private static Dataset<String> corpus(@Nonnull final String file)
      throws IOException, URISyntaxException {
    final Path path =
        Path.of(
            Objects.requireNonNull(
                    NonConformantIngestTest.class.getResource("/nonconformant/" + file), file)
                .toURI());
    final List<String> documents =
        Files.readAllLines(path).stream().filter(line -> !line.isBlank()).toList();
    return TransformFixtures.spark().createDataset(documents, Encoders.STRING());
  }
}
