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

package au.csiro.pathling.legacy;

import au.csiro.pathling.definition.DefinitionContext;
import au.csiro.pathling.definition.fhir.FhirDefinitionContext;
import au.csiro.pathling.io.Annotator;
import au.csiro.pathling.io.FhirReader;
import au.csiro.pathling.schema.SchemaConfiguration;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/**
 * Migrates a table of Observations from the legacy layout to the Parquet on FHIR layout, with its
 * annotations, run in a JVM of its own by {@link LegacyMigrationTest}: the legacy encoders decode
 * it, and then {@code io} encodes it.
 */
public final class LegacyMigration {

  private LegacyMigration() {}

  /**
   * Migrates a table.
   *
   * @param args the legacy Parquet table, a directory for the decoded documents, and where to write
   *     the migrated table
   */
  public static void main(@Nonnull final String[] args) {
    final Path decoded = Path.of(args[1]);
    LegacyExport.of(LegacyTables.spark())
        .export("Observation", args[0], LegacyTableFormat.PARQUET, decoded.toString());

    final DefinitionContext definitions = FhirDefinitionContext.of(LegacyTables.FHIR);
    final Dataset<Row> encoded =
        FhirReader.of(LegacyTables.spark(), definitions)
            .json()
            .read("Observation", decoded.resolve("Observation.*.ndjson").toString());
    Annotator.of(definitions, SchemaConfiguration.builder().build())
        .annotate("Observation", encoded)
        .write()
        .parquet(args[2]);
    LegacyTables.spark().stop();
  }
}
