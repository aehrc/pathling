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

package au.csiro.pathling;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import au.csiro.pathling.config.ServerConfiguration;
import au.csiro.pathling.config.StorageConfiguration;
import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.io.CatalogTableStore;
import au.csiro.pathling.io.PathTableStore;
import au.csiro.pathling.io.TableStore;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.source.LayoutDetector;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import au.csiro.pathling.library.io.source.StorageLayout;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.util.FhirServerTestConfiguration;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Patient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;

/**
 * Tests for the choice that {@link Dependencies} makes between keeping the resource tables under
 * the warehouse path and keeping them in a Spark catalog schema, and for the migration that it runs
 * over either before it builds the data source.
 *
 * @author John Grimes
 */
@Import(FhirServerTestConfiguration.class)
@SpringBootUnitTest
class DependenciesTableStoreTest {

  @Autowired private SparkSession sparkSession;

  @Autowired private PathlingContext pathlingContext;

  // The encoders for the layout written by earlier releases.
  @Autowired private FhirEncoders fhirEncoders;

  // With no catalog schema configured, the tables are kept where they have always been: under the
  // database directory within the warehouse.
  @Test
  void usesTheWarehousePathWhenNoCatalogSchemaIsSet() {
    final TableStore store = Dependencies.tableStore(sparkSession, configuration(null));

    assertThat(store).isInstanceOf(PathTableStore.class);
    assertThat(store.describe("Patient")).isEqualTo("file:///some/warehouse/db1/Patient.parquet");
  }

  // With a catalog schema configured, the tables are kept in that schema, and the warehouse path
  // is not used for them.
  @Test
  void usesTheCatalogSchemaWhenOneIsSet() {
    final TableStore store = Dependencies.tableStore(sparkSession, configuration("default"));

    assertThat(store).isInstanceOf(CatalogTableStore.class);
    assertThat(store.describe("Patient")).isEqualTo("default.Patient");
  }

  // A catalog schema that does not exist stops the server from starting, rather than leaving it
  // to serve an empty dataset.
  @Test
  void failsWhenTheCatalogSchemaDoesNotExist() {
    final ServerConfiguration configuration = configuration("no_such_schema_3070");

    assertThatThrownBy(() -> Dependencies.tableStore(sparkSession, configuration))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no_such_schema_3070");
  }

  // ---- migration at startup ----

  // A table under the warehouse path that is in the layout written by earlier releases is migrated
  // before the data source is built, and is then served from it.
  @Test
  void migratesLegacyTableUnderTheWarehousePath(@TempDir final Path tempDir) {
    final String warehouseUrl = "file://" + tempDir.toAbsolutePath();
    legacyPatients().write().format("delta").save(warehouseUrl + "/db1/Patient.parquet");
    final ServerConfiguration configuration = configuration(warehouseUrl, null);
    final TableStore store = Dependencies.tableStore(sparkSession, configuration);

    final QueryableDataSource source =
        Dependencies.deltaLake(pathlingContext, configuration, store);

    assertServedInParquetOnFhir(source);
  }

  // A table in a catalog schema that is in the layout written by earlier releases is migrated
  // before the data source is built, and is then served from it.
  @Test
  void migratesLegacyTableInTheCatalogSchema(@TempDir final Path tempDir) {
    final String schema = "dp_" + UUID.randomUUID().toString().replace("-", "");
    sparkSession.sql("CREATE SCHEMA " + schema + " LOCATION '" + tempDir.toUri() + "'");
    try {
      legacyPatients().write().format("delta").saveAsTable(schema + ".patient");
      final ServerConfiguration configuration = configuration(schema);
      final TableStore store = Dependencies.tableStore(sparkSession, configuration);

      final QueryableDataSource source =
          Dependencies.deltaLake(pathlingContext, configuration, store);

      assertServedInParquetOnFhir(source);
    } finally {
      sparkSession.sql("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
    }
  }

  /** Builds a dataset holding one Patient resource, p1, in the layout of earlier releases. */
  @Nonnull
  private Dataset<Row> legacyPatients() {
    final Patient patient = new Patient();
    patient.setId("p1");
    return sparkSession.createDataset(List.of(patient), fhirEncoders.of(Patient.class)).toDF();
  }

  /** Asserts that a data source serves the Patient resource p1 in the Parquet on FHIR layout. */
  private static void assertServedInParquetOnFhir(@Nonnull final QueryableDataSource source) {
    final Dataset<Row> patients = source.read("Patient");
    assertThat(LayoutDetector.detect(patients.schema()).getLayout())
        .isEqualTo(StorageLayout.PARQUET_ON_FHIR);
    assertThat(patients.select("id").collectAsList())
        .extracting(row -> row.getString(0))
        .containsExactly("p1");
  }

  @Nonnull
  private static ServerConfiguration configuration(@Nullable final String catalogSchema) {
    return configuration("file:///some/warehouse", catalogSchema);
  }

  @Nonnull
  private static ServerConfiguration configuration(
      @Nonnull final String warehouseUrl, @Nullable final String catalogSchema) {
    final ServerConfiguration configuration = new ServerConfiguration();
    configuration.setStorage(
        StorageConfiguration.builder()
            .warehouseUrl(warehouseUrl)
            .databaseName("db1")
            .catalogSchema(catalogSchema)
            .build());
    return configuration;
  }
}
