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

import static org.apache.spark.sql.functions.col;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import au.csiro.pathling.cache.CacheableDatabase;
import au.csiro.pathling.config.ServerConfiguration;
import au.csiro.pathling.config.StorageConfiguration;
import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.errors.ResourceNotFoundError;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.SaveMode;
import au.csiro.pathling.operations.bulkimport.ImportExecutor;
import au.csiro.pathling.operations.bulkimport.ImportFormat;
import au.csiro.pathling.operations.bulkimport.ImportRequest;
import au.csiro.pathling.operations.delete.DeleteExecutor;
import au.csiro.pathling.operations.update.UpdateExecutor;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.util.FhirServerTestConfiguration;
import au.csiro.pathling.util.LogCapture;
import ch.qos.logback.classic.Level;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Enumerations.AdministrativeGender;
import org.hl7.fhir.r4.model.Patient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

/**
 * Tests that the server's storage components work over a Spark catalog schema: the data source,
 * update, delete, import, cache key, schema migration and snapshot. Each of these has its own tests
 * over the warehouse path; these tests run them together over a {@link CatalogTableStore}, wired as
 * they are when {@code pathling.storage.catalogSchema} is set.
 *
 * @author John Grimes
 */
@Import(FhirServerTestConfiguration.class)
@SpringBootUnitTest
class CatalogStorageTest {

  private static final Path IMPORT_DATA = Path.of("src/test/resources/import-data/ndjson");

  @Autowired private SparkSession sparkSession;

  @Autowired private PathlingContext pathlingContext;

  @Autowired private ServerConfiguration serverConfiguration;

  @TempDir private Path tempDir;

  private String schema;

  private CatalogTableStore store;

  private CacheableDatabase cacheableDatabase;

  private DynamicDeltaSource dataSource;

  private UpdateExecutor updateExecutor;

  private DeleteExecutor deleteExecutor;

  private FhirEncoders fhirEncoders;

  @BeforeEach
  void setUp() {
    // The server takes its encoders from the Pathling context, so that import, which encodes
    // through the context, and update, which encodes directly, write the same schema.
    fhirEncoders = pathlingContext.getFhirEncoders();
    schema = "cs_" + UUID.randomUUID().toString().replace("-", "");
    sparkSession.sql("CREATE SCHEMA " + schema + " LOCATION '" + tempDir.toUri() + "'");
    store = new CatalogTableStore(sparkSession, schema);
    wireComponents(false);
  }

  @AfterEach
  void tearDown() {
    sparkSession.sql("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
  }

  // ---- create, read, update, delete ----

  // The first write of a resource type creates its table in the schema, and the resource can then
  // be read through the data source and is enumerated by it.
  @Test
  void firstWriteCreatesTableInTheSchema() {
    assertThat(dataSource.read("Patient").count()).isZero();

    updateExecutor.merge("Patient", patient("p1", AdministrativeGender.MALE));

    assertThat(sparkSession.catalog().tableExists(schema + ".patient")).isTrue();
    assertThat(ids(dataSource.read("Patient"))).containsExactly("p1");
    assertThat(dataSource.getResourceTypes()).containsExactly("Patient");
  }

  // A later write of the same resource updates it in place, and a write of a new resource adds it.
  @Test
  void laterWritesMergeIntoTheTable() {
    updateExecutor.merge("Patient", patient("p1", AdministrativeGender.MALE));

    updateExecutor.merge(
        "Patient",
        List.of(
            patient("p1", AdministrativeGender.FEMALE), patient("p2", AdministrativeGender.MALE)));

    final Dataset<Row> patients = dataSource.read("Patient");
    assertThat(ids(patients)).containsExactlyInAnyOrder("p1", "p2");
    assertThat(patients.filter(col("id").equalTo("p1")).select("gender").first().getString(0))
        .isEqualTo("female");
  }

  // A delete removes the resource from its table, and leaves the others.
  @Test
  void deleteRemovesTheResource() {
    updateExecutor.merge(
        "Patient",
        List.of(
            patient("p1", AdministrativeGender.MALE), patient("p2", AdministrativeGender.MALE)));

    deleteExecutor.delete("Patient", "p1");

    assertThat(ids(dataSource.read("Patient"))).containsExactly("p2");
  }

  // Deleting a resource that is not there is reported as not found, whether its table exists or
  // not.
  @Test
  void deleteOfMissingResourceIsNotFound() {
    assertThatThrownBy(() -> deleteExecutor.delete("Patient", "p1"))
        .isInstanceOf(ResourceNotFoundError.class);

    updateExecutor.merge("Patient", patient("p2", AdministrativeGender.MALE));

    assertThatThrownBy(() -> deleteExecutor.delete("Patient", "p1"))
        .isInstanceOf(ResourceNotFoundError.class);
  }

  // ---- tables that were already in the schema ----

  // Tables written to the schema before the server starts, such as by write().tables() in the
  // library API, are served without being read first. Catalogs fold their names to lower case.
  @Test
  void existingTablesAreServed() {
    encode(patient("p1", AdministrativeGender.MALE))
        .write()
        .format("delta")
        .saveAsTable(schema + ".patient");
    wireComponents(false);

    assertThat(dataSource.getResourceTypes()).containsExactly("Patient");
    assertThat(ids(dataSource.read("Patient"))).containsExactly("p1");

    // An existing table is merged into rather than replaced.
    updateExecutor.merge("Patient", patient("p2", AdministrativeGender.MALE));
    assertThat(ids(dataSource.read("Patient"))).containsExactlyInAnyOrder("p1", "p2");
  }

  // A table in another format cannot be merged into or deleted from, so it is left out of the data
  // source, and a warning at startup names it.
  @Test
  void nonDeltaTableIsSkippedWithAWarning() {
    sparkSession.sql("CREATE TABLE " + schema + ".condition (id STRING) USING parquet");

    try (final LogCapture logCapture = LogCapture.forClass(CatalogTableStore.class)) {
      wireComponents(false);

      assertThat(dataSource.read("Condition").count()).isZero();
      assertThat(logCapture.events())
          .anySatisfy(
              event -> {
                assertThat(event.getLevel()).isEqualTo(Level.WARN);
                assertThat(event.getFormattedMessage())
                    .contains(schema + ".Condition")
                    .contains("not a Delta table");
              });
    }
  }

  // ---- import ----

  // An import writes each resource type to its table in the schema, and a later import in merge
  // mode adds to what is there.
  @Test
  void importWritesToTheSchema() {
    final ImportExecutor importExecutor =
        new ImportExecutor(
            Optional.empty(),
            pathlingContext,
            store,
            serverConfiguration,
            cacheableDatabase,
            true,
            dataSource);
    final String patientUrl = "file://" + IMPORT_DATA.resolve("Patient.ndjson").toAbsolutePath();

    importExecutor.execute(importRequest(patientUrl, SaveMode.OVERWRITE), "job-1");

    final long imported = dataSource.read("Patient").count();
    assertThat(imported).isPositive();
    assertThat(sparkSession.catalog().tableExists(schema + ".patient")).isTrue();

    updateExecutor.merge("Patient", patient("extra", AdministrativeGender.MALE));
    importExecutor.execute(importRequest(patientUrl, SaveMode.MERGE), "job-2");

    assertThat(dataSource.read("Patient").count()).isEqualTo(imported + 1);
  }

  // ---- cache key ----

  // The cache key is derived from the history of the tables in the schema: there is none while the
  // schema is empty, and it is present once a table has been written.
  @Test
  void cacheKeyFollowsWritesToTheSchema() {
    assertThat(cacheableDatabase.getCacheKey()).isEmpty();

    updateExecutor.merge("Patient", patient("p1", AdministrativeGender.MALE));

    assertThat(cacheableDatabase.getCacheKey()).isPresent();
    // A component started over the same schema derives the same key from the same history.
    assertThat(new CacheableDatabase(sparkSession, store, inlineExecutor()).getCacheKey())
        .isEqualTo(cacheableDatabase.getCacheKey());
  }

  // ---- schema migration ----

  // A table that is missing fields the encoders produce is reported as drifted at startup, and
  // requests against it are refused, when schema migration is disabled.
  @Test
  void driftedTableIsGuardedWhenMigrationIsDisabled() {
    encode(patient("p1", AdministrativeGender.MALE))
        .drop("gender")
        .write()
        .format("delta")
        .saveAsTable(schema + ".patient");

    wireComponents(false);

    assertThatThrownBy(() -> dataSource.read("Patient")).isInstanceOf(SchemaDriftError.class);
  }

  // The same table is migrated at startup when schema migration is enabled: the missing field is
  // added, the existing row is kept, and the table can be read and written.
  @Test
  void driftedTableIsMigratedWhenMigrationIsEnabled() {
    encode(patient("p1", AdministrativeGender.MALE))
        .drop("gender")
        .write()
        .format("delta")
        .saveAsTable(schema + ".patient");

    wireComponents(true);

    final Dataset<Row> patients = dataSource.read("Patient");
    assertThat(patients.schema().fieldNames()).contains("gender");
    assertThat(ids(patients)).containsExactly("p1");

    updateExecutor.merge("Patient", patient("p2", AdministrativeGender.FEMALE));
    assertThat(ids(dataSource.read("Patient"))).containsExactlyInAnyOrder("p1", "p2");
  }

  // ---- snapshot ----

  // A snapshot pins each table at its current version, so that an export reading through it does
  // not see writes made after the snapshot was taken.
  @Test
  void snapshotDoesNotSeeLaterWrites() {
    updateExecutor.merge("Patient", patient("p1", AdministrativeGender.MALE));

    final SnapshotDeltaSource snapshot = dataSource.snapshot();
    updateExecutor.merge("Patient", patient("p2", AdministrativeGender.MALE));

    assertThat(snapshot.getPinnedVersions()).containsOnlyKeys("Patient");
    assertThat(ids(snapshot.read("Patient"))).containsExactly("p1");
    assertThat(ids(dataSource.read("Patient"))).containsExactlyInAnyOrder("p1", "p2");
  }

  // ---- helpers ----

  /**
   * Builds the storage components over the catalog store in the order the server does at startup:
   * schema migration, then the data source, then the executors.
   */
  private void wireComponents(final boolean schemaAutoMerge) {
    final StorageConfiguration storageConfiguration =
        StorageConfiguration.builder()
            .catalogSchema(schema)
            .cacheDatasets(false)
            .schemaAutoMerge(schemaAutoMerge)
            .build();
    final Set<String> driftedTypes =
        new SchemaMigrator(sparkSession, fhirEncoders, store, schemaAutoMerge).migrate();
    dataSource =
        new DynamicDeltaSource(
            pathlingContext,
            store.source(pathlingContext),
            sparkSession,
            store,
            fhirEncoders,
            storageConfiguration,
            driftedTypes);
    cacheableDatabase = new CacheableDatabase(sparkSession, store, inlineExecutor());
    updateExecutor =
        new UpdateExecutor(
            pathlingContext,
            fhirEncoders,
            store,
            cacheableDatabase,
            storageConfiguration,
            dataSource);
    deleteExecutor = new DeleteExecutor(store, cacheableDatabase);
  }

  /** An executor that runs each task on the calling thread, so that cache keys are settled. */
  @Nonnull
  private static ThreadPoolTaskExecutor inlineExecutor() {
    return new ThreadPoolTaskExecutor() {
      @Override
      public void execute(@Nonnull final Runnable task) {
        task.run();
      }
    };
  }

  @Nonnull
  private static ImportRequest importRequest(
      @Nonnull final String patientUrl, @Nonnull final SaveMode saveMode) {
    return new ImportRequest(
        "http://example.com/fhir/$import",
        Map.of("Patient", List.of(patientUrl)),
        saveMode,
        ImportFormat.NDJSON);
  }

  @Nonnull
  private Dataset<Row> encode(@Nonnull final Patient patient) {
    return sparkSession.createDataset(List.of(patient), fhirEncoders.of(Patient.class)).toDF();
  }

  @Nonnull
  private static Patient patient(@Nonnull final String id, final AdministrativeGender gender) {
    final Patient patient = new Patient();
    patient.setId(id);
    patient.setGender(gender);
    return patient;
  }

  @Nonnull
  private static List<String> ids(@Nonnull final Dataset<Row> dataset) {
    return dataset.select("id").collectAsList().stream().map(row -> row.getString(0)).toList();
  }
}
