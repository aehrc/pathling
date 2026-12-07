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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.encoders.ViewDefinitionResource;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.source.LayoutDetector;
import au.csiro.pathling.library.io.source.StorageLayout;
import au.csiro.pathling.library.io.source.UnsupportedLayoutException;
import au.csiro.pathling.util.LogCapture;
import ca.uhn.fhir.parser.IParser;
import ch.qos.logback.classic.Level;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.hl7.fhir.instance.model.api.IBaseResource;
import org.hl7.fhir.r4.model.CodeType;
import org.hl7.fhir.r4.model.Enumerations.AdministrativeGender;
import org.hl7.fhir.r4.model.Observation;
import org.hl7.fhir.r4.model.Patient;
import org.hl7.fhir.r4.model.StringType;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * The behaviour of {@link LayoutMigrator} over every {@link TableStore}. The migrator converts
 * tables written in the layout that preceded Parquet on FHIR at startup, replacing each in place.
 * Each store has a subclass that supplies an empty store and the means to write a table into it, so
 * that tables under the warehouse path and tables in a catalog schema are held to the same
 * expectations.
 *
 * <p>Legacy-layout tables are written with the legacy encoders, which remain available to the
 * server, and Parquet on FHIR tables with {@link ResourceEncoding}.
 *
 * @author John Grimes
 */
abstract class LayoutMigratorContractTest {

  @Autowired protected SparkSession sparkSession;

  @Autowired protected PathlingContext pathlingContext;

  @Autowired protected FhirEncoders fhirEncoders;

  @Autowired protected IParser jsonParser;

  /**
   * Returns the store under test. It holds no tables at the start of each test.
   *
   * @return the store under test
   */
  @Nonnull
  abstract TableStore store();

  /**
   * Writes a new Delta table where the store keeps the table of the given name, without going
   * through the store.
   *
   * @param tableName the name of the table, which is a resource type code for a resource table
   * @param data the contents of the table
   */
  abstract void writeTable(@Nonnull String tableName, @Nonnull Dataset<Row> data);

  /**
   * Reads what the store kept of the Patient table as it was before its migration.
   *
   * @return the kept table
   */
  @Nonnull
  abstract Dataset<Row> keptPatientTable();

  /**
   * Returns the path or name under which the store keeps the Patient table as it was before its
   * migration, as it appears in the log.
   *
   * @return the location of the kept table
   */
  @Nonnull
  abstract String keptPatientTableLocation();

  /**
   * Returns the directory that holds the data files of the Patient table.
   *
   * @return the directory of the Patient table
   */
  @Nonnull
  abstract Path patientTableDirectory();

  // ---- conversion ----

  // A legacy table is replaced by one in the Parquet on FHIR layout, holding the same resources.
  @Test
  void migratesLegacyTableToParquetOnFhir() {
    final List<Patient> patients = List.of(patient("p1", "Smith"), patient("p2", "Jones"));
    writeLegacyTable("Patient", patients);

    newMigrator().migrate();

    final Dataset<Row> migrated = store().read("Patient");
    assertThat(LayoutDetector.detect(migrated.schema()).getLayout())
        .isEqualTo(StorageLayout.PARQUET_ON_FHIR);
    assertThat(json(ResourceEncoding.decode(pathlingContext, "Patient", migrated)))
        .containsExactlyElementsOf(json(patients));
  }

  // The table is replaced from a lazy read of itself. Every row of a table spread over several
  // files must survive, which holds because the replacement only marks the files it replaces as
  // removed rather than deleting them while they are being read.
  @Test
  void keepsEveryRowOfATableSpreadOverSeveralFiles() {
    final List<Patient> patients =
        IntStream.range(0, 500).mapToObj(i -> patient("p" + i, "Family" + i)).toList();
    writeTable("Patient", legacyDataset("Patient", patients).repartition(8));

    newMigrator().migrate();

    final Dataset<Row> migrated = store().read("Patient");
    assertThat(migrated.count()).isEqualTo(500);
    assertThat(migrated.select("id").distinct().count()).isEqualTo(500);
  }

  // The table is replaced in a single new version of itself. It is not removed and created again,
  // which would lose its history and leave no table if the migration stopped part of the way.
  @Test
  void replacesTheTableInOneNewVersion() {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith")));
    final long versionBefore = latestVersion("Patient");

    newMigrator().migrate();

    assertThat(latestVersion("Patient")).isEqualTo(versionBefore + 1);
    assertThat(
            LegacyLayoutConversion.isLegacy(store().readVersion("Patient", versionBefore).schema()))
        .isTrue();
  }

  // An empty legacy table becomes an empty table in the Parquet on FHIR layout, which still has
  // the id column the server selects and filters on.
  @Test
  void migratesEmptyLegacyTable() {
    writeLegacyTable("Patient", List.of());

    newMigrator().migrate();

    final Dataset<Row> migrated = store().read("Patient");
    assertThat(LegacyLayoutConversion.isLegacy(migrated.schema())).isFalse();
    assertThat(migrated.schema().fieldNames()).contains("id");
    assertThat(migrated.count()).isZero();
  }

  // The server's custom ViewDefinition type is migrated like any standard resource type.
  @Test
  void migratesLegacyViewDefinitionTable() {
    final ViewDefinitionResource viewDefinition = new ViewDefinitionResource();
    viewDefinition.setId("test-view");
    viewDefinition.setName(new StringType("test_view"));
    viewDefinition.setResource(new CodeType("Patient"));
    viewDefinition.setStatus(new CodeType("active"));
    writeLegacyTable("ViewDefinition", List.of(viewDefinition));

    newMigrator().migrate();

    final Dataset<Row> migrated = store().read("ViewDefinition");
    assertThat(LegacyLayoutConversion.isLegacy(migrated.schema())).isFalse();
    final List<IBaseResource> decoded =
        ResourceEncoding.decode(pathlingContext, "ViewDefinition", migrated);
    assertThat(decoded).hasSize(1);
    final ViewDefinitionResource result = (ViewDefinitionResource) decoded.get(0);
    assertThat(result.getIdPart()).isEqualTo("test-view");
    assertThat(result.getName().getValue()).isEqualTo("test_view");
    assertThat(result.getResource().getValue()).isEqualTo("Patient");
  }

  // ---- the table as it was before the migration ----

  // The table as it was before the migration is kept, in the legacy layout and with the resources
  // it held.
  @Test
  void keepsTheLegacyTable() {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith"), patient("p2", "Jones")));

    newMigrator().migrate();

    final Dataset<Row> kept = keptPatientTable();
    assertThat(LegacyLayoutConversion.isLegacy(kept.schema())).isTrue();
    assertThat(kept.select("id").as(Encoders.STRING()).collectAsList())
        .containsExactlyInAnyOrder("p1", "p2");
  }

  // What an earlier attempt kept, before stopping short of replacing the table, is itself replaced,
  // so that what is kept is always the table as it was immediately before its migration.
  @Test
  void replacesWhatAnEarlierAttemptKept() {
    writeLegacyTable("Patient", List.of(patient("stale", "Old"), patient("p1", "Smith")));
    store().preserve("Patient", latestVersion("Patient"));
    // The table changes between the earlier attempt and this one.
    store().deltaTable("Patient").delete(functions.col("id").equalTo("stale"));

    newMigrator().migrate();

    assertThat(keptPatientTable().select("id").as(Encoders.STRING()).collectAsList())
        .containsExactly("p1");
  }

  // What is kept is not a resource table: a second run neither migrates nor replaces it, and it is
  // not listed as a table of the store.
  @Test
  void aSecondRunLeavesTheKeptTableAlone() {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith")));
    newMigrator().migrate();
    // A change to the migrated table that a second attempt to keep it would carry over.
    store().deltaTable("Patient").delete(functions.col("id").equalTo("p1"));

    newMigrator().migrate();

    final Dataset<Row> kept = keptPatientTable();
    assertThat(LegacyLayoutConversion.isLegacy(kept.schema())).isTrue();
    assertThat(kept.select("id").as(Encoders.STRING()).collectAsList()).containsExactly("p1");
    assertThat(store().list()).containsExactly("Patient");
  }

  // ---- tables that are not migrated ----

  // A table already in the Parquet on FHIR layout is not written, so its version is unchanged.
  @Test
  void leavesParquetOnFhirTableUntouched() {
    writeTable(
        "Patient",
        ResourceEncoding.encode(pathlingContext, "Patient", List.of(patient("p1", "Smith"))));
    final long versionBefore = latestVersion("Patient");

    newMigrator().migrate();

    assertThat(latestVersion("Patient")).isEqualTo(versionBefore);
  }

  // A second run over a migrated store finds nothing to do and writes nothing.
  @Test
  void secondRunWritesNothing() {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith")));
    newMigrator().migrate();
    final long versionAfterFirstRun = latestVersion("Patient");

    newMigrator().migrate();

    assertThat(latestVersion("Patient")).isEqualTo(versionAfterFirstRun);
  }

  // A migration interrupted after some tables were converted continues where it stopped: the
  // converted table is left alone and the remaining legacy table is converted.
  @Test
  void continuesAfterPartialMigration() {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith")));
    newMigrator().migrate();
    final long patientVersion = latestVersion("Patient");
    final Observation observation = new Observation();
    observation.setId("o1");
    observation.setStatus(Observation.ObservationStatus.FINAL);
    writeLegacyTable("Observation", List.of(observation));

    newMigrator().migrate();

    assertThat(latestVersion("Patient")).isEqualTo(patientVersion);
    final Dataset<Row> observations = store().read("Observation");
    assertThat(LegacyLayoutConversion.isLegacy(observations.schema())).isFalse();
    assertThat(observations.count()).isEqualTo(1);
  }

  // A store that holds no tables has nothing to migrate.
  @Test
  void toleratesAnEmptyStore() {
    assertThatNoException().isThrownBy(() -> newMigrator().migrate());
  }

  // ---- failures ----

  // A table mixing the two layouts cannot be converted, so the migration fails with an error
  // naming the table and carrying the library's refusal as its cause, and the table is left as it
  // was.
  @Test
  void failsOnMixedLayoutTable() {
    writeTable(
        "Patient",
        legacyDataset("Patient", List.of(patient("p1", "Smith")))
            .withColumn("resourceType", functions.lit("Patient")));
    final long versionBefore = latestVersion("Patient");

    assertThatThrownBy(() -> newMigrator().migrate())
        .hasMessageContaining("Patient")
        .hasMessageContaining(store().describe("Patient"))
        .hasCauseInstanceOf(UnsupportedLayoutException.class);
    assertThat(latestVersion("Patient")).isEqualTo(versionBefore);
  }

  // A failure that Spark raises as a checked exception, such as a data file missing from the
  // table, also fails the migration with an error naming the table.
  @Test
  void namesTheTableWhenADataFileIsMissing() throws IOException {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith")));
    try (final var files = Files.list(patientTableDirectory())) {
      for (final Path file : files.filter(f -> f.toString().endsWith(".parquet")).toList()) {
        Files.delete(file);
      }
    }

    assertThatThrownBy(() -> newMigrator().migrate())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Failed to migrate the Patient table")
        .hasMessageContaining(store().describe("Patient"));
  }

  // ---- reporting ----

  // Each migrated table is reported with a warning naming the table, where the table as it was
  // before the migration is kept, and what the conversion could not recover.
  @Test
  void warnsWithLossesAndWhereTheLegacyTableIsKept() {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith")));

    try (final LogCapture logCapture = LogCapture.forClass(LayoutMigrator.class)) {
      newMigrator().migrate();

      assertThat(logCapture.events())
          .anySatisfy(
              event -> {
                assertThat(event.getLevel()).isEqualTo(Level.WARN);
                assertThat(event.getFormattedMessage())
                    .contains("Patient")
                    .contains(store().describe("Patient"))
                    .contains(keptPatientTableLocation())
                    .contains(LegacyLayoutConversion.LOSSES);
              });
      // The row count of the migrated table is reported once the migration completes.
      assertThat(logCapture.events())
          .anySatisfy(
              event -> {
                assertThat(event.getLevel()).isEqualTo(Level.INFO);
                assertThat(event.getFormattedMessage()).contains("Patient").contains("1 resource");
              });
    }
  }

  // ---- helpers ----

  @Nonnull
  protected LayoutMigrator newMigrator() {
    return new LayoutMigrator(pathlingContext, store());
  }

  @Nonnull
  protected static Patient patient(@Nonnull final String id, @Nonnull final String family) {
    final Patient patient = new Patient();
    patient.setId(id);
    patient.setGender(AdministrativeGender.FEMALE);
    patient.addName().setFamily(family).addGiven("Jane");
    patient.getBirthDateElement().setValueAsString("1970-01-02");
    return patient;
  }

  /** Builds a dataset of the given resources in the legacy layout. */
  @Nonnull
  protected Dataset<Row> legacyDataset(
      @Nonnull final String resourceType, @Nonnull final List<? extends IBaseResource> resources) {
    return sparkSession.createDataset(List.copyOf(resources), fhirEncoders.of(resourceType)).toDF();
  }

  /** Writes the table of a resource type, holding the given resources in the legacy layout. */
  protected void writeLegacyTable(
      @Nonnull final String resourceType, @Nonnull final List<? extends IBaseResource> resources) {
    writeTable(resourceType, legacyDataset(resourceType, resources));
  }

  /** Serialises resources as FHIR JSON in id order, so that their content can be compared. */
  @Nonnull
  private List<String> json(@Nonnull final List<? extends IBaseResource> resources) {
    return resources.stream()
        .sorted(Comparator.comparing(resource -> resource.getIdElement().getIdPart()))
        .map(jsonParser::encodeResourceToString)
        .toList();
  }

  protected long latestVersion(@Nonnull final String resourceType) {
    return store().deltaTable(resourceType).history(1).select("version").first().getLong(0);
  }
}
