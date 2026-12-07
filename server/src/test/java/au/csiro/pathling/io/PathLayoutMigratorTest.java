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

import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.util.FhirServerTestConfiguration;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.delta.DeltaLog;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.Import;

/**
 * Tests for {@link LayoutMigrator} over a {@link PathTableStore}, where each table is a directory
 * under the warehouse database path and the table as it was before its migration is kept as a
 * shallow clone beside it.
 *
 * @author John Grimes
 */
@Import(FhirServerTestConfiguration.class)
@SpringBootUnitTest
class PathLayoutMigratorTest extends LayoutMigratorContractTest {

  @TempDir private Path tempDir;

  private String databasePath;

  private PathTableStore store;

  @BeforeEach
  void setUp() {
    databasePath = tempDir.toAbsolutePath().toString();
    store = new PathTableStore(sparkSession, databasePath);
  }

  @Nonnull
  @Override
  TableStore store() {
    return store;
  }

  @Override
  void writeTable(@Nonnull final String tableName, @Nonnull final Dataset<Row> data) {
    data.write().format("delta").save(tablePath(tableName));
  }

  @Nonnull
  @Override
  Dataset<Row> keptPatientTable() {
    return sparkSession.read().format("delta").load(keptPatientTableLocation());
  }

  @Nonnull
  @Override
  String keptPatientTableLocation() {
    return databasePath + "/Patient.legacy-layout";
  }

  @Nonnull
  @Override
  Path patientTableDirectory() {
    return Path.of(tablePath("Patient"));
  }

  // The clone holds a log of its own and shares the table's data files rather than copying them.
  @Test
  void cloneSharesTheDataFilesOfTheTable() throws IOException {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith"), patient("p2", "Jones")));

    newMigrator().migrate();

    assertThat(keptPatientTable().count()).isEqualTo(2);
    try (final var files = Files.list(Path.of(keptPatientTableLocation()))) {
      assertThat(files.filter(file -> file.toString().endsWith(".parquet"))).isEmpty();
    }
  }

  // The clone stays readable once the table's own log no longer reaches the version before the
  // migration, as happens when Delta removes expired log files at the checkpoint the migration
  // writes. Time travel on the table cannot recover the data at that point; the clone can.
  @Test
  void cloneSurvivesTheRemovalOfTheTablesEarlierLog() throws IOException {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith")));
    final long versionBefore = latestVersion("Patient");

    newMigrator().migrate();
    final Path log = Path.of(tablePath("Patient"), "_delta_log");
    for (long version = 0; version <= versionBefore; version++) {
      Files.delete(log.resolve("%020d.json".formatted(version)));
    }
    DeltaLog.clearCache();

    assertThat(keptPatientTable().select("id").as(Encoders.STRING()).collectAsList())
        .containsExactly("p1");
  }

  // Entries that are not resource tables - stray files, directories that are not Delta tables,
  // tables whose name is not a supported resource type, and the server's other directories - are
  // skipped and left untouched.
  @Test
  void skipsEntriesThatAreNotResourceTables() throws IOException {
    Files.writeString(tempDir.resolve("stray-file.txt"), "not a table");
    Files.writeString(tempDir.resolve("Patient.parquet.txt"), "not a table");
    Files.createDirectory(tempDir.resolve("Observation.parquet"));
    Files.createDirectory(tempDir.resolve("jobs"));
    // A legacy-layout table whose name is not a supported resource type.
    writeTable("NotAResource", legacyDataset("Patient", List.of(patient("p1", "Smith"))));
    final long versionBefore = latestVersion("NotAResource");

    assertThatNoException().isThrownBy(() -> newMigrator().migrate());

    assertThat(latestVersion("NotAResource")).isEqualTo(versionBefore);
    assertThat(LegacyLayoutConversion.isLegacy(store.read("NotAResource").schema())).isTrue();
  }

  // A database directory that does not exist yet, as in a new warehouse, has nothing to migrate.
  @Test
  void toleratesMissingDatabaseDirectory() {
    final PathTableStore missing =
        new PathTableStore(
            sparkSession, tempDir.resolve("does-not-exist").toAbsolutePath().toString());

    assertThatNoException()
        .isThrownBy(() -> new LayoutMigrator(pathlingContext, missing).migrate());
  }

  @Nonnull
  private String tablePath(@Nonnull final String tableName) {
    return databasePath + "/" + tableName + ".parquet";
  }
}
