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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.util.FhirServerTestConfiguration;
import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.Import;

/**
 * Tests for {@link PathTableStore}, which keeps each resource type's Delta table in a {@code
 * [resource type].parquet} directory under the warehouse database path.
 *
 * @author John Grimes
 */
@Import(FhirServerTestConfiguration.class)
@SpringBootUnitTest
class PathTableStoreTest extends TableStoreContractTest {

  @TempDir private Path tempDir;

  private String databasePath;

  private PathTableStore store;

  @BeforeEach
  void setUp() {
    // The database directory is deliberately not created, as a new warehouse has none until the
    // first write.
    databasePath = tempDir.resolve("default").toAbsolutePath().toString();
    store = new PathTableStore(sparkSession, databasePath);
  }

  @Nonnull
  @Override
  TableStore store() {
    return store;
  }

  @Nonnull
  @Override
  Dataset<Row> preservedPatientTable() {
    return sparkSession.read().format("delta").load(databasePath + "/Patient.legacy-layout");
  }

  // A table is kept as a shallow clone in a directory beside it, which the description names. The
  // clone refers to the data files of the table rather than holding copies of them.
  @Test
  void preservesTableAsAShallowCloneBesideIt() throws IOException {
    create(store, "Patient", patients("p1"));

    final String description = store.preserve("Patient", 0);

    final Path clone = tempDir.resolve("default").resolve("Patient.legacy-layout");
    assertThat(description).contains("shallow clone").contains(clone.toString());
    assertThat(clone.resolve("_delta_log")).isDirectory();
    try (final var files = Files.list(clone)) {
      assertThat(files.filter(file -> file.toString().endsWith(".parquet"))).isEmpty();
    }
  }

  // A table is described by the path of its directory, which is where existing warehouses keep it.
  @Test
  void describesTableByItsPath() {
    assertThat(store.describe("Patient")).isEqualTo(databasePath + "/Patient.parquet");
  }

  // A table is written to the [resource type].parquet directory, so that a store over an existing
  // warehouse finds the tables that are already there.
  @Test
  void writesTableToParquetSuffixedDirectory() {
    create(store, "Patient", patients("p1"));

    assertThat(tempDir.resolve("default").resolve("Patient.parquet").resolve("_delta_log"))
        .isDirectory();
  }

  // Only directories with the table suffix are listed. Job output, staging directories and stray
  // files share the database directory and must not be mistaken for tables.
  @Test
  void listsOnlySuffixedDirectories() throws IOException {
    final Path database = Files.createDirectories(tempDir.resolve("default"));
    Files.createDirectories(database.resolve("Condition.parquet"));
    Files.createDirectories(database.resolve("jobs"));
    Files.writeString(database.resolve("stray.parquet"), "not a directory");

    assertThat(store.list()).containsExactly("Condition");
  }

  // A directory that carries the table suffix but holds no Delta log is listed, but is not a table.
  @Test
  void nonDeltaDirectoryDoesNotExistAsTable() throws IOException {
    Files.createDirectories(tempDir.resolve("default").resolve("Condition.parquet"));

    assertThat(store.list()).containsExactly("Condition");
    assertThat(store.exists("Condition")).isFalse();
  }

  // A database path that cannot be listed is reported to the caller, which decides whether the
  // failure matters. A scheme with no registered file system makes the listing fail.
  @Test
  void listingFailureIsReported() {
    final PathTableStore unreachable =
        new PathTableStore(sparkSession, "nosuchscheme://host/database");

    assertThatThrownBy(unreachable::list).isInstanceOf(UncheckedIOException.class);
  }
}
