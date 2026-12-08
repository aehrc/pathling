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
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.Import;

/**
 * Tests for {@link LayoutMigrator} over a {@link CatalogTableStore}, where each table is a table in
 * a Spark catalog schema and the table as it was before its migration is kept as a copy in a second
 * table in the schema.
 *
 * @author John Grimes
 */
@Import(FhirServerTestConfiguration.class)
@SpringBootUnitTest
class CatalogLayoutMigratorTest extends LayoutMigratorContractTest {

  @TempDir private Path tempDir;

  private String schema;

  private CatalogTableStore store;

  @BeforeEach
  void setUp() {
    // Each test gets its own schema, located in a temporary directory so that nothing is left in
    // the shared test warehouse.
    schema = "lm_" + UUID.randomUUID().toString().replace("-", "");
    sparkSession.sql("CREATE SCHEMA " + schema + " LOCATION '" + tempDir.toUri() + "'");
    store = new CatalogTableStore(sparkSession, schema);
  }

  @AfterEach
  void tearDown() {
    sparkSession.sql("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
  }

  @Nonnull
  @Override
  TableStore store() {
    return store;
  }

  @Override
  void writeTable(@Nonnull final String tableName, @Nonnull final Dataset<Row> data) {
    data.write().format("delta").saveAsTable(schema + "." + tableName);
  }

  @Nonnull
  @Override
  Dataset<Row> keptPatientTable() {
    return sparkSession.read().table(schema + ".patient_legacy_layout");
  }

  @Nonnull
  @Override
  String keptPatientTableLocation() {
    return schema + ".Patient_legacy_layout";
  }

  @Nonnull
  @Override
  Path patientTableDirectory() {
    // The managed tables of the schema are directories within its location, named in lower case.
    return tempDir.resolve("patient");
  }

  // The copy does not depend on the table it was taken from, which a catalog can remove along with
  // its data files. It is still readable once the table has been dropped.
  @Test
  void copyOutlivesTheTable() {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith")));

    newMigrator().migrate();
    sparkSession.sql("DROP TABLE " + schema + ".patient");

    assertThat(keptPatientTable().select("id").as(Encoders.STRING()).collectAsList())
        .containsExactly("p1");
  }

  // Tables that are not the server's to manage are skipped and left untouched: a table whose name
  // is not a resource type, and a table named after a resource type that is not a Delta table.
  @Test
  void skipsTablesThatAreNotResourceTables() {
    // A legacy-layout table whose name is not a resource type.
    writeTable("audit_log", legacyDataset("Patient", List.of(patient("p1", "Smith"))));
    sparkSession.sql("CREATE TABLE " + schema + ".condition (id STRING) USING parquet");

    assertThatNoException().isThrownBy(() -> newMigrator().migrate());

    assertThat(LegacyLayoutConversion.isLegacy(sparkSession.table(schema + ".audit_log").schema()))
        .isTrue();
    assertThat(sparkSession.catalog().tableExists(schema + ".audit_log_legacy_layout")).isFalse();
    assertThat(sparkSession.catalog().tableExists(schema + ".condition_legacy_layout")).isFalse();
  }

  // The migrated table is served from the data source of the store, and the copy beside it is not.
  @Test
  void sourceServesTheMigratedTableAndNotTheCopy() {
    writeLegacyTable("Patient", List.of(patient("p1", "Smith")));

    newMigrator().migrate();

    assertThat(store.source(pathlingContext).getResourceTypes()).containsExactly("Patient");
  }
}
