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
import java.nio.file.Path;
import java.util.UUID;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.Import;

/**
 * Tests for {@link CatalogTableStore}, which keeps each resource type's Delta table as a table
 * named after the resource type within a Spark catalog schema.
 *
 * @author John Grimes
 */
@Import(FhirServerTestConfiguration.class)
@SpringBootUnitTest
class CatalogTableStoreTest extends TableStoreContractTest {

  @TempDir private Path tempDir;

  private String schema;

  private CatalogTableStore store;

  @BeforeEach
  void setUp() {
    // Each test gets its own schema, located in a temporary directory so that nothing is left in
    // the shared test warehouse.
    schema = "ts_" + UUID.randomUUID().toString().replace("-", "");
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

  @Nonnull
  @Override
  Dataset<Row> preservedPatientTable() {
    return sparkSession.read().table(schema + ".patient_legacy_layout");
  }

  // A table is kept as a copy in a second table in the schema, which the description names. The
  // copy holds data files of its own, so it can still be read once the table has been dropped.
  @Test
  void preservesTableAsACopyInTheSchema() {
    create(store, "Patient", patients("p1"));

    final String description = store.preserve("Patient", 0);
    sparkSession.sql("DROP TABLE " + schema + ".patient");

    assertThat(description).contains("copy").contains(schema + ".Patient_legacy_layout");
    assertThat(ids(preservedPatientTable())).containsExactly("p1");
  }

  // A table is described by its qualified name.
  @Test
  void describesTableByItsQualifiedName() {
    assertThat(store.describe("Patient")).isEqualTo(schema + ".Patient");
  }

  // A schema can be qualified with the name of its catalog, which is how a schema in a catalog
  // other than the session catalog is named.
  @Test
  void schemaCanBeQualifiedWithItsCatalog() {
    final CatalogTableStore qualified =
        new CatalogTableStore(sparkSession, "spark_catalog." + schema);

    create(qualified, "Patient", patients("p1"));

    assertThat(qualified.list()).containsExactly("Patient");
    assertThat(ids(qualified.read("Patient"))).containsExactly("p1");
    // The same table is visible through the unqualified store.
    assertThat(store.exists("Patient")).isTrue();
  }

  // Catalogs fold table names to lower case. A table is listed under the canonical resource type
  // code whatever the case of its name, including for resource types that are not part of FHIR.
  @Test
  void listsCanonicalResourceTypeCodes() {
    sparkSession.sql("CREATE TABLE " + schema + ".medicationrequest (id STRING) USING delta");
    sparkSession.sql("CREATE TABLE " + schema + ".viewdefinition (id STRING) USING delta");

    assertThat(store.list()).containsExactlyInAnyOrder("MedicationRequest", "ViewDefinition");
    assertThat(store.exists("MedicationRequest")).isTrue();
  }

  // Tables whose names are not resource types are not the server's to manage, and are not listed.
  @Test
  void ignoresTablesThatAreNotResourceTypes() {
    sparkSession.sql("CREATE TABLE " + schema + ".audit_log (id STRING) USING delta");

    assertThat(store.list()).isEmpty();
  }

  // A temporary view is visible in every schema. One that happens to be named after a resource type
  // must not be mistaken for a table in the store.
  @Test
  void ignoresTemporaryViews() {
    patients("p1").createOrReplaceTempView("encounter");
    try {
      assertThat(store.list()).isEmpty();
      assertThat(store.exists("Encounter")).isFalse();
    } finally {
      sparkSession.catalog().dropTempView("encounter");
    }
  }

  // A table in another format is listed, but does not exist as far as the server is concerned,
  // because merge, delete and history all need Delta.
  @Test
  void nonDeltaTableDoesNotExistAsTable() {
    sparkSession.sql("CREATE TABLE " + schema + ".condition (id STRING) USING parquet");

    assertThat(store.list()).containsExactly("Condition");
    assertThat(store.exists("Condition")).isFalse();
  }

  // A table is matched to a resource type code only when the code is in its canonical form. The
  // catalog would resolve a code in any case to the same table, and the server would then treat
  // "patient" and "Patient" as two resource types.
  @Test
  void matchesOnlyCanonicalResourceTypeCodes() {
    sparkSession.sql("CREATE TABLE " + schema + ".patient (id STRING) USING delta");

    assertThat(store.exists("Patient")).isTrue();
    assertThat(store.exists("patient")).isFalse();
    assertThat(store.exists("PATIENT")).isFalse();
  }

  // A schema that cannot be listed, such as one dropped while the server is running, is reported
  // to the caller as an unchecked exception that names the schema. The callers that tolerate a
  // listing failure catch unchecked exceptions, and Spark raises a checked one.
  @Test
  void listingFailureIsReported() {
    sparkSession.sql("DROP SCHEMA " + schema + " CASCADE");

    assertThatThrownBy(store::list)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(schema);
  }

  // A schema that does not exist is a configuration error. It is reported when the store is
  // created, with a message that names the schema and the setting it came from.
  @Test
  void missingSchemaIsRejected() {
    assertThatThrownBy(() -> new CatalogTableStore(sparkSession, "no_such_schema_3070"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no_such_schema_3070")
        .hasMessageContaining("pathling.storage.catalogSchema");
  }

  // A resource type code becomes part of a table name. Anything that is not a plain identifier has
  // no table, and is refused before it reaches the catalog. In particular, a code cannot be used to
  // reach a table in another schema.
  @Test
  void rejectsResourceCodesThatAreNotIdentifiers() {
    sparkSession.sql("CREATE TABLE " + schema + ".patient (id STRING) USING delta");

    assertThat(store.exists("Patient; DROP TABLE x")).isFalse();
    assertThat(store.exists(schema + ".Patient")).isFalse();
    assertThatThrownBy(() -> store.read(schema + ".Patient"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> store.deltaTable("Patient`"))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
