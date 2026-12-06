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
import au.csiro.pathling.io.CatalogTableStore;
import au.csiro.pathling.io.PathTableStore;
import au.csiro.pathling.io.TableStore;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.util.FhirServerTestConfiguration;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;

/**
 * Tests for the choice that {@link Dependencies} makes between keeping the resource tables under
 * the warehouse path and keeping them in a Spark catalog schema.
 *
 * @author John Grimes
 */
@Import(FhirServerTestConfiguration.class)
@SpringBootUnitTest
class DependenciesTableStoreTest {

  @Autowired private SparkSession sparkSession;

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

  @Nonnull
  private static ServerConfiguration configuration(@Nullable final String catalogSchema) {
    final ServerConfiguration configuration = new ServerConfiguration();
    configuration.setStorage(
        StorageConfiguration.builder()
            .warehouseUrl("file:///some/warehouse")
            .databaseName("db1")
            .catalogSchema(catalogSchema)
            .build());
    return configuration;
  }
}
