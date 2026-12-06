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

import au.csiro.pathling.config.ServerConfiguration;
import au.csiro.pathling.config.StorageConfiguration;
import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.io.CatalogTableStore;
import au.csiro.pathling.io.DynamicDeltaSource;
import au.csiro.pathling.io.PathTableStore;
import au.csiro.pathling.io.TableStore;
import au.csiro.pathling.io.WarehouseMigrator;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import ca.uhn.fhir.context.FhirContext;
import ca.uhn.fhir.parser.IParser;
import jakarta.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.SparkSession;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

/**
 * Provides beans used within processing of FHIR requests within the server.
 *
 * @author John Grimes
 */
@Component
@Slf4j
public class Dependencies {

  private Dependencies() {}

  @Bean
  @ConditionalOnMissingBean
  @Nonnull
  static PathlingServerVersion serverVersion() {
    return new PathlingServerVersion();
  }

  @Bean
  @ConditionalOnMissingBean
  static PathlingContext pathlingContext(
      @Nonnull final SparkSession spark, @Nonnull final ServerConfiguration config) {
    return PathlingContext.builder(spark)
        .encodingConfiguration(config.getEncoding())
        .terminologyConfiguration(config.getTerminology())
        .build();
  }

  @Bean
  @ConditionalOnMissingBean
  @Nonnull
  static FhirContext fhirContext(@Nonnull final PathlingContext pathlingContext) {
    log.debug("Creating R4 FHIR context");
    return pathlingContext.getFhirContext();
  }

  @Bean
  @ConditionalOnMissingBean
  @Nonnull
  static IParser jsonParser(@Nonnull final FhirContext fhirContext) {
    return fhirContext.newJsonParser();
  }

  /**
   * Selects where the resource tables are kept: a schema in a Spark catalog when {@code
   * pathling.storage.catalogSchema} is set, and otherwise the warehouse path.
   */
  @Bean
  @ConditionalOnMissingBean
  @Nonnull
  static TableStore tableStore(
      @Nonnull final SparkSession spark, @Nonnull final ServerConfiguration serverConfiguration) {
    final StorageConfiguration storage = serverConfiguration.getStorage();
    final String catalogSchema = storage.getCatalogSchema();
    if (catalogSchema != null) {
      log.info("Resource tables are kept in the catalog schema {}", catalogSchema);
      return new CatalogTableStore(spark, catalogSchema);
    }
    final String databaseLocation = databaseLocation(storage);
    log.info("Resource tables are kept in the warehouse at {}", databaseLocation);
    return new PathTableStore(spark, databaseLocation);
  }

  @Bean
  @ConditionalOnMissingBean
  @Nonnull
  static QueryableDataSource deltaLake(
      @Nonnull final PathlingContext pathlingContext,
      @Nonnull final ServerConfiguration serverConfiguration,
      @Nonnull final TableStore store) {
    final StorageConfiguration storage = serverConfiguration.getStorage();
    if (storage.getCatalogSchema() == null) {
      // Migrate any tables in the layout written by earlier releases before the delegate scans the
      // warehouse, because the library refuses that layout. A table that cannot be migrated fails
      // this bean, and with it startup, rather than leaving the server unable to serve its data.
      // Earlier releases of the server did not keep tables in a catalog schema, so there is
      // nothing of theirs to migrate there.
      new WarehouseMigrator(pathlingContext, databaseLocation(storage)).migrate();
    }
    return new DynamicDeltaSource(pathlingContext, store.source(pathlingContext), store, storage);
  }

  /** Builds the location of the database directory within the warehouse. */
  @Nonnull
  private static String databaseLocation(@Nonnull final StorageConfiguration storage) {
    return storage.getWarehouseUrl() + "/" + storage.getDatabaseName();
  }

  @Bean
  @ConditionalOnMissingBean
  @Nonnull
  static FhirEncoders fhirEncoders(@Nonnull final PathlingContext pathlingContext) {
    return pathlingContext.getFhirEncoders();
  }

  /**
   * Exposes the nested {@link StorageConfiguration} as a top-level bean so that components which
   * only depend on storage settings can inject it directly without having to pull in the whole
   * {@link ServerConfiguration} object.
   */
  @Bean
  @ConditionalOnMissingBean
  @Nonnull
  static StorageConfiguration storageConfiguration(
      @Nonnull final ServerConfiguration serverConfiguration) {
    return serverConfiguration.getStorage();
  }
}
