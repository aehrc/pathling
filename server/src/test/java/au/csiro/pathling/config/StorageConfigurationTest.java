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

package au.csiro.pathling.config;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

/**
 * Tests for the binding of {@link StorageConfiguration} within the server configuration, and for
 * the validation of its settings.
 *
 * @author John Grimes
 */
class StorageConfigurationTest {

  @Configuration
  @EnableConfigurationProperties(ServerConfiguration.class)
  static class BindingConfiguration {}

  private Validator validator;

  @BeforeEach
  void setUp() {
    validator = Validation.buildDefaultValidatorFactory().getValidator();
  }

  // The pathling.storage.schemaAutoMerge setting was retired, because the Parquet on FHIR layout
  // widens tables to fit the data. A configuration written for an earlier release that still sets
  // it must continue to bind and validate, so that upgrading does not break startup.
  @Test
  void bindsConfigurationThatSetsTheRetiredSchemaAutoMergeSetting() {
    new ApplicationContextRunner()
        .withInitializer(new ConfigDataApplicationContextInitializer())
        .withUserConfiguration(BindingConfiguration.class)
        .withPropertyValues(
            "pathling.storage.schemaAutoMerge=true", "pathling.storage.databaseName=legacy")
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              assertThat(context.getBean(ServerConfiguration.class).getStorage().getDatabaseName())
                  .isEqualTo("legacy");
            });
  }

  // ---- catalogSchema ----

  // The setting that names a Spark catalog schema to keep the resource tables in is optional.
  // Leaving it unset keeps the tables under the warehouse path, so the default configuration must
  // remain valid.
  @Test
  void catalogSchemaIsUnsetByDefault() {
    final StorageConfiguration configuration = StorageConfiguration.builder().build();

    assertThat(configuration.getCatalogSchema()).isNull();
    assertThat(validator.validate(configuration)).isEmpty();
  }

  // A schema can be named by itself, qualified with its catalog, or qualified with a catalog and a
  // parent namespace.
  @ParameterizedTest
  @ValueSource(strings = {"fhir", "synthea.au_core_1k", "catalog.namespace.schema_2"})
  void acceptsDotSeparatedIdentifiers(final String catalogSchema) {
    final StorageConfiguration configuration =
        StorageConfiguration.builder().catalogSchema(catalogSchema).build();

    assertThat(validator.validate(configuration)).isEmpty();
  }

  // The name is used to build table names, so anything that is not a plain identifier is refused
  // when the configuration is bound: an empty value, empty parts, more than three parts, and
  // characters that would need quoting or could alter a statement.
  @ParameterizedTest
  @ValueSource(
      strings = {
        "",
        " ",
        ".schema",
        "catalog.",
        "catalog..schema",
        "a.b.c.d",
        "my-catalog.schema",
        "catalog.schema; DROP TABLE patient",
        "`catalog`.`schema`",
        "catalog.sch ema"
      })
  void rejectsAnythingElse(final String catalogSchema) {
    final StorageConfiguration configuration =
        StorageConfiguration.builder().catalogSchema(catalogSchema).build();

    assertThat(validator.validate(configuration))
        .extracting(violation -> violation.getPropertyPath().toString())
        .containsExactly("catalogSchema");
  }

  // The setting binds from pathling.storage.catalogSchema.
  @Test
  void bindsCatalogSchema() {
    new ApplicationContextRunner()
        .withInitializer(new ConfigDataApplicationContextInitializer())
        .withUserConfiguration(BindingConfiguration.class)
        .withPropertyValues("pathling.storage.catalogSchema=synthea.au_core_1k")
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              assertThat(context.getBean(ServerConfiguration.class).getStorage().getCatalogSchema())
                  .isEqualTo("synthea.au_core_1k");
            });
  }
}
