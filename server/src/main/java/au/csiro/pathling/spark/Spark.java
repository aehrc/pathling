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

package au.csiro.pathling.spark;

import static java.util.Objects.requireNonNull;

import au.csiro.pathling.async.SparkJobListener;
import au.csiro.pathling.config.ServerConfiguration;
import jakarta.annotation.Nonnull;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.sql.SparkSession;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.AbstractEnvironment;
import org.springframework.core.env.EnumerablePropertySource;
import org.springframework.core.env.Environment;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.PropertyResolver;
import org.springframework.stereotype.Component;

/**
 * Provides an Apache Spark session for use by the Pathling server.
 *
 * @author John Grimes
 */
@Component
@Slf4j
public class Spark {

  /**
   * The Spark setting that selects which of Delta's connectors is used. The server always sets it
   * to {@code NONE}, which selects the v1 connector for every operation.
   */
  public static final String DELTA_CONNECTOR_MODE = "spark.databricks.delta.v2.enableMode";

  private Spark() {}

  /**
   * Builds and configures a Spark session for the Pathling server.
   *
   * @param configuration a {@link ServerConfiguration} object containing the parameters to use in
   *     the creation
   * @param environment Spring {@link Environment} from which to harvest Spark configuration
   * @param sparkListener a {@link SparkJobListener} that is used to monitor progress of jobs
   * @param sparkConfigurers a list of {@link SparkConfigurer} that should use to configure spark
   *     session
   * @return A shiny new {@link SparkSession}
   */
  @Bean(destroyMethod = "stop")
  @ConditionalOnMissingBean
  @Nonnull
  public static SparkSession build(
      @Nonnull final ServerConfiguration configuration,
      @Nonnull final Environment environment,
      @Nonnull final Optional<SparkJobListener> sparkListener,
      @Nonnull final List<SparkConfigurer> sparkConfigurers) {
    log.debug("Creating Spark session");

    // Pass through Spark configuration.
    resolveThirdPartyConfiguration(
        environment,
        List.of("spark."),
        property ->
            System.setProperty(property, requireNonNull(environment.getProperty(property))));

    final SparkSession spark =
        SparkSession.builder()
            .appName(configuration.getSpark().getAppName())
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            // Delta's v2 connector is built on the Delta kernel. The kernel on the class path is
            // the earlier release bundled in the Pathling library runtime, which the terminology
            // store depends on, so the v2 connector cannot be used. The v1 connector does not use
            // the kernel. This takes precedence over any value given in the configuration. See
            // the Delta Lake dependencies in the POM.
            .config(DELTA_CONNECTOR_MODE, "NONE")
            .getOrCreate();
    sparkListener.ifPresent(l -> spark.sparkContext().addSparkListener(l));

    // Configure user defined strategy and functions.
    for (final SparkConfigurer configurer : sparkConfigurers) {
      configurer.configure(spark);
    }

    // Pass through Hadoop filesystem configuration (S3, HTTP, HTTPS).
    resolveThirdPartyConfiguration(
        environment,
        List.of("fs.s3a.", "fs.http.", "fs.https."),
        property -> {
          final String value = requireNonNull(environment.getProperty(property));
          log.debug("Setting Hadoop configuration: {} = {}", property, value);
          spark.sparkContext().hadoopConfiguration().set(property, value);
        });

    return spark;
  }

  /**
   * Exposes the Hadoop {@link Configuration} carried by the running Spark session as a Spring bean.
   * Beans that need to access the warehouse via the Hadoop {@link org.apache.hadoop.fs.FileSystem}
   * API can inject this directly.
   *
   * @param sparkSession the running Spark session
   * @return the Hadoop configuration associated with the Spark context
   */
  @Bean
  @ConditionalOnMissingBean
  @Nonnull
  public static Configuration hadoopConfiguration(@Nonnull final SparkSession sparkSession) {
    return sparkSession.sparkContext().hadoopConfiguration();
  }

  private static void resolveThirdPartyConfiguration(
      @Nonnull final PropertyResolver resolver,
      @Nonnull final List<String> prefixes,
      @Nonnull final Consumer<String> setter) {
    // This goes through the properties within the Spring configuration and invokes the provided
    // setter function for each property that matches one of the supplied prefixes.
    final MutablePropertySources propertySources =
        ((AbstractEnvironment) resolver).getPropertySources();
    propertySources.stream()
        .filter(EnumerablePropertySource.class::isInstance)
        .flatMap(
            propertySource ->
                Arrays.stream(((EnumerablePropertySource<?>) propertySource).getPropertyNames()))
        .filter(property -> prefixes.stream().anyMatch(property::startsWith))
        .forEach(setter);
  }
}
