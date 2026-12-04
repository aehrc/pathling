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

import au.csiro.pathling.definition.DefinitionContext;
import au.csiro.pathling.definition.fhir.FhirDefinitionContext;
import au.csiro.pathling.schema.SchemaConfiguration;
import ca.uhn.fhir.context.FhirContext;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.spark.sql.SparkSession;

/**
 * Fixtures shared by the transform tests: the R4 definitions, a Spark session, the transformer,
 * readers and writers over them, and the writing of a corpus of FHIR documents to a directory.
 */
final class TransformFixtures {

  /** The FHIR R4 definitions, built once because the HAPI context is expensive to create. */
  @Nonnull
  public static final DefinitionContext DEFINITIONS = FhirDefinitionContext.of(FhirContext.forR4());

  @Nullable private static SparkSession session;

  private TransformFixtures() {}

  /**
   * Returns the Spark session shared by the transform tests, created on first use. It is not
   * stopped between classes, because a Surefire fork runs several of them and a session is
   * expensive to build.
   */
  @Nonnull
  public static synchronized SparkSession spark() {
    if (session == null) {
      session =
          SparkSession.builder()
              .master("local[2]")
              .appName("io-transform-testing")
              .config("spark.driver.bindAddress", "localhost")
              .config("spark.driver.host", "localhost")
              .config("spark.ui.enabled", "false")
              .config("spark.sql.shuffle.partitions", "1")
              // Range annotations are stored as INT64 microseconds, as the sessions Pathling
              // builds write them (decision 138), so that the fixtures match the production layout.
              .config(TimestampStorage.OUTPUT_TIMESTAMP_TYPE, TimestampStorage.TIMESTAMP_MICROS)
              .getOrCreate();
      // The suite also runs with ANSI mode off, selected by the property that the fhirpath
      // harness reads, so that no conversion can depend on the setting.
      if ("false".equalsIgnoreCase(System.getProperty("pathling.test.ansiEnabled"))) {
        session.conf().set("spark.sql.ansi.enabled", false);
      }
    }
    return session;
  }

  /** Returns a transformer over the R4 definitions. */
  @Nonnull
  public static ResourceTransformer transformer() {
    return ResourceTransformer.of(DEFINITIONS);
  }

  /** Returns the reader of every format, over the R4 definitions and the shared session. */
  @Nonnull
  public static FhirReader fhirReader() {
    return FhirReader.of(spark(), DEFINITIONS);
  }

  /**
   * Returns the reader of every format, over the R4 definitions and the shared session, that stores
   * the ids and extensions of primitives (ticket 17).
   */
  @Nonnull
  public static FhirReader metadataReader() {
    return FhirReader.of(
        spark(), DEFINITIONS, SchemaConfiguration.builder().storePrimitiveMetadata(true).build());
  }

  /** Returns the writer of every format, over the R4 definitions. */
  @Nonnull
  public static FhirWriter fhirWriter() {
    return FhirWriter.of(DEFINITIONS);
  }

  /** Returns the reader of FHIR JSON, over the R4 definitions and the shared session. */
  @Nonnull
  public static FhirJsonReader reader() {
    return fhirReader().json();
  }

  /** Returns the writer of FHIR JSON, over the R4 definitions. */
  @Nonnull
  public static FhirJsonWriter writer() {
    return fhirWriter().json();
  }

  /**
   * Writes a corpus of FHIR documents to a directory, one per line, as newline-delimited JSON or
   * line-delimited XML, returning the path the reader is given.
   */
  @Nonnull
  public static String corpus(@Nonnull final Path directory, @Nonnull final String... documents) {
    final Path file = directory.resolve("resources.ndjson");
    try {
      Files.write(file, List.of(documents));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    return directory.toString();
  }
}
