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

import jakarta.annotation.Nonnull;
import java.util.function.Function;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.RuntimeConfig;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import scala.Option;
import scala.jdk.javaapi.CollectionConverters;

/**
 * Runs Spark's inference of a schema from FHIR JSON or XML with case-sensitive names, so that keys
 * whose names differ only in case are kept as separate fields, and the schema check sees each of
 * them (R40).
 *
 * <p>Under Spark's default, case-insensitive analysis, its inference merges a nested key into
 * another of the same name in another case, and its XML inference does so at any depth, keeping one
 * spelling and losing the values of the other; its file sources refuse such keys within one
 * structure. Inferred case-sensitively, both spellings are fields of the schema, and as FHIR names
 * are case-sensitive, the one the definitions do not give is dropped by the check and named in its
 * warning, while the defined one keeps its own values.
 *
 * <p>The inference runs in a session of its own, which shares the caller's Spark context but has
 * its own SQL configuration: a copy of every runtime setting of the caller's, file system settings
 * included, with names resolved case-sensitively. It is made the active session of the inferring
 * thread while the inference runs, which Spark holds per thread. The caller's configuration is
 * never changed, so inferences that overlap, and the caller's other queries, are not affected. Only
 * the schema leaves that session: the caller reads the data in its own session, with the schema
 * inferred.
 */
final class CaseSensitiveInference {

  /** Spark's setting for whether names are resolved case-sensitively. */
  @Nonnull private static final String CASE_SENSITIVE = "spark.sql.caseSensitive";

  private CaseSensitiveInference() {}

  /**
   * Infers a schema with case-sensitive names, in a session of its own that holds every setting of
   * the caller's session.
   *
   * <p>Every entry of the caller's configuration is copied where the new session does not already
   * hold it with the same value, including entries Spark does not register, such as file system
   * settings ({@code fs.s3a.*}, {@code fs.azure.account.key.*}), which Spark passes into the Hadoop
   * configuration of a read of files. A Spark core setting can still differ: Spark's session
   * builder writes the core settings it is given into an existing session's configuration, where
   * they have no effect, and a session refuses to set them. Such an entry is left as the new
   * session holds it.
   *
   * @param session the caller's session, whose configuration is left as it is
   * @param inference the inference, given the session to infer in
   * @return the schema inferred
   */
  @Nonnull
  static StructType infer(
      @Nonnull final SparkSession session,
      @Nonnull final Function<SparkSession, StructType> inference) {
    final SparkSession isolated = session.newSession();
    final RuntimeConfig conf = isolated.conf();
    CollectionConverters.asJava(session.conf().getAll())
        .forEach(
            (key, value) -> {
              if (!conf.getOption(key).contains(value)) {
                copy(conf, key, value);
              }
            });
    conf.set(CASE_SENSITIVE, "true");
    // Spark's XML inference takes the setting from the active session, which is held per thread,
    // so the isolated session is made active on this thread for the inference alone.
    final Option<SparkSession> active = SparkSession.getActiveSession();
    SparkSession.setActiveSession(isolated);
    try {
      return inference.apply(isolated);
    } finally {
      if (active.isDefined()) {
        SparkSession.setActiveSession(active.get());
      } else {
        SparkSession.clearActiveSession();
      }
    }
  }

  /** Sets an entry, leaving it as it is where the session refuses to set it. */
  private static void copy(
      @Nonnull final RuntimeConfig conf, @Nonnull final String key, @Nonnull final String value) {
    try {
      conf.set(key, value);
    } catch (final Exception e) {
      // A static SQL setting or a Spark core setting is refused with an AnalysisException; it
      // applies to the whole Spark context, not to a session, so the copy does without it.
      if (!(e instanceof AnalysisException)) {
        throw e;
      }
    }
  }

  /**
   * Returns documents of another session as a dataset of the session given, so that an inference
   * over them runs with that session's settings, which Spark takes from the session of the dataset
   * it infers from.
   *
   * @param isolated the session to infer in
   * @param documents the documents, of any session
   * @return the same documents, in the session given
   */
  @Nonnull
  static Dataset<String> documentsIn(
      @Nonnull final SparkSession isolated, @Nonnull final Dataset<String> documents) {
    return isolated.createDataset(documents.rdd(), Encoders.STRING());
  }
}
