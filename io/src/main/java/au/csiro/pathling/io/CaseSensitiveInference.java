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
import java.util.function.Supplier;
import org.apache.spark.sql.RuntimeConfig;
import org.apache.spark.sql.SparkSession;

/**
 * Runs Spark's inference of a schema from FHIR JSON or XML with case-sensitive names, so that keys
 * whose names differ only in case are kept as separate fields, and the schema check sees each of
 * them (R40).
 *
 * <p>Under Spark's default, case-insensitive analysis, its inference merges a nested key into
 * another of the same name in another case, and its XML inference does so at any depth, keeping one
 * spelling and losing the values of the other; its file sources refuse such keys within one
 * structure. Inferred case-sensitively, both spellings are fields of the schema, so a name that
 * differs only in case from one the definitions give fails the check, naming it. The setting is
 * restored once the schema is inferred, and the plans built from it are analysed as Spark's setting
 * decides.
 */
final class CaseSensitiveInference {

  /** Spark's setting for whether names are resolved case-sensitively. */
  @Nonnull private static final String CASE_SENSITIVE = "spark.sql.caseSensitive";

  private CaseSensitiveInference() {}

  /**
   * Runs an inference with case-sensitive names, restoring the setting it had afterwards.
   *
   * @param spark the session the inference runs in
   * @param inference the inference
   * @param <T> what the inference gives
   * @return what the inference gives
   */
  @Nonnull
  static <T> T infer(@Nonnull final SparkSession spark, @Nonnull final Supplier<T> inference) {
    final RuntimeConfig conf = spark.conf();
    final String previous = conf.get(CASE_SENSITIVE);
    conf.set(CASE_SENSITIVE, "true");
    try {
      return inference.get();
    } finally {
      conf.set(CASE_SENSITIVE, previous);
    }
  }
}
