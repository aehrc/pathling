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

package au.csiro.pathling.library.io.sink;

import static au.csiro.pathling.io.TimestampStorage.OUTPUT_TIMESTAMP_TYPE;
import static au.csiro.pathling.io.TimestampStorage.TIMESTAMP_MICROS;

import au.csiro.pathling.io.TimestampStorage;
import au.csiro.pathling.sql.SessionOverrides;
import jakarta.annotation.Nonnull;
import java.util.Map;
import java.util.function.BiConsumer;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * Runs the writes of a sink so that they store timestamps as {@code INT64} microseconds adjusted to
 * UTC, the type the range annotations of a date are stored as (decision 138), whatever the session
 * that writes the data writes timestamps as.
 *
 * <p>Whether a write needs a copy of the session is decided for each write, from the session of the
 * dataset written, as that is the session whose setting governs the write. A session already at
 * {@code TIMESTAMP_MICROS} is written from directly. Any other is left as it is, and the write runs
 * from a copy of it with only {@link TimestampStorage#OUTPUT_TIMESTAMP_TYPE} set to {@code
 * TIMESTAMP_MICROS}.
 */
@Slf4j
final class MicrosecondWrites {

  /** The settings a copy of the session is given. */
  @Nonnull
  private static final Map<String, String> MICROS = Map.of(OUTPUT_TIMESTAMP_TYPE, TIMESTAMP_MICROS);

  private MicrosecondWrites() {}

  /**
   * Runs a write of a resource type's data, from the data's own session where it writes
   * microseconds, and otherwise from a copy of it that does.
   *
   * @param resourceType the resource type written, for the log
   * @param dataset the data to write
   * @param write the write, which receives the data and the session to write it from, and must
   *     finish before it returns
   */
  static void write(
      @Nonnull final String resourceType,
      @Nonnull final Dataset<Row> dataset,
      @Nonnull final BiConsumer<Dataset<Row>, SparkSession> write) {
    final SparkSession session = dataset.sparkSession();
    if (TimestampStorage.writesMicros(session)) {
      write.accept(dataset, session);
      return;
    }
    log.debug(
        "Writing {} from a copy of the session, which {}",
        resourceType,
        TimestampStorage.describe(session));
    SessionOverrides.withOverrides(
        dataset,
        MICROS,
        (rebound, copy) -> {
          write.accept(rebound, copy);
          return null;
        });
  }
}
