/*
 * This is a modified version of the Bunsen library, originally published at
 * https://github.com/cerner/bunsen.
 *
 * Bunsen is copyright 2017 Cerner Innovation, Inc., and is licensed under
 * the Apache License, version 2.0 (http://www.apache.org/licenses/LICENSE-2.0).
 *
 * These modifications are copyright 2018-2026 Commonwealth Scientific
 * and Industrial Research Organisation (CSIRO) ABN 41 687 119 230.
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
package au.csiro.pathling.sql;

import jakarta.annotation.Nonnull;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.classic.SparkSession;

/**
 * Runs work on a dataset from a copy of its Spark session with some SQL settings overridden,
 * leaving the session the dataset came from unchanged.
 *
 * <p>The copy is made with {@code cloneSession()}, so it carries all the state of the original
 * session: its settings, current catalog and database, temporary views, registered functions and
 * artifacts. The dataset is re-bound to the copy through its analysed plan, so values that depend
 * on the session, such as those fixed by its time zone, are not computed again in the copy.
 *
 * <p>The copy is lent to the action, which must finish its work before it returns and must not let
 * the copy, or a dataset bound to it, escape. The copy is never closed, because closing a session
 * stops the {@code SparkContext} it shares with the original. Its artifact manager is closed
 * instead, which releases the references to cached artifact blocks that the copy took from the
 * original.
 *
 * <p>{@code cloneSession()}, {@code Dataset.ofRows} and {@code artifactManager()} are {@code
 * private[sql]} in Scala but public in bytecode, which is why this class is written in Java.
 */
public final class SessionOverrides {

  private SessionOverrides() {}

  /**
   * Runs an action on a dataset bound to a copy of its session, with the given SQL settings set on
   * the copy.
   *
   * @param dataset the data, from a classic Spark session
   * @param settings the SQL settings to set on the copy, by name
   * @param action the work to run, which receives the re-bound dataset and the copy, and must
   *     finish before it returns
   * @param <R> the type of the result of the action
   * @return the result of the action
   * @throws IllegalStateException if the session of the dataset is not a classic Spark session
   */
  public static <R> R withOverrides(
      @Nonnull final Dataset<Row> dataset,
      @Nonnull final Map<String, String> settings,
      @Nonnull final SessionAction<R> action) {
    if (!(dataset.sparkSession() instanceof final SparkSession session)) {
      throw new IllegalStateException(
          "Pathling stores the range annotations only from a classic Spark session.");
    }
    final SparkSession copy = session.cloneSession();
    try {
      settings.forEach((key, value) -> copy.conf().set(key, value));
      final Dataset<Row> rebound =
          org.apache.spark.sql.classic.Dataset.ofRows(copy, dataset.queryExecution().analyzed());
      return action.apply(rebound, copy);
    } finally {
      copy.artifactManager().close();
    }
  }
}
