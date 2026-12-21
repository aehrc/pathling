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
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * Work that runs on a dataset bound to a borrowed Spark session, such as a write from a session
 * with some settings overridden.
 *
 * <p>The session is lent for the duration of {@link #apply} only. The action must finish its work,
 * including any write it starts, before it returns, and must not keep or return the session or a
 * dataset bound to it.
 *
 * @param <R> the type of the result of the action
 * @see SessionOverrides
 */
@FunctionalInterface
public interface SessionAction<R> {

  /**
   * Runs the action.
   *
   * @param dataset the data, bound to the borrowed session
   * @param session the borrowed session, for work that needs a session of its own, such as binding
   *     a Delta table
   * @return the result of the action
   */
  R apply(@Nonnull Dataset<Row> dataset, @Nonnull SparkSession session);
}
