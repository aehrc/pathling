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

package au.csiro.pathling.test.integration;

import static org.awaitility.Awaitility.await;

import au.csiro.pathling.async.Job;
import au.csiro.pathling.async.JobRegistry;
import jakarta.annotation.Nonnull;
import java.util.concurrent.TimeUnit;
import org.apache.spark.sql.SparkSession;

/**
 * Returns a server shared by the nested classes of an integration test to the state that a server
 * of their own would have started in.
 *
 * @author John Grimes
 */
final class ServerReset {

  private ServerReset() {}

  /**
   * Stops every job that an earlier test started and did not wait for, such as a cancelled or
   * lenient export, and removes every job from the registry. A job left running could still be
   * reading or writing the warehouse that the next test is about to replace, and a job left in the
   * registry would be returned to a later request that matches the one that started it, with output
   * that has since been deleted.
   *
   * @param jobRegistry the registry of the server's jobs
   * @param spark the server's Spark session
   */
  static void stopJobs(@Nonnull final JobRegistry jobRegistry, @Nonnull final SparkSession spark) {
    for (final Job<?> job : jobRegistry.allJobs()) {
      if (!job.isTerminated()) {
        job.getResult().cancel(false);
        spark.sparkContext().cancelJobGroup(job.getId());
        await()
            .atMost(2, TimeUnit.MINUTES)
            .pollInterval(100, TimeUnit.MILLISECONDS)
            .until(job::isTerminated);
      }
      jobRegistry.remove(job);
    }
  }
}
