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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import scala.Option;

/**
 * Tests that case-sensitive inference leaves the caller's configuration as it is, and sees the
 * caller's runtime settings (R40).
 */
class CaseSensitiveInferenceTest {

  private static final String CASE_SENSITIVE = "spark.sql.caseSensitive";

  /**
   * Two inferences that overlap, the second starting while the first runs and ending after it, each
   * see names resolved case-sensitively, while the caller's session resolves them as it did
   * throughout, and afterwards.
   */
  @Test
  void overlappingInferencesLeaveTheCallersSettingUnchanged() throws Exception {
    final SparkSession spark = TransformFixtures.spark();
    final String before = spark.conf().get(CASE_SENSITIVE);
    final CountDownLatch firstStarted = new CountDownLatch(1);
    final CountDownLatch secondStarted = new CountDownLatch(1);
    final CountDownLatch firstEnded = new CountDownLatch(1);

    final CompletableFuture<List<String>> first =
        CompletableFuture.supplyAsync(
            () ->
                observed(
                    spark,
                    () -> {
                      firstStarted.countDown();
                      await(secondStarted);
                    }));
    await(firstStarted);
    final CompletableFuture<List<String>> second =
        CompletableFuture.supplyAsync(
            () ->
                observed(
                    spark,
                    () -> {
                      secondStarted.countDown();
                      await(firstEnded);
                    }));
    first.get(1, TimeUnit.MINUTES);
    firstEnded.countDown();
    second.get(1, TimeUnit.MINUTES);

    // Each inference sees true, and the caller sees its own setting, during and after both.
    assertEquals(List.of("true", before), first.get());
    assertEquals(List.of("true", before), second.get());
    assertEquals(before, spark.conf().get(CASE_SENSITIVE));
  }

  /**
   * A file system setting made at runtime on the caller's session, as session-scoped storage keys
   * are, reaches the inference of a read of files: the files are read through a file system Hadoop
   * finds only by that setting.
   */
  @Test
  void inferenceSeesTheCallersRuntimeFileSystemSettings(@TempDir final Path directory)
      throws Exception {
    final SparkSession spark = TransformFixtures.spark();
    Files.writeString(
        directory.resolve("patients.ndjson"),
        "{\"resourceType\":\"Patient\",\"id\":\"p1\",\"gender\":\"male\"}\n");
    final String implementation = "fs." + ScratchFileSystem.SCHEME + ".impl";
    final String noCache = "fs." + ScratchFileSystem.SCHEME + ".impl.disable.cache";
    spark.conf().set(implementation, ScratchFileSystem.class.getName());
    spark.conf().set(noCache, "true");
    try {
      final List<String> read =
          TransformFixtures.fhirReader()
              .json()
              .read("Patient", ScratchFileSystem.SCHEME + "://" + directory.toAbsolutePath())
              .toJSON()
              .collectAsList();

      assertEquals(
          List.of("{\"resourceType\":\"Patient\",\"id\":\"p1\",\"gender\":\"male\"}"), read);
    } finally {
      spark.conf().unset(implementation);
      spark.conf().unset(noCache);
    }
  }

  /**
   * A Spark core setting that Spark's session builder wrote into the caller's existing session,
   * where it has no effect, does not stop the inference, though a session refuses to set it.
   */
  @Test
  void aCoreSettingTheBuilderWroteIntoTheCallersSessionIsLeftOut() {
    final SparkSession caller = TransformFixtures.spark().newSession();
    final Option<SparkSession> active = SparkSession.getActiveSession();
    SparkSession.setActiveSession(caller);
    try {
      final SparkSession built =
          SparkSession.builder()
              .config("spark.jars.packages", "org.example:none:1.0")
              .getOrCreate();
      assertSame(caller, built);
      assertEquals("org.example:none:1.0", built.conf().get("spark.jars.packages"));

      final String[] seen = new String[1];
      CaseSensitiveInference.infer(
          built,
          isolated -> {
            seen[0] = isolated.conf().get(CASE_SENSITIVE);
            return new StructType();
          });

      assertEquals("true", seen[0]);
    } finally {
      if (active.isDefined()) {
        SparkSession.setActiveSession(active.get());
      } else {
        SparkSession.clearActiveSession();
      }
    }
  }

  /**
   * Runs an inference that waits as it is told, returning the setting it sees and the setting the
   * caller's session has while it runs.
   */
  private static List<String> observed(final SparkSession spark, final Runnable wait) {
    final String[] seen = new String[2];
    CaseSensitiveInference.infer(
        spark,
        isolated -> {
          wait.run();
          seen[0] = isolated.conf().get(CASE_SENSITIVE);
          seen[1] = spark.conf().get(CASE_SENSITIVE);
          return new StructType();
        });
    return List.of(seen);
  }

  private static void await(final CountDownLatch latch) {
    try {
      if (!latch.await(1, TimeUnit.MINUTES)) {
        throw new IllegalStateException("Timed out waiting for the other inference.");
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
