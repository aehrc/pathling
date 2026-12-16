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

package au.csiro.pathling;

import static org.assertj.core.api.Assertions.assertThat;

import au.csiro.pathling.cache.CacheableDatabase;
import au.csiro.pathling.io.PathTableStore;
import au.csiro.pathling.test.SpringBootUnitTest;
import au.csiro.pathling.util.FhirServerTestConfiguration;
import au.csiro.pathling.util.TestDataSetup;
import io.delta.tables.DeltaTable;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Optional;
import org.apache.commons.io.FileUtils;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.StorageLevel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;

/**
 * Tests for {@link CacheableDatabase}, which manages cache keys derived from Delta Lake table
 * timestamps. These cache keys are used for HTTP ETag generation to support client-side caching of
 * search results.
 *
 * @author Felix Naumann
 * @author John Grimes
 */
@Import(FhirServerTestConfiguration.class)
@SpringBootUnitTest
class CacheableDatabaseTest {

  private CacheableDatabase cacheableDatabase;

  @Autowired private SparkSession sparkSession;

  @TempDir private Path tempDir;

  @Test
  void cacheKeyIsEmptyIfNoFiles() {
    cacheableDatabase =
        new CacheableDatabase(
            sparkSession, new PathTableStore(sparkSession, "file://" + tempDir.resolve("delta")));
    assertThat(cacheableDatabase.getCacheKey()).isEmpty();
  }

  @Test
  void cacheKeyIsPresentWhenFilesExist() {
    TestDataSetup.copyTestDataToTempDir(tempDir);
    cacheableDatabase =
        new CacheableDatabase(
            sparkSession, new PathTableStore(sparkSession, "file://" + tempDir.resolve("delta")));
    assertThat(cacheableDatabase.getCacheKey()).isPresent();
  }

  @Test
  void cacheKeyIsSameForSameFiles() {
    TestDataSetup.copyTestDataToTempDir(tempDir);
    cacheableDatabase =
        new CacheableDatabase(
            sparkSession, new PathTableStore(sparkSession, "file://" + tempDir.resolve("delta")));
    final CacheableDatabase other =
        new CacheableDatabase(
            sparkSession, new PathTableStore(sparkSession, "file://" + tempDir.resolve("delta")));
    assertThat(cacheableDatabase.getCacheKey()).isEqualTo(other.getCacheKey());
    assertThat(cacheableDatabase.cacheKeyMatches(other.getCacheKey().orElse(""))).isTrue();
  }

  @Test
  void invalidateUpdatesCacheKeyBeforeReturning() {
    // A full invalidation must refresh the cache key before it returns, so that a request made
    // after the write is not answered with 304 Not Modified for the data from before it.
    TestDataSetup.copyTestDataToTempDir(tempDir);
    final String databasePath = "file://" + tempDir.resolve("delta");
    cacheableDatabase =
        new CacheableDatabase(sparkSession, new PathTableStore(sparkSession, databasePath));
    final String originalCacheKey = cacheableDatabase.getCacheKey().orElse("");
    assertThat(originalCacheKey).isNotEmpty();

    appendToPatientTable(databasePath);
    cacheableDatabase.invalidate();

    assertThat(cacheableDatabase.getCacheKey()).isPresent().get().isNotEqualTo(originalCacheKey);
    assertThat(cacheableDatabase.cacheKeyMatches(originalCacheKey)).isFalse();
  }

  @Test
  void invalidateWithResourceCodeUpdatesCacheKeyBeforeReturning() {
    // Invalidating a single table must refresh the cache key from that table's latest Delta
    // timestamp before it returns, for the same reason as the full invalidation.
    TestDataSetup.copyTestDataToTempDir(tempDir);
    final String databasePath = "file://" + tempDir.resolve("delta");
    cacheableDatabase =
        new CacheableDatabase(sparkSession, new PathTableStore(sparkSession, databasePath));
    final String originalCacheKey = cacheableDatabase.getCacheKey().orElse("");
    assertThat(originalCacheKey).isNotEmpty();

    appendToPatientTable(databasePath);
    cacheableDatabase.invalidate("Patient");

    assertThat(cacheableDatabase.getCacheKey()).isPresent().get().isNotEqualTo(originalCacheKey);
    assertThat(cacheableDatabase.cacheKeyMatches(originalCacheKey)).isFalse();
  }

  @Test
  void invalidateWithResourceCodeCompletesQuickly() {
    // Invalidating a single table queries only that table, rather than scanning every table in the
    // database, so it adds little to the time taken by the write that precedes it.
    TestDataSetup.copyTestDataToTempDir(tempDir);
    final String databasePath = "file://" + tempDir.resolve("delta");
    cacheableDatabase =
        new CacheableDatabase(sparkSession, new PathTableStore(sparkSession, databasePath));

    final long startTime = System.currentTimeMillis();
    cacheableDatabase.invalidate("Patient");
    final long duration = System.currentTimeMillis() - startTime;

    assertThat(duration).isLessThan(1000);
    assertThat(cacheableDatabase.getCacheKey()).isPresent();
  }

  @Test
  void invalidateWithInaccessibleTableKeepsCacheKey() {
    // The write has already succeeded by the time the cache is invalidated, so a table that cannot
    // be read must not cause the invalidation to throw. The previous cache key is kept.
    TestDataSetup.copyTestDataToTempDir(tempDir);
    final String databasePath = "file://" + tempDir.resolve("delta");
    cacheableDatabase =
        new CacheableDatabase(sparkSession, new PathTableStore(sparkSession, databasePath));
    final Optional<String> originalCacheKey = cacheableDatabase.getCacheKey();
    assertThat(originalCacheKey).isPresent();

    cacheableDatabase.invalidate("Missing");

    assertThat(cacheableDatabase.getCacheKey()).isEqualTo(originalCacheKey);
  }

  /**
   * Appends a row to the Patient table, creating a new Delta version with a newer timestamp.
   *
   * @param databasePath the path to the database
   */
  private void appendToPatientTable(final String databasePath) {
    final String patientTablePath = databasePath + "/Patient.parquet";
    final DeltaTable patientTable = DeltaTable.forPath(sparkSession, patientTablePath);
    patientTable.toDF().limit(1).write().format("delta").mode("append").save(patientTablePath);
  }

  @Test
  void invalidateNowReturnsRefreshedKey() {
    // A write made directly to a table, as an external process would, is reflected in the key
    // returned by invalidateNow.
    TestDataSetup.copyTestDataToTempDir(tempDir);
    final String databasePath = "file://" + tempDir.resolve("delta");
    cacheableDatabase =
        new CacheableDatabase(sparkSession, new PathTableStore(sparkSession, databasePath));
    final String originalCacheKey = cacheableDatabase.getCacheKey().orElseThrow();
    appendToPatientTable(databasePath);

    final Optional<String> refreshed = cacheableDatabase.invalidateNow();

    assertThat(refreshed).isPresent().isEqualTo(cacheableDatabase.getCacheKey());
    assertThat(refreshed.orElseThrow()).isNotEqualTo(originalCacheKey);
  }

  @Test
  void invalidateNowReturnsSameKeyWhenNothingChanged() {
    TestDataSetup.copyTestDataToTempDir(tempDir);
    cacheableDatabase =
        new CacheableDatabase(
            sparkSession, new PathTableStore(sparkSession, "file://" + tempDir.resolve("delta")));
    final Optional<String> originalCacheKey = cacheableDatabase.getCacheKey();

    assertThat(cacheableDatabase.invalidateNow()).isPresent().isEqualTo(originalCacheKey);
  }

  @Test
  void invalidateNowReturnsEmptyForEmptyWarehouse() {
    cacheableDatabase =
        new CacheableDatabase(
            sparkSession, new PathTableStore(sparkSession, "file://" + tempDir.resolve("delta")));

    assertThat(cacheableDatabase.invalidateNow()).isEmpty();
    assertThat(cacheableDatabase.getCacheKey()).isEmpty();
  }

  @Test
  void invalidateNowClearsTheSparkCache() {
    TestDataSetup.copyTestDataToTempDir(tempDir);
    final String databasePath = "file://" + tempDir.resolve("delta");
    cacheableDatabase =
        new CacheableDatabase(sparkSession, new PathTableStore(sparkSession, databasePath));
    final Dataset<Row> cached =
        sparkSession.read().format("delta").load(databasePath + "/Patient.parquet").cache();
    assertThat(cached.storageLevel()).isNotEqualTo(StorageLevel.NONE());

    cacheableDatabase.invalidateNow();

    assertThat(cached.storageLevel()).isEqualTo(StorageLevel.NONE());
  }

  // The key depends on which tables exist as well as on the latest update to them. Deleting a
  // table that was not the last one written leaves the latest update time as it was, and the key
  // must still change, so that a response cached while the table existed is not revalidated.
  @Test
  void invalidateNowChangesKeyWhenATableOtherThanTheLatestIsDeleted() throws IOException {
    // Arrange: make Patient the most recently written table.
    TestDataSetup.copyTestDataToTempDir(tempDir);
    final String databasePath = "file://" + tempDir.resolve("delta");
    appendToPatientTable(databasePath);
    cacheableDatabase =
        new CacheableDatabase(sparkSession, new PathTableStore(sparkSession, databasePath));
    final String originalCacheKey = cacheableDatabase.getCacheKey().orElseThrow();

    // Act: delete another table, as an external process would.
    FileUtils.deleteDirectory(tempDir.resolve("delta").resolve("Condition.parquet").toFile());
    final Optional<String> refreshed = cacheableDatabase.invalidateNow();

    // Assert: the key has changed.
    assertThat(refreshed).isPresent();
    assertThat(refreshed.orElseThrow()).isNotEqualTo(originalCacheKey);
    assertThat(cacheableDatabase.cacheKeyMatches(originalCacheKey)).isFalse();
  }

  // The key set after a write to one table is the key that a scan of every table arrives at, so
  // that $invalidate-cache does not change the ETag when nothing has changed since the write.
  @Test
  void invalidateWithResourceCodeAgreesWithFullScan() {
    TestDataSetup.copyTestDataToTempDir(tempDir);
    final String databasePath = "file://" + tempDir.resolve("delta");
    cacheableDatabase =
        new CacheableDatabase(sparkSession, new PathTableStore(sparkSession, databasePath));

    appendToPatientTable(databasePath);
    cacheableDatabase.invalidate("Patient");
    final Optional<String> afterWrite = cacheableDatabase.getCacheKey();

    assertThat(cacheableDatabase.invalidateNow()).isPresent().isEqualTo(afterWrite);
  }

  // The same holds when the write created the table, which changes the set of tables that the key
  // depends on.
  @Test
  void invalidateWithResourceCodeOfNewTableAgreesWithFullScan() {
    TestDataSetup.copyTestDataToTempDir(tempDir);
    final String databasePath = "file://" + tempDir.resolve("delta");
    cacheableDatabase =
        new CacheableDatabase(sparkSession, new PathTableStore(sparkSession, databasePath));
    final Optional<String> originalCacheKey = cacheableDatabase.getCacheKey();

    // Create a table for a type that the test data does not hold.
    DeltaTable.forPath(sparkSession, databasePath + "/Patient.parquet")
        .toDF()
        .limit(1)
        .write()
        .format("delta")
        .save(databasePath + "/ImmunizationEvaluation.parquet");
    cacheableDatabase.invalidate("ImmunizationEvaluation");
    final Optional<String> afterWrite = cacheableDatabase.getCacheKey();

    assertThat(afterWrite).isPresent().isNotEqualTo(originalCacheKey);
    assertThat(cacheableDatabase.invalidateNow()).isEqualTo(afterWrite);
  }
}
