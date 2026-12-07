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

package au.csiro.pathling.cache;

import au.csiro.pathling.io.TableStore;
import io.delta.tables.DeltaTable;
import jakarta.annotation.Nonnull;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * A cache-aware implementation layer between the {@link au.csiro.pathling.library.io.sink.DataSink}
 * implementations.
 *
 * <p>It works on the assumption that all changes happen through the official interactions so it's
 * always logged. Changes made to the warehouse by another process are picked up by {@link
 * #invalidateNow()}, which backs the {@code $invalidate-cache} operation.
 *
 * <p>The cache key is refreshed synchronously by the operation that changes the data, so that it is
 * current by the time the response to that operation is sent. A client that revalidates a search
 * straight after a write then receives the new data rather than 304 Not Modified.
 *
 * <p>The key is derived from the latest update time across the tables and from which tables exist.
 * The latest update time alone does not change when a table other than the last one written is
 * deleted. For example, a database holding Patient and Condition tables last written at time {@code
 * t} has a key such as {@code mi3k2x0g-1x2y3z}, and the same database without the Condition table
 * has the key {@code mi3k2x0g-9a8b7c}.
 *
 * @author Felix Naumann
 * @author John Grimes
 */
@Component
@Slf4j
public class CacheableDatabase implements Cacheable {

  private final SparkSession spark;

  @Nonnull private final TableStore store;

  // The state is replaced by the thread that performed a write, and read by the threads serving
  // other requests.
  @Nonnull private final AtomicReference<State> state;

  /**
   * The cache key, along with the tables it was derived from.
   *
   * @param cacheKey the cache key, or empty if no update time could be determined
   * @param tables the resource type codes of the tables that existed when the key was derived
   */
  private record State(@Nonnull Optional<String> cacheKey, @Nonnull Set<String> tables) {}

  /**
   * Creates a new cacheable database instance.
   *
   * @param spark the Spark session
   * @param store the store holding the Delta table for each resource type
   */
  @Autowired
  public CacheableDatabase(final SparkSession spark, @Nonnull final TableStore store) {
    this.spark = spark;
    this.store = store;
    this.state = new AtomicReference<>(scan());
  }

  /**
   * Derives the cache key from the latest update time across all resource tables within the
   * database, and from which tables there are.
   *
   * @return the cache key and the tables it was derived from
   */
  @Nonnull
  private State scan() {
    final Map<String, Long> updates = latestUpdates();
    final Set<String> tables = Set.copyOf(updates.keySet());
    final Optional<String> cacheKey =
        updates.values().stream().max(Long::compare).map(latest -> cacheKey(latest, tables));
    return new State(cacheKey, tables);
  }

  /**
   * Determines the latest update time of each resource table within the database.
   *
   * @return the latest update time of each table that has one, by resource type code, which is
   *     empty if the database could not be listed
   */
  @Nonnull
  private Map<String, Long> latestUpdates() {
    log.info("Querying latest snapshot from database: {}", store);
    try {
      return store.list().stream()
          .flatMap(
              resourceCode ->
                  latestUpdateToTable(resourceCode)
                      .map(updated -> Map.entry(resourceCode, updated))
                      .stream())
          .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    } catch (final RuntimeException e) {
      log.debug("Unable to list the database, returning empty snapshot time: {}", store, e);
      return Map.of();
    }
  }

  /**
   * Queries the Delta table for a resource type for its latest update time.
   *
   * @param resourceCode the resource type code of the table to query
   * @return the latest update time, or empty if there is no Delta table for the resource type, or
   *     no update time could be determined
   */
  @Nonnull
  private Optional<Long> latestUpdateToTable(@Nonnull final String resourceCode) {
    try {
      if (!store.exists(resourceCode)) {
        return Optional.empty();
      }
      return latestUpdateToTable(store.deltaTable(resourceCode));
    } catch (final Exception e) {
      // The table may become inaccessible between the listing and the history query.
      log.debug("Table became inaccessible during scan: {}", store.describe(resourceCode), e);
      return Optional.empty();
    }
  }

  /**
   * Queries a Delta table for the latest update time. Only the latest commit is read, rather than
   * the whole history retained in the log.
   *
   * @param deltaTable the Delta table to query
   * @return the latest update time, or empty if no update time could be determined
   */
  @Nonnull
  private static Optional<Long> latestUpdateToTable(@Nonnull final DeltaTable deltaTable) {
    @SuppressWarnings("RedundantCast")
    final Row[] head = (Row[]) deltaTable.history(1).select("timestamp").head(1);
    if (head.length != 1) {
      return Optional.empty();
    } else {
      return Optional.of(head[0].getTimestamp(0).getTime());
    }
  }

  /**
   * Converts an S3 URL to an S3A URL.
   *
   * @param s3Url The S3 URL that should be converted
   * @return A S3A URL
   */
  @Nonnull
  public static String convertS3ToS3aUrl(@Nonnull final String s3Url) {
    return s3Url.replaceFirst("s3:", "s3a:");
  }

  /**
   * Builds a cache key from the latest update time and the tables that exist. The tables contribute
   * a hash of their sorted names, so that the key changes when a table is created or deleted.
   *
   * @param latestUpdate the latest update time across the tables
   * @param tables the resource type codes of the tables
   * @return the cache key
   */
  @Nonnull
  private static String cacheKey(final long latestUpdate, @Nonnull final Set<String> tables) {
    final int tablesHash = String.join(",", new TreeSet<>(tables)).hashCode();
    return Long.toString(latestUpdate, Character.MAX_RADIX)
        + "-"
        + Integer.toUnsignedString(tablesHash, Character.MAX_RADIX);
  }

  @Override
  @Nonnull
  public Optional<String> getCacheKey() {
    return state.get().cacheKey();
  }

  @Override
  public boolean cacheKeyMatches(@Nonnull final String otherKey) {
    return getCacheKey().map(key -> key.equals(otherKey)).orElse(false);
  }

  /**
   * Invalidates the cache by refreshing the cache key from the current database state. This method
   * scans all tables to determine the latest timestamp and should only be used when multiple tables
   * may have been modified (e.g., bulk import). For single-table modifications, use {@link
   * #invalidate(String)} instead.
   */
  public void invalidate() {
    invalidateNow();
  }

  /**
   * Invalidates the cache by querying only the specified table's timestamp. Since Delta writes
   * happen at the current time, the modified table's timestamp will always be greater than or equal
   * to any other table's timestamp, making this an O(1) operation instead of O(n).
   *
   * <p>A table that was not there when the key was last derived is added to the set of tables that
   * the key depends on, so that the key agrees with the one a scan of every table would arrive at.
   *
   * @param resourceCode the resource type code of the table that was modified
   */
  public void invalidate(@Nonnull final String resourceCode) {
    try {
      final Optional<Long> updated = latestUpdateToTable(store.deltaTable(resourceCode));
      // The table is merged into the current state atomically, so that a concurrent write to
      // another resource type cannot drop it from the set of tables.
      state.updateAndGet(
          current -> {
            final Set<String> tables =
                Stream.concat(current.tables().stream(), Stream.of(resourceCode))
                    .collect(Collectors.toUnmodifiableSet());
            return new State(updated.map(latest -> cacheKey(latest, tables)), tables);
          });
    } catch (final Exception e) {
      log.debug(
          "Unable to access table for cache invalidation, keeping the cache key: {}",
          store.describe(resourceCode),
          e);
    }
    spark.sqlContext().clearCache();
  }

  /**
   * Invalidates the cache synchronously, by clearing the Spark cache and then refreshing the cache
   * key from the current database state. The key is replaced last, so that a request is never given
   * the new key while it can still be answered from data cached before the change.
   *
   * @return the refreshed cache key, or empty if no update time could be determined
   */
  @Nonnull
  public Optional<String> invalidateNow() {
    spark.sqlContext().clearCache();
    final State refreshed = scan();
    state.set(refreshed);
    return refreshed.cacheKey();
  }
}
