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

import au.csiro.pathling.config.StorageConfiguration;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.source.DatasetSource;
import au.csiro.pathling.library.io.source.LayoutDetector;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/**
 * A {@link DelegatingSource} that dynamically discovers new resource types created after startup.
 * Delegates to the underlying data source for known types, and attempts on-demand discovery for
 * unknown types by checking if a Delta table exists for the type in the {@link TableStore}.
 *
 * <p>Discovery on read is matched by discovery on enumeration: {@link #getResourceTypes} also lists
 * the table store, so a table that exists but has never been read is still enumerable. Reads and
 * enumeration therefore agree, and an unnarrowed export cannot silently omit a type merely because
 * nothing happened to read it first.
 *
 * <p>A type with no table is served as an empty dataset in the Parquet on FHIR layout. This
 * includes a type whose table has been deleted, once {@link #refresh} has observed the deletion.
 * The propagation of this source's read behaviour into derived sources is inherited from {@link
 * DelegatingSource}.
 *
 * @author John Grimes
 */
@Slf4j
public class DynamicDeltaSource extends DelegatingSource {

  @Nonnull private final TableStore store;

  private final boolean cacheDatasets;

  @Nonnull private final Set<String> dynamicallyDiscoveredTypes = ConcurrentHashMap.newKeySet();

  // The types that the delegate holds a dataset for, but whose table has since been deleted. The
  // delegate cannot be asked to drop a type, so these are kept from being read through it.
  @Nonnull private final Set<String> deletedTypes = ConcurrentHashMap.newKeySet();

  // The dataset most recently cached for each type. Refresh unpersists from here rather than by
  // reading the type, as the delegate loads a type on its first read and fails if the table has
  // been deleted.
  @Nonnull private final Map<String, Dataset<Row>> cachedDatasets = new ConcurrentHashMap<>();

  /**
   * Constructs a new DynamicDeltaSource.
   *
   * @param context the Pathling context, used to construct derived sources and empty datasets, and
   *     to check whether a listed table names a supported resource type
   * @param delegate the underlying QueryableDataSource to delegate to
   * @param store the store holding the Delta table for each resource type
   * @param storageConfiguration the storage configuration
   */
  public DynamicDeltaSource(
      @Nonnull final PathlingContext context,
      @Nonnull final QueryableDataSource delegate,
      @Nonnull final TableStore store,
      @Nonnull final StorageConfiguration storageConfiguration) {
    super(context, delegate);
    this.store = store;
    this.cacheDatasets = storageConfiguration.getCacheDatasets();
  }

  @Override
  @Nonnull
  public Dataset<Row> read(@Nullable final String resourceCode) {
    if (resourceCode == null) {
      throw new IllegalArgumentException("Resource code must not be null");
    }

    // If delegate knows about this type, use it.
    if (delegateServes(resourceCode)) {
      return cacheIfEnabled(resourceCode, delegate.read(resourceCode));
    }

    // If we've already discovered this type dynamically, read from Delta.
    if (dynamicallyDiscoveredTypes.contains(resourceCode)) {
      return cacheIfEnabled(resourceCode, readFromDelta(resourceCode));
    }

    // Try to discover the Delta table.
    if (store.exists(resourceCode)) {
      log.debug("Dynamically discovered Delta table for resource type: {}", resourceCode);
      // The type is registered only once its table has passed the layout check, so a refused table
      // is checked again rather than served on the next read.
      final Dataset<Row> table = readFromDelta(resourceCode);
      dynamicallyDiscoveredTypes.add(resourceCode);
      return cacheIfEnabled(resourceCode, table);
    }

    // No data found - return an empty dataset.
    log.debug("No data found for resource type: {}, returning empty dataset", resourceCode);
    return ResourceEncoding.empty(context, resourceCode);
  }

  /**
   * Re-loads the Delta table for the given resource type and replaces the dataset served for it, so
   * that all consumers observe the table's current schema. Intended to be called after a
   * schema-evolving write. The stale dataset is unpersisted, if this source has cached it.
   *
   * <p>If the table no longer exists, the dataset that was loaded from it is no longer served, and
   * the type is read as empty and left out of {@link #getResourceTypes} until a table is created
   * for it again.
   *
   * @param resourceCode the resource type code to refresh
   */
  public void refresh(@Nonnull final String resourceCode) {
    // Unpersist the stale cached dataset before replacing or dropping it, so the cached plan for
    // the old snapshot does not linger in the Spark cache.
    Optional.ofNullable(cachedDatasets.remove(resourceCode)).ifPresent(Dataset::unpersist);

    if (!store.exists(resourceCode)) {
      // A dataset loaded from a deleted table fails when it is queried, so stop serving it.
      final boolean heldByDelegate = delegateServes(resourceCode) && deletedTypes.add(resourceCode);
      if (dynamicallyDiscoveredTypes.remove(resourceCode) || heldByDelegate) {
        log.info("The table for resource type {} no longer exists", resourceCode);
      }
      return;
    }

    final Dataset<Row> refreshed = readFromDelta(resourceCode);
    if (delegate instanceof final DatasetSource datasetSource) {
      // Replace the pinned entry in the delegate's resource map, so every consumer that resolves
      // datasets through the delegate observes the evolved schema.
      datasetSource.dataset(resourceCode, refreshed);
      deletedTypes.remove(resourceCode);
      log.info("Refreshed dataset for resource type {}", resourceCode);
    } else {
      // The delegate cannot be mutated; serve the type through dynamic discovery, which re-loads
      // the Delta table on each read.
      dynamicallyDiscoveredTypes.add(resourceCode);
      log.info("Registered resource type {} for dynamic discovery following refresh", resourceCode);
    }
  }

  /**
   * {@link #refresh Refreshes} every resource type this source can serve, so that reads observe
   * changes made to the warehouse by another process, including the deletion of a table.
   */
  public void refreshAll() {
    getResourceTypes().forEach(this::refresh);
  }

  /** Checks whether a type is read through the delegate. */
  private boolean delegateServes(@Nonnull final String resourceCode) {
    return !deletedTypes.contains(resourceCode)
        && delegate.getResourceTypes().contains(resourceCode);
  }

  /**
   * Returns every resource type this source can serve: those the delegate knew at startup, those
   * discovered on demand since, and those with a table in the table store.
   *
   * <p>The listing is what makes a table created after startup - by this server or by another
   * process sharing the store - enumerable before anything has read it. Without it, an unnarrowed
   * export would silently omit such a type until an unrelated request happened to read it. Listed
   * names are filtered to supported resource types, so an unrelated entry in the store is not
   * mistaken for one; whether a listed table is actually readable is left to {@link #read}, which
   * falls back to an empty dataset.
   *
   * @return the resource types this source can serve
   */
  @Override
  @Nonnull
  public Set<String> getResourceTypes() {
    final Set<String> types = new HashSet<>(delegate.getResourceTypes());
    types.removeAll(deletedTypes);
    types.addAll(dynamicallyDiscoveredTypes);
    types.addAll(listStoredTypes());
    return types;
  }

  /**
   * Lists the resource types with a table in the table store. A listing failure is an enhancement
   * lost rather than a request lost: it is logged and the caller falls back to the types already
   * known.
   */
  @Nonnull
  private Set<String> listStoredTypes() {
    try {
      return store.list().stream()
          .filter(context::isResourceTypeSupported)
          .collect(Collectors.toSet());
    } catch (final RuntimeException e) {
      log.warn("Failed to list the tables in {} while enumerating resource types", store, e);
      return Set.of();
    }
  }

  /**
   * Captures the current Delta version of every resource-type table and returns a source that
   * serves each of them at that version, so all reads made through it observe a single consistent
   * view of the data regardless of concurrent writes.
   *
   * <p>Versions for all tables are captured at one instant, which is what the {@code $sql-export}
   * single-snapshot guarantee requires. Pinning reads only each table's Delta log, so no data is
   * copied and reads stay lazy.
   *
   * @return a snapshot source pinned at the current instant
   */
  @Nonnull
  public SnapshotDeltaSource snapshot() {
    final Map<String, Dataset<Row>> pinnedDatasets = new HashMap<>();
    final Map<String, Long> pinnedVersions = new HashMap<>();

    for (final String resourceType : getResourceTypes()) {
      if (!store.exists(resourceType)) {
        continue;
      }
      final long version = currentVersion(resourceType);
      pinnedVersions.put(resourceType, version);
      // Read with versionAsOf rather than through the delegate, so the pinned dataset is
      // independent of the mutable dataset cache, whose entries track the current table.
      pinnedDatasets.put(
          resourceType, checkLayout(resourceType, store.readVersion(resourceType, version)));
    }

    log.debug("Pinned {} resource-type tables for a snapshot read", pinnedVersions.size());
    return SnapshotDeltaSource.of(context, pinnedDatasets, pinnedVersions);
  }

  /** Reads the current version of a Delta table from its transaction log. */
  private long currentVersion(@Nonnull final String resourceCode) {
    return store.deltaTable(resourceCode).history(1).select("version").first().getLong(0);
  }

  @Nonnull
  private Dataset<Row> cacheIfEnabled(
      @Nonnull final String resourceCode, @Nonnull final Dataset<Row> dataset) {
    if (cacheDatasets) {
      final Dataset<Row> cached = dataset.cache();
      cachedDatasets.put(resourceCode, cached);
      return cached;
    }
    return dataset;
  }

  @Nonnull
  private Dataset<Row> readFromDelta(@Nonnull final String resourceCode) {
    return checkLayout(resourceCode, store.read(resourceCode));
  }

  /**
   * Refuses a table in a layout the library does not read, such as one restored from before the
   * startup migration or copied into the store by hand, with the library's explanation. The
   * delegate checks the tables it found at startup; this covers the tables this source loads
   * itself. The schema is already resolved by the load, so the check reads nothing further.
   *
   * @throws au.csiro.pathling.library.io.source.UnsupportedLayoutException if the layout is not one
   *     the library reads
   */
  @Nonnull
  private static Dataset<Row> checkLayout(
      @Nonnull final String resourceCode, @Nonnull final Dataset<Row> table) {
    LayoutDetector.check(resourceCode, table.schema());
    return table;
  }
}
