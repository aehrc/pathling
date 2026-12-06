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

import au.csiro.pathling.QueryHelpers;
import au.csiro.pathling.config.StorageConfiguration;
import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.source.DatasetSource;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/**
 * A {@link DriftGuardedSource} that dynamically discovers new resource types created after startup.
 * Delegates to the underlying data source for known types, and attempts on-demand discovery for
 * unknown types by checking if a Delta table exists in the table store.
 *
 * <p>Discovery on read is matched by discovery on enumeration: {@link #getResourceTypes} also lists
 * the table store, so a table that exists but has never been read is still enumerable. Reads and
 * enumeration therefore agree, and an unnarrowed export cannot silently omit a type merely because
 * nothing happened to read it first.
 *
 * <p>The drift guard behaviour, including its propagation into derived sources, is inherited from
 * {@link DriftGuardedSource}. The drifted types set is mutable so that a successful {@link
 * #refresh} clears the guard for the refreshed type.
 *
 * @author John Grimes
 */
@Slf4j
public class DynamicDeltaSource extends DriftGuardedSource {

  @Nonnull private final SparkSession spark;

  @Nonnull private final TableStore store;

  @Nonnull private final FhirEncoders fhirEncoders;

  private final boolean cacheDatasets;

  @Nonnull private final Set<String> dynamicallyDiscoveredTypes = ConcurrentHashMap.newKeySet();

  /**
   * Constructs a new DynamicDeltaSource with no drifted types.
   *
   * @param context the Pathling context, used to construct derived sources and to check whether a
   *     listed table names a supported resource type
   * @param delegate the underlying QueryableDataSource to delegate to
   * @param spark the Spark session, used to build empty datasets
   * @param store the store holding the Delta table for each resource type
   * @param fhirEncoders the FHIR encoders for creating empty datasets
   * @param storageConfiguration the storage configuration
   */
  public DynamicDeltaSource(
      @Nonnull final PathlingContext context,
      @Nonnull final QueryableDataSource delegate,
      @Nonnull final SparkSession spark,
      @Nonnull final TableStore store,
      @Nonnull final FhirEncoders fhirEncoders,
      @Nonnull final StorageConfiguration storageConfiguration) {
    this(context, delegate, spark, store, fhirEncoders, storageConfiguration, Set.of());
  }

  /**
   * Constructs a new DynamicDeltaSource.
   *
   * @param context the Pathling context, used to construct derived sources and to check whether a
   *     listed table names a supported resource type
   * @param delegate the underlying QueryableDataSource to delegate to
   * @param spark the Spark session, used to build empty datasets
   * @param store the store holding the Delta table for each resource type
   * @param fhirEncoders the FHIR encoders for creating empty datasets
   * @param storageConfiguration the storage configuration
   * @param driftedTypes the resource types left drifted and unmigrated at startup
   */
  @SuppressWarnings("java:S107")
  public DynamicDeltaSource(
      @Nonnull final PathlingContext context,
      @Nonnull final QueryableDataSource delegate,
      @Nonnull final SparkSession spark,
      @Nonnull final TableStore store,
      @Nonnull final FhirEncoders fhirEncoders,
      @Nonnull final StorageConfiguration storageConfiguration,
      @Nonnull final Set<String> driftedTypes) {
    super(context, delegate, concurrentCopyOf(driftedTypes));
    this.spark = spark;
    this.store = store;
    this.fhirEncoders = fhirEncoders;
    this.cacheDatasets = storageConfiguration.getCacheDatasets();
  }

  /**
   * Copies the given types into a mutable concurrent set, so that the drifted mark can be cleared
   * by {@link #refresh} and observed by derived sources.
   *
   * @param types the types to copy
   * @return a mutable concurrent set containing the given types
   */
  @Nonnull
  private static Set<String> concurrentCopyOf(@Nonnull final Set<String> types) {
    final Set<String> copy = ConcurrentHashMap.newKeySet();
    copy.addAll(types);
    return copy;
  }

  @Override
  @Nonnull
  public Dataset<Row> read(@Nullable final String resourceCode) {
    if (resourceCode == null) {
      throw new IllegalArgumentException("Resource code must not be null");
    }

    // A type whose table is drifted and unmigrated cannot be queried; fail with an actionable
    // error rather than an opaque analysis failure.
    checkNotDrifted(resourceCode);

    // If delegate knows about this type, use it.
    if (delegate.getResourceTypes().contains(resourceCode)) {
      return cacheIfEnabled(delegate.read(resourceCode));
    }

    // If we've already discovered this type dynamically, read from Delta.
    if (dynamicallyDiscoveredTypes.contains(resourceCode)) {
      return cacheIfEnabled(store.read(resourceCode));
    }

    // Try to discover the Delta table.
    if (store.exists(resourceCode)) {
      log.debug("Dynamically discovered Delta table for resource type: {}", resourceCode);
      dynamicallyDiscoveredTypes.add(resourceCode);
      return cacheIfEnabled(store.read(resourceCode));
    }

    // No data found - return an empty dataset with the correct schema.
    log.debug("No data found for resource type: {}, returning empty dataset", resourceCode);
    return QueryHelpers.createEmptyDataset(spark, fhirEncoders, resourceCode);
  }

  /**
   * Re-loads the Delta table for the given resource type and replaces the dataset served for it, so
   * that all consumers observe the table's current schema. Intended to be called after a
   * schema-evolving write. When dataset caching is enabled, the stale cached dataset is
   * unpersisted. If no Delta table exists for the type, the call is a no-op.
   *
   * @param resourceCode the resource type code to refresh
   */
  public void refresh(@Nonnull final String resourceCode) {
    if (!store.exists(resourceCode)) {
      log.debug("No Delta table found for resource type {}, nothing to refresh", resourceCode);
      return;
    }

    // Unpersist the stale cached dataset before replacing it, so the cached plan for the old
    // snapshot does not linger in the Spark cache.
    if (cacheDatasets && delegate.getResourceTypes().contains(resourceCode)) {
      delegate.read(resourceCode).unpersist();
    }

    final Dataset<Row> refreshed = store.read(resourceCode);
    if (delegate instanceof final DatasetSource datasetSource) {
      // Replace the pinned entry in the delegate's resource map, so every consumer that resolves
      // datasets through the delegate observes the evolved schema.
      datasetSource.dataset(resourceCode, refreshed);
      log.info("Refreshed dataset for resource type {}", resourceCode);
    } else {
      // The delegate cannot be mutated; serve the type through dynamic discovery, which re-loads
      // the Delta table on each read.
      dynamicallyDiscoveredTypes.add(resourceCode);
      log.info("Registered resource type {} for dynamic discovery following refresh", resourceCode);
    }

    // The freshly loaded table carries the current schema, so the type is no longer drifted.
    if (driftedTypes.remove(resourceCode)) {
      log.info("Cleared drifted mark for resource type {}", resourceCode);
    }
  }

  /**
   * Returns every resource type this source can serve: those the delegate knew at startup, those
   * discovered on demand since, and those with an entry in the table store.
   *
   * <p>Listing the store is what makes a table created after startup - by this server or by another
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
    types.addAll(dynamicallyDiscoveredTypes);
    types.addAll(listStoredTypes());
    return types;
  }

  /**
   * Lists the supported resource types with an entry in the table store. A listing failure is an
   * enhancement lost rather than a request lost: it is logged and the caller falls back to the
   * types already known.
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
      pinnedDatasets.put(resourceType, store.readVersion(resourceType, version));
    }

    log.debug("Pinned {} resource-type tables for a snapshot read", pinnedVersions.size());
    return SnapshotDeltaSource.of(
        context, spark, fhirEncoders, pinnedDatasets, pinnedVersions, driftedTypes);
  }

  /** Reads the current version of a Delta table from its transaction log. */
  private long currentVersion(@Nonnull final String resourceCode) {
    return store.deltaTable(resourceCode).history(1).select("version").first().getLong(0);
  }

  @Nonnull
  private Dataset<Row> cacheIfEnabled(@Nonnull final Dataset<Row> dataset) {
    if (cacheDatasets) {
      return dataset.cache();
    }
    return dataset;
  }
}
