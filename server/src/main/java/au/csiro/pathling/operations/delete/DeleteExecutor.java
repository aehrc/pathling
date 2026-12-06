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

package au.csiro.pathling.operations.delete;

import static org.apache.spark.sql.functions.col;

import au.csiro.pathling.cache.CacheableDatabase;
import au.csiro.pathling.errors.ResourceNotFoundError;
import au.csiro.pathling.io.TableStore;
import io.delta.tables.DeltaTable;
import jakarta.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

/**
 * Executes delete operations by removing resources from Delta Lake tables.
 *
 * @author John Grimes
 */
@Component
@Slf4j
public class DeleteExecutor {

  @Nonnull private final TableStore store;

  @Nonnull private final CacheableDatabase cacheableDatabase;

  /**
   * Constructs a new DeleteExecutor.
   *
   * @param store the store holding the Delta table for each resource type
   * @param cacheableDatabase the cacheable database for cache invalidation
   */
  public DeleteExecutor(
      @Nonnull final TableStore store, @Nonnull final CacheableDatabase cacheableDatabase) {
    this.store = store;
    this.cacheableDatabase = cacheableDatabase;
  }

  /**
   * Deletes a single resource from the Delta table for its type.
   *
   * @param resourceCode the type code of the resource (e.g., "Patient", "ViewDefinition")
   * @param resourceId the logical ID of the resource to delete
   * @throws ResourceNotFoundError if the resource does not exist
   */
  public void delete(@Nonnull final String resourceCode, @Nonnull final String resourceId) {
    // Check if Delta table exists.
    if (!store.exists(resourceCode)) {
      throw new ResourceNotFoundError("Resource not found: " + resourceCode + "/" + resourceId);
    }

    final DeltaTable table = store.deltaTable(resourceCode);

    // Check if resource exists before deleting.
    final long count = table.toDF().filter(col("id").equalTo(resourceId)).count();
    if (count == 0) {
      throw new ResourceNotFoundError("Resource not found: " + resourceCode + "/" + resourceId);
    }

    // Perform deletion.
    log.debug("Deleting {} with ID: {}", resourceCode, resourceId);
    table.delete(col("id").equalTo(resourceId));

    // Invalidate the cache to ensure subsequent requests see the updated data. Use the optimised
    // single-table invalidation since we know exactly which table was modified.
    cacheableDatabase.invalidate(resourceCode);
  }
}
