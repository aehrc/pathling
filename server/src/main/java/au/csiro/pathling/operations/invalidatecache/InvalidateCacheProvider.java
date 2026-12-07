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

package au.csiro.pathling.operations.invalidatecache;

import au.csiro.pathling.cache.CacheableDatabase;
import au.csiro.pathling.cache.EntityTagInterceptor;
import au.csiro.pathling.io.DynamicDeltaSource;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import au.csiro.pathling.security.OperationAccess;
import ca.uhn.fhir.rest.annotation.Operation;
import jakarta.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.hl7.fhir.r4.model.Parameters;
import org.hl7.fhir.r4.model.StringType;
import org.springframework.stereotype.Component;

/**
 * Provides the {@code $invalidate-cache} operation, which tells the server that the data in the
 * warehouse has changed outside the server, e.g. through a Spark job using the library API.
 *
 * <p>The operation refreshes the datasets served for each resource type, clears the Spark cache and
 * recomputes the cache key from storage, before responding with the new ETag.
 *
 * @author John Grimes
 */
@Component
@Slf4j
public class InvalidateCacheProvider {

  /** The name of the output parameter carrying the new ETag. */
  public static final String ETAG_PARAMETER = "etag";

  @Nonnull private final CacheableDatabase cacheableDatabase;

  @Nonnull private final QueryableDataSource dataSource;

  /**
   * Creates a new InvalidateCacheProvider.
   *
   * @param cacheableDatabase the database whose cache key and Spark cache are invalidated
   * @param dataSource the data source whose resource datasets are refreshed
   */
  public InvalidateCacheProvider(
      @Nonnull final CacheableDatabase cacheableDatabase,
      @Nonnull final QueryableDataSource dataSource) {
    this.cacheableDatabase = cacheableDatabase;
    this.dataSource = dataSource;
  }

  /**
   * Invalidates the server cache, so that subsequent requests observe the current contents of the
   * warehouse. Returns only once invalidation is complete.
   *
   * @return a {@link Parameters} resource with an {@code etag} parameter holding the ETag that
   *     responses will now carry, omitted when the warehouse holds no tables
   */
  @Operation(name = "$invalidate-cache")
  @OperationAccess("invalidate-cache")
  @Nonnull
  public Parameters invalidateCache() {
    log.info("Invalidating the server cache");
    // The datasets are refreshed before the cache key is replaced, so that no request is given the
    // new key while it can still be answered from the datasets loaded before the change.
    if (dataSource instanceof final DynamicDeltaSource dynamicDataSource) {
      dynamicDataSource.refreshAll();
    }
    final Parameters parameters = new Parameters();
    cacheableDatabase
        .invalidateNow()
        .ifPresent(
            key ->
                parameters.addParameter(
                    ETAG_PARAMETER, new StringType(EntityTagInterceptor.quoteEtagValue(key))));
    return parameters;
  }
}
