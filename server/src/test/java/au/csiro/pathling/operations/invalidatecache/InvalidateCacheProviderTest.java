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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import au.csiro.pathling.cache.CacheableDatabase;
import au.csiro.pathling.io.DynamicDeltaSource;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import java.util.Optional;
import org.hl7.fhir.r4.model.Parameters;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

/**
 * Unit tests for {@link InvalidateCacheProvider}.
 *
 * @author John Grimes
 */
class InvalidateCacheProviderTest {

  private final CacheableDatabase cacheableDatabase = mock(CacheableDatabase.class);

  private final DynamicDeltaSource dataSource = mock(DynamicDeltaSource.class);

  private final InvalidateCacheProvider provider =
      new InvalidateCacheProvider(cacheableDatabase, dataSource);

  // The new cache key is returned as a weak ETag, in the form responses carry it, so the caller can
  // use it directly in If-None-Match.
  @Test
  void returnsTheNewCacheKeyAsAnEtag() {
    when(cacheableDatabase.invalidateNow()).thenReturn(Optional.of("mi3k2x0g"));

    final Parameters result = provider.invalidateCache();

    assertThat(result.getParameter()).hasSize(1);
    assertThat(result.getParameterValue("etag").primitiveValue()).isEqualTo("W/\"mi3k2x0g\"");
  }

  // A warehouse with no tables has no cache key, and so no ETag to report.
  @Test
  void omitsTheEtagWhenThereIsNoCacheKey() {
    when(cacheableDatabase.invalidateNow()).thenReturn(Optional.empty());

    final Parameters result = provider.invalidateCache();

    assertThat(result.getParameter()).isEmpty();
  }

  // The datasets are refreshed before the cache key is replaced. Replacing the key first would let
  // a concurrent request receive the new ETag alongside data from before the change, and HTTP
  // caches would then hold the stale response under the new ETag.
  @Test
  void refreshesDatasetsBeforeReplacingTheCacheKey() {
    when(cacheableDatabase.invalidateNow()).thenReturn(Optional.of("key"));

    provider.invalidateCache();

    final InOrder order = inOrder(dataSource, cacheableDatabase);
    order.verify(dataSource).refreshAll();
    order.verify(cacheableDatabase).invalidateNow();
  }

  // A data source that is not a DynamicDeltaSource has no datasets to refresh, but the cache is
  // still invalidated.
  @Test
  void invalidatesWithAnyDataSource() {
    final InvalidateCacheProvider otherProvider =
        new InvalidateCacheProvider(cacheableDatabase, mock(QueryableDataSource.class));
    when(cacheableDatabase.invalidateNow()).thenReturn(Optional.of("key"));

    final Parameters result = otherProvider.invalidateCache();

    verify(cacheableDatabase).invalidateNow();
    assertThat(result.getParameterValue("etag").primitiveValue()).isEqualTo("W/\"key\"");
  }
}
