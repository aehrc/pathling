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

import jakarta.annotation.Nonnull;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Guards which copy of the Delta Lake classes is loaded.
 *
 * <p>The Pathling library runtime is a shaded JAR that carries its own copy of the Delta storage
 * and kernel classes, from an earlier Delta release than the one the server runs. The server's
 * dependencies are arranged so that the storage classes come from the server's Delta release, which
 * {@code delta-spark} needs, and the kernel classes come from the library runtime, which the
 * terminology store in the library needs. If either is lost, the failure appears far from the
 * cause: an {@code AbstractMethodError} when reading a table with catalog-managed commits, or a
 * {@code NoSuchMethodError} when the terminology store is opened.
 *
 * @author John Grimes
 */
class DeltaClassPathTest {

  // The storage classes exist both in delta-storage and in the library runtime. The copy that is
  // loaded must be the one from delta-storage.
  @ParameterizedTest
  @ValueSource(
      classes = {
        io.delta.storage.LogStore.class,
        io.delta.storage.commit.uccommitcoordinator.UCClient.class
      })
  void storageClassIsLoadedFromDeltaStorage(final Class<?> storageClass) {
    assertThat(locationOf(storageClass))
        .contains("delta-storage")
        .doesNotContain("library-runtime");
  }

  // The kernel classes must be the copy in the library runtime, and the kernel of the server's
  // Delta release must not be on the class path ahead of it.
  @ParameterizedTest
  @ValueSource(
      classes = {
        io.delta.kernel.Table.class,
        io.delta.kernel.internal.data.ScanStateRow.class,
        io.delta.kernel.defaults.engine.DefaultEngine.class
      })
  void kernelClassIsLoadedFromTheLibraryRuntime(final Class<?> kernelClass) {
    assertThat(locationOf(kernelClass)).contains("library-runtime");
  }

  @Nonnull
  private static String locationOf(@Nonnull final Class<?> loaded) {
    return loaded.getProtectionDomain().getCodeSource().getLocation().toString();
  }
}
