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

import io.delta.tables.DeltaTable;
import io.unitycatalog.client.ApiClient;
import jakarta.annotation.Nonnull;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Guards which copy of the Delta Lake and Unity Catalog classes is loaded.
 *
 * <p>The Pathling library runtime is a shaded JAR that carries its own copy of the Delta storage
 * and kernel classes and of the Unity Catalog client, from an earlier Delta release than the one
 * the server runs. The server's dependencies are declared in an order that puts the artifacts of
 * its own Delta release first on the class path. If that order is lost, the failure appears far
 * from the cause: {@code delta-spark} calls methods that the earlier copies do not have, or asks
 * Unity Catalog for the commits of a table through an interface that Databricks refuses.
 *
 * @author John Grimes
 */
class DeltaClassPathTest {

  // Each of these classes exists both in an artifact of the server's Delta release and in the
  // library runtime. The copy that is loaded must be the one from the server's Delta release, at
  // the version of delta-spark.
  @ParameterizedTest
  @CsvSource({
    "io.delta.storage.LogStore, delta-storage",
    "io.delta.storage.commit.uccommitcoordinator.UCClient, delta-storage",
    "io.delta.kernel.Table, delta-kernel-api",
    "io.delta.kernel.defaults.engine.DefaultEngine, delta-kernel-defaults"
  })
  void deltaClassIsLoadedFromTheServersDeltaRelease(final String className, final String artifact)
      throws ClassNotFoundException {
    final String deltaVersion = versionOf(locationOf(DeltaTable.class));

    assertThat(locationOf(Class.forName(className)))
        .endsWith("/" + artifact + "-" + deltaVersion + ".jar");
  }

  // The Unity Catalog client is versioned separately from Delta. The copy that is loaded must be
  // the one from its own artifact, which is the release that the server's Delta release is built
  // against.
  @Test
  void unityCatalogClientIsLoadedFromItsOwnArtifact() {
    assertThat(locationOf(ApiClient.class))
        .contains("/unitycatalog-client-")
        .doesNotContain("library-runtime");
  }

  /** Extracts the version from the location of a JAR, e.g. 4.4.1 from delta-storage-4.4.1.jar. */
  @Nonnull
  private static String versionOf(@Nonnull final String location) {
    final Matcher matcher = Pattern.compile("-(\\d[^-/]*)\\.jar$").matcher(location);
    assertThat(matcher.find()).as("version in %s", location).isTrue();
    return matcher.group(1);
  }

  @Nonnull
  private static String locationOf(@Nonnull final Class<?> loaded) {
    return loaded.getProtectionDomain().getCodeSource().getLocation().toString();
  }
}
