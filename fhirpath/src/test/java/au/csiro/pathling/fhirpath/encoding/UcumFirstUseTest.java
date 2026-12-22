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

package au.csiro.pathling.fhirpath.encoding;

import static org.assertj.core.api.Assertions.assertThat;

import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests that the canonical form of a quantity does not depend on how UCUM is first used in a JVM.
 * ucumate holds its arithmetic, and the factors of the units it has converted, for the whole JVM.
 * The encoders of the legacy layout use it too, and an application may use it directly, with its
 * default arithmetic.
 */
class UcumFirstUseTest {

  /** Marks the lines of the output that hold a canonical form. */
  static final String PREFIX = "canonical:";

  @TempDir Path temp;

  @ParameterizedTest(name = "{0} first")
  @ValueSource(strings = {"schema", "encoders", "conversion", "library", "concurrent"})
  void theCanonicalFormDoesNotDependOnTheFirstUse(@Nonnull final String first)
      throws IOException, InterruptedException {
    final Path output = temp.resolve("output");
    final Process process =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                UcumFirstUse.class.getName(),
                first)
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    // The output goes to a file, because reading it from the process would wait for the process to
    // end, however long that takes.
    try {
      assertThat(process.waitFor(2, TimeUnit.MINUTES)).as("The JVM ends in time").isTrue();
    } finally {
      process.destroyForcibly().waitFor();
    }
    assertThat(process.exitValue()).as(Files.readString(output)).isZero();

    assertThat(
            Files.readString(output)
                .lines()
                .filter(line -> line.startsWith(PREFIX))
                .map(line -> line.substring(PREFIX.length())))
        .containsExactly(
            "37 Cel = 31015|2 K",
            "1 [degF] = 25592777777777777777777777777777777778|35 K",
            "1 kg/mol = 16605390671738466637900373487782773115|58 g",
            "7.4 [pH] = 23974574186384875544114778019529069579|18 m-3",
            "7 /h = 19444444444444444444444444444444444444|40 s-1",
            "1 ng/d = 11574074074074074074074074074074074074|51 g.s-1",
            "1000 pg/d = 11574074074074074074074074074074074074|51 g.s-1",
            "7 mL/d = 81018518518518518518518518518518518519|48 m+3.s-1",
            "1 /[ly] = 10570008340246154637094605244851272334|53 m-1");
  }
}
