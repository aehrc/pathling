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

package au.csiro.pathling.legacy;

import static au.csiro.pathling.legacy.LegacyTables.LIBRARY_DEFAULTS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.annotation.Nonnull;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.spark.sql.RowFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests that data decoded from the legacy layout and then encoded in the Parquet on FHIR layout, in
 * one JVM, has exact canonical values.
 *
 * <p>The UCUM library holds its arithmetic, and the factors of the units it has converted, for the
 * whole JVM. The legacy encoders convert units as they write the legacy layout, but not as they
 * decode it. The legacy table is therefore written by this JVM, and migrated by another, which must
 * set the arithmetic itself.
 */
class LegacyMigrationTest {

  /** How the JVM logs the initialisation of a class, followed by its name. */
  private static final String INITIALISED = "Initializing '";

  @TempDir Path temp;

  @Test
  void aMigratedQuantityHasItsExactCanonicalValue() throws IOException, InterruptedException {
    final Path legacy = temp.resolve("legacy");
    final Path migrated = temp.resolve("migrated");
    LegacyTables.writeParquet(
        LegacyTables.encode(
            LIBRARY_DEFAULTS,
            "Observation",
            List.of(
                observation("o1", "37", "Cel"),
                observation("o2", "98.6", "[degF]"),
                observation("o3", "1", "[degF]"),
                observation("o4", "7", "/h"),
                observation("o5", "1", "kg/mol"),
                observation("o6", "7.4", "[pH]"),
                observation("o7", "250", "pg"),
                // The UCUM library would keep too few digits of the factors of these units, if it
                // had first converted them with its default arithmetic.
                observation("o8", "1", "/[ly]"),
                observation("o9", "1", "ng/d"))),
        legacy);

    final String output = migrate(legacy, migrated);

    assertEquals(
        List.of(
            RowFactory.create("o1", new BigDecimal("31015"), 2, "K"),
            RowFactory.create("o2", new BigDecimal("31015"), 2, "K"),
            RowFactory.create(
                "o3", new BigDecimal("25592777777777777777777777777777777778"), 35, "K"),
            RowFactory.create(
                "o4", new BigDecimal("19444444444444444444444444444444444444"), 40, "s-1"),
            RowFactory.create(
                "o5", new BigDecimal("16605390671738466637900373487782773115"), 58, "g"),
            RowFactory.create(
                "o6", new BigDecimal("23974574186384875544114778019529069579"), 18, "m-3"),
            RowFactory.create("o7", new BigDecimal("25"), 11, "g"),
            RowFactory.create(
                "o8", new BigDecimal("10570008340246154637094605244851272334"), 53, "m-1"),
            RowFactory.create(
                "o9", new BigDecimal("11574074074074074074074074074074074074"), 51, "g.s-1")),
        LegacyTables.spark()
            .read()
            .parquet(migrated.toString())
            .orderBy("id")
            .selectExpr(
                "id",
                "valueQuantity.__canonical_value_exact.value",
                "valueQuantity.__canonical_value_exact.scale",
                "valueQuantity.__canonical_code")
            .collectAsList());
    // Decoding does not convert units, so it does not even initialise the class that does.
    assertTrue(output.contains(INITIALISED + "au/csiro/pathling/schema/unit/UcumUnits'"));
    assertFalse(output.contains(INITIALISED + "au/csiro/pathling/encoders/terminology/ucum/Ucum'"));
  }

  /** Runs {@link LegacyMigration} in a JVM of its own, and returns what it prints. */
  @Nonnull
  private String migrate(@Nonnull final Path legacy, @Nonnull final Path migrated)
      throws IOException, InterruptedException {
    final List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    // Spark needs the access to the JDK that this JVM was started with.
    ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
        .filter(argument -> argument.startsWith("--add-"))
        .forEach(command::add);
    command.addAll(
        List.of(
            "-Xmx2g",
            "-Djava.security.manager=allow",
            "-Xlog:class+init=info",
            "-cp",
            System.getProperty("java.class.path"),
            LegacyMigration.class.getName(),
            legacy.toString(),
            temp.resolve("decoded").toString(),
            migrated.toString()));
    // The output goes to a file, because reading it from the process would wait for the process to
    // end, however long that takes.
    final Path log = temp.resolve("output");
    final Process process =
        new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    final boolean ended;
    try {
      ended = process.waitFor(5, TimeUnit.MINUTES);
    } finally {
      process.destroyForcibly().waitFor();
    }
    final String output = Files.readString(log);
    final String tail = output.substring(Math.max(0, output.length() - 5000));
    assertTrue(ended, () -> "The JVM did not end in time: " + tail);
    assertEquals(0, process.exitValue(), tail);
    return output;
  }

  @Nonnull
  private static String observation(
      @Nonnull final String id, @Nonnull final String value, @Nonnull final String code) {
    return "{\"resourceType\":\"Observation\",\"id\":\""
        + id
        + "\",\"status\":\"final\",\"code\":{\"text\":\"x\"},\"valueQuantity\":{\"value\":"
        + value
        + ",\"system\":\"http://unitsofmeasure.org\",\"code\":\""
        + code
        + "\"}}";
  }
}
