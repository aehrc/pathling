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

package au.csiro.pathling.schema.unit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.github.fhnaumann.configuration.ConfigurationRegistry;
import io.github.fhnaumann.model.UCUMDefinition.DefinedUnit;
import io.github.fhnaumann.util.UCUMRegistry;
import io.github.fhnaumann.util.VersionSpecificUCUMRegistry;
import jakarta.annotation.Nonnull;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/** Tests the canonicalisation of quantities to the base units of UCUM, and conversion of units. */
class UcumUnitsTest {

  @Test
  void aValueIsCanonicalisedToTheBaseUnits() {
    final CanonicalQuantity canonical = UcumUnits.canonicalize(new BigDecimal("1500"), "mg");
    assertEquals(0, new BigDecimal("1.5").compareTo(canonical.getValue()));
    assertEquals("g", canonical.getCode());
  }

  @Test
  void aTemperatureIsCanonicalisedWithItsOffset() {
    final CanonicalQuantity canonical = UcumUnits.canonicalize(BigDecimal.ZERO, "Cel");
    assertEquals(0, new BigDecimal("273.15").compareTo(canonical.getValue()));
    assertEquals("K", canonical.getCode());
  }

  @Test
  void aValueWithoutUnitsHasTheCodeOfNoUnit() {
    final CanonicalQuantity canonical = UcumUnits.canonicalize(new BigDecimal("50"), "%");
    assertEquals(0, new BigDecimal("0.5").compareTo(canonical.getValue()));
    assertEquals(UcumUnits.NO_UNIT_CODE, canonical.getCode());
  }

  @Test
  void aCodeUcumCannotParseHasNoCanonicalForm() {
    assertNull(UcumUnits.canonicalize(BigDecimal.ONE, "not a unit"));
  }

  @Test
  void aValueIsConvertedByAFactor() {
    assertEquals(
        0, new BigDecimal("1.5").compareTo(UcumUnits.convert(new BigDecimal("1500"), "mg", "g")));
  }

  @Test
  void aTemperatureIsConvertedWithItsOffset() {
    assertEquals(
        0, new BigDecimal("273.15").compareTo(UcumUnits.convert(BigDecimal.ZERO, "Cel", "K")));
  }

  @Test
  void unitsOfDifferentDimensionsAreNotConverted() {
    assertNull(UcumUnits.convert(BigDecimal.ONE, "m", "s"));
  }

  @Test
  void aCodeUcumCannotParseIsNotConverted() {
    assertNull(UcumUnits.convert(BigDecimal.ONE, "not a unit", "m"));
  }

  @Test
  void nothingIsConvertedWithoutAValueOrUnits() {
    assertNull(UcumUnits.convert(null, "mg", "g"));
    assertNull(UcumUnits.convert(BigDecimal.ONE, null, "g"));
    assertNull(UcumUnits.convert(BigDecimal.ONE, "mg", null));
  }

  /**
   * The limit on a value in a logarithmic unit is an accepted departure from the specification. The
   * timeout makes a regression fail, rather than hang.
   */
  @ParameterizedTest(name = "{0} {1} to {2}")
  @CsvSource({
    "10001, [pH], mol/L",
    "-10001, [pH], mol/L",
    "-10000000, [pH], mol/L",
    "1000000000, [pH], mol/L",
    "10000000, Np, 1",
    "-1, MB, 1"
  })
  void aValueBeyondTheLimitOfALogarithmicUnitIsNotConverted(
      @Nonnull final BigDecimal value, @Nonnull final String from, @Nonnull final String to) {
    assertTimeoutPreemptively(
        Duration.ofSeconds(10), () -> assertNull(UcumUnits.convert(value, from, to)));
  }

  @Test
  void aValueAtTheLimitOfALogarithmicUnitIsConverted() {
    assertNotNull(UcumUnits.convert(new BigDecimal("10000"), "[pH]", "mol/L"));
  }

  @Test
  void aLargeValueIsConvertedToALogarithmicUnit() {
    // The limit is on the logarithm, which is small, and not on the value it is taken of.
    assertEquals(
        0,
        new BigDecimal("20")
            .compareTo(UcumUnits.convert(new BigDecimal("100000000000000000000"), "1", "B")));
  }

  @Test
  void aLargeAngleIsConvertedToAndFromATangent() {
    final BigDecimal large = new BigDecimal("100000000000000000000000000000");
    assertTimeoutPreemptively(
        Duration.ofSeconds(10),
        () -> {
          assertNotNull(UcumUnits.convert(large, "rad", "[p'diop]"));
          assertNotNull(UcumUnits.convert(large, "[p'diop]", "rad"));
        });
  }

  @Test
  void everyDefinedUnitIsResolvedWhenTheServiceIsCreated() throws ReflectiveOperationException {
    // Spark runs many tasks in one JVM, and ucumate otherwise resolves the definition of a unit on
    // first use into a shared map without synchronisation. Initialising the class, which creates
    // the service without converting anything, must leave that map complete, so that conversions
    // only ever read it.
    Class.forName(UcumUnits.class.getName());

    final VersionSpecificUCUMRegistry registry =
        UCUMRegistry.getInstance()
            .getVersionSpecificUCUMRegistry(ConfigurationRegistry.get().getUCUMVersionAsEnum());
    final Field field =
        VersionSpecificUCUMRegistry.class.getDeclaredField("definedUnitSourceDefinitions");
    field.setAccessible(true);
    final Map<?, ?> resolved = (Map<?, ?>) field.get(registry);
    final Set<String> unresolved =
        registry.getDefinedUnits().stream()
            .filter(unit -> !resolved.containsKey(unit))
            .map(DefinedUnit::code)
            .collect(Collectors.toSet());
    assertEquals(Set.of(), unresolved);
  }
}
