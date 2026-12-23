/*
 * This is a modified version of the Bunsen library, originally published at
 * https://github.com/cerner/bunsen.
 *
 * Bunsen is copyright 2017 Cerner Innovation, Inc., and is licensed under
 * the Apache License, version 2.0 (http://www.apache.org/licenses/LICENSE-2.0).
 *
 * These modifications are copyright 2018-2026 Commonwealth Scientific
 * and Industrial Research Organisation (CSIRO) ABN 41 687 119 230.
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

package au.csiro.pathling.encoders.terminology.ucum;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.github.fhnaumann.configuration.ConfigurationRegistry;
import io.github.fhnaumann.model.UCUMDefinition.DefinedUnit;
import io.github.fhnaumann.util.UCUMRegistry;
import io.github.fhnaumann.util.VersionSpecificUCUMRegistry;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Tests the creation of the shared UCUM service.
 *
 * @author John Grimes
 */
class UcumTest {

  @Test
  void everyDefinedUnitIsResolvedWhenTheServiceIsCreated() throws ReflectiveOperationException {
    // Spark runs many tasks in one JVM, and ucumate otherwise resolves the definition of a unit on
    // first use into a shared map without synchronisation. Initialising the class, which creates
    // the service without converting anything, must leave that map complete, so that conversions
    // only ever read it.
    Class.forName(Ucum.class.getName());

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

  @ParameterizedTest
  @CsvSource({
    // ucumate keeps the factor of this unit as it is loaded, with too few digits.
    "1, ng/d, 1.1574074074074074074074074074074074074E-14, g.s-1",
    // This factor is computed when the unit is first used.
    "1, /[ly], 1.0570008340246154637094605244851272334E-16, m-1",
    // This unit does not convert by a factor alone, which ucumate computes as a double.
    "1, [degF], 255.92777777777777777777777777777777778, K"
  })
  void unitsAreConvertedWithTheExactArithmetic(
      final BigDecimal value, final String code, final BigDecimal expected, final String unit) {
    // Nothing else in this module sets the arithmetic of ucumate, so this class must do it.
    final Ucum.ValueWithUnit canonical = Ucum.getCanonical(value, code);
    assertNotNull(canonical);
    assertEquals(unit, canonical.unit());
    assertEquals(expected, canonical.value().round(new MathContext(38, RoundingMode.HALF_UP)));
  }

  @Test
  void aValueBeyondTheLimitOfALogarithmicUnitHasNoCanonicalForm() {
    assertNull(Ucum.getCanonical(new BigDecimal("20000"), "[pH]"));
  }
}
