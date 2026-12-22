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

package au.csiro.pathling.ucum;

import io.github.fhnaumann.PreciseSpecialUnitsFunctionProvider;
import io.github.fhnaumann.configuration.CacheConfiguration;
import io.github.fhnaumann.configuration.ConfigurationRegistry;
import io.github.fhnaumann.model.special.SpecialUnits;
import io.github.fhnaumann.model.special.SpecialUnitsFunctionProvider;
import io.github.fhnaumann.persistence.PersistenceRegistry;
import io.github.fhnaumann.util.PreciseDecimal;
import jakarta.annotation.Nonnull;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * The arithmetic that ucumate converts UCUM units with, precise enough for a canonical value of 38
 * significant digits. By default ucumate computes the units that do not convert by a factor alone,
 * such as {@code Cel} and {@code [pH]}, in double arithmetic, and carries a division to 50
 * fractional digits, which leaves fewer than 38 significant digits of a small factor.
 *
 * <p>Every class that converts units calls {@link #install()} before it does so.
 */
public final class ExactUcumArithmetic implements SpecialUnitsFunctionProvider {

  /**
   * The number of fractional digits a division is carried to.
   *
   * <p>ucumate limits the fractional digits of a division, not its significant digits, so a small
   * enough factor still has too few of them. A factor below about 1e-62 has fewer than 38
   * significant digits, and one below 1e-100 becomes zero: {@code 1 /[ly]7} is stored as zero, and
   * {@code 1 '/[ly]4' = 1 '[ly]-4'} is false. This is an accepted departure from the Parquet on
   * FHIR specification, as units of that size are not used in health data.
   */
  private static final int DIVISION_SCALE = 100;

  /**
   * The largest magnitude of a value in a logarithmic unit, in the unit without its prefix: {@code
   * 1 MB} is 1,000,000 bels, and is beyond the limit, and {@code -20000 dB} is -2,000 bels, and is
   * within it. Such a value is an exponent, and ucumate expands the power to every digit it has, so
   * without a limit {@code -10000000 [pH]} runs for longer than 20 seconds, and {@code 1000000000
   * [pH]} exhausts the heap. Within the limit a conversion takes milliseconds.
   *
   * <p>The limit is an accepted departure from the Parquet on FHIR specification, which gives
   * {@code 20000 [pH]} a canonical value that is tiny but not zero.
   */
  @Nonnull static final BigDecimal MAX_EXPONENT = BigDecimal.valueOf(10_000);

  /**
   * The functions of the logarithmic units, by the names UCUM gives them, which convert to base
   * units by raising a number to the power of the value. {@code ld}, of {@code bit_s}, is not one
   * of them, because ucumate squares the value instead.
   */
  @Nonnull
  private static final Set<String> LOGARITHMIC =
      Set.of("pH", "hpX", "hpC", "hpM", "hpQ", "ln", "lg", "lgTimes2");

  /** Whether this arithmetic has been installed, guarded by the lock on this class. */
  private static boolean installed;

  @Nonnull private final Map<String, ConversionFunction> functions;

  private ExactUcumArithmetic() {
    final Map<String, ConversionFunction> limited =
        new HashMap<>(new PreciseSpecialUnitsFunctionProvider().getConversionFuncs());
    LOGARITHMIC.forEach(
        name -> {
          final ConversionFunction exact = limited.get(name);
          if (exact == null) {
            // Without this check, a function that ucumate renames would lose its limit unnoticed.
            throw new IllegalStateException("ucumate has no conversion function named " + name);
          }
          limited.put(name, limit(exact));
        });
    functions = Map.copyOf(limited);
  }

  /**
   * Makes ucumate use this arithmetic, the first time it is called. ucumate holds it for the whole
   * JVM, and keeps the factors of the units it has converted, and of some 800 more that it converts
   * as it is loaded. If something else in the JVM has used ucumate, those factors were computed
   * with its default arithmetic, so they are discarded, and each is computed again when it is next
   * needed.
   *
   * <p>A caller that finds the arithmetic being installed by another thread waits for it, so none
   * converts a unit with the default arithmetic. Code outside Pathling that uses ucumate directly
   * does not wait, so a conversion it is running at that moment can still store a less precise
   * factor.
   */
  public static synchronized void install() {
    if (installed) {
      return;
    }
    SpecialUnits.setProvider(new ExactUcumArithmetic());
    PreciseDecimal.setUnlimitedPrecision(DIVISION_SCALE);
    final CacheConfiguration cache =
        CacheConfiguration.fromProps(ConfigurationRegistry.get().asProps());
    PersistenceRegistry.initCache(
        new CacheConfiguration(
            cache.enable(),
            cache.maxCanonSize(),
            cache.maxValSize(),
            cache.recordStats(),
            // The units are not converted ahead of their use a second time.
            false,
            cache.preheatOverride(),
            cache.preheatCodeFilename()));
    installed = true;
  }

  @Override
  @Nonnull
  public Map<String, ConversionFunction> getConversionFuncs() {
    return functions;
  }

  /** Makes a logarithmic function refuse to raise a number to a power beyond the limit. */
  @Nonnull
  private static ConversionFunction limit(@Nonnull final ConversionFunction exact) {
    return SpecialUnitsFunctionProvider.of(
        exact::fromCanonical,
        value -> {
          if (value.getValue().abs().compareTo(MAX_EXPONENT) > 0) {
            throw new ArithmeticException(
                "The value of a logarithmic unit is beyond " + MAX_EXPONENT + " in magnitude");
          }
          return exact.toCanonical(value);
        });
  }
}
