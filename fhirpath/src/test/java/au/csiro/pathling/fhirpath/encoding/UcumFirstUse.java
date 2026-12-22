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

import au.csiro.pathling.encoders.terminology.ucum.Ucum;
import au.csiro.pathling.schema.annotation.kinds.QuantityCanonicalKind;
import jakarta.annotation.Nonnull;
import java.math.BigDecimal;
import java.util.List;

/**
 * Prints the canonical forms of some quantities, run in a JVM of its own by {@link
 * UcumFirstUseTest}. The first argument says how UCUM is first used: {@code schema}, by the
 * annotations; {@code encoders}, by loading the UCUM class of the legacy encoders; or {@code
 * conversion}, by converting every quantity with that class.
 */
public final class UcumFirstUse {

  /**
   * The quantities, as a value and a unit. The factors of the last five do not terminate. ucumate
   * keeps those of {@code ng/d}, {@code pg/d} and {@code mL/d} as soon as it is loaded, and any
   * other once it is used.
   */
  @Nonnull
  private static final List<List<String>> QUANTITIES =
      List.of(
          List.of("37", "Cel"),
          List.of("1", "[degF]"),
          List.of("1", "kg/mol"),
          List.of("7.4", "[pH]"),
          List.of("7", "/h"),
          List.of("1", "ng/d"),
          List.of("1000", "pg/d"),
          List.of("7", "mL/d"),
          List.of("1", "/[ly]"));

  private UcumFirstUse() {}

  /**
   * Prints each quantity's canonical form, after the given first use of UCUM.
   *
   * @param args the first use
   */
  public static void main(@Nonnull final String[] args) {
    switch (args[0]) {
      case "encoders" -> Ucum.service();
      case "conversion" ->
          QUANTITIES.forEach(q -> Ucum.getCanonical(new BigDecimal(q.get(0)), q.get(1)));
      default -> {
        // The annotations use UCUM first, below.
      }
    }
    QUANTITIES.forEach(
        q ->
            QuantityCanonicalKind.exactOf(q.get(0), QuantityCanonicalKind.UCUM_SYSTEM, q.get(1))
                .ifPresent(
                    exact ->
                        System.out.println(
                            UcumFirstUseTest.PREFIX
                                + String.join(" ", q)
                                + " = "
                                + exact.getValue().unscaledValue()
                                + "|"
                                + exact.getValue().scale()
                                + " "
                                + exact.getCode())));
  }
}
