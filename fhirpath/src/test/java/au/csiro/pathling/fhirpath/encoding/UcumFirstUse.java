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
import io.github.fhnaumann.funcs.UCUMService;
import io.github.fhnaumann.util.PreciseDecimal;
import jakarta.annotation.Nonnull;
import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

/**
 * Prints the canonical forms of some quantities, run in a JVM of its own by {@link
 * UcumFirstUseTest}. The first argument says how UCUM is first used: {@code schema}, by the
 * annotations; {@code encoders}, by loading the UCUM class of the legacy encoders; {@code
 * conversion}, by converting every quantity with that class; {@code library}, by converting them
 * with ucumate itself, as an application may; or {@code concurrent}, by several threads that
 * convert them for the legacy encoders and for the annotations at once.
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
   * @throws Exception if a concurrent use fails
   */
  public static void main(@Nonnull final String[] args) throws Exception {
    switch (args[0]) {
      case "encoders" -> Ucum.service();
      case "conversion" -> convertForLegacyEncoders();
      case "library" -> {
        final UCUMService service = new UCUMService();
        QUANTITIES.forEach(q -> service.canonicalize(new PreciseDecimal(q.get(0)), q.get(1)));
      }
      case "concurrent" -> convertConcurrently();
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

  private static void convertForLegacyEncoders() {
    QUANTITIES.forEach(q -> Ucum.getCanonical(new BigDecimal(q.get(0)), q.get(1)));
  }

  private static void convertForAnnotations() {
    QUANTITIES.forEach(
        q -> QuantityCanonicalKind.exactOf(q.get(0), QuantityCanonicalKind.UCUM_SYSTEM, q.get(1)));
  }

  /** Starts both uses together, so that they compete to set the arithmetic. */
  private static void convertConcurrently() throws Exception {
    final int threads = 8;
    final CyclicBarrier start = new CyclicBarrier(threads);
    try (final ExecutorService executor = Executors.newFixedThreadPool(threads)) {
      final List<Future<Void>> uses =
          IntStream.range(0, threads)
              .mapToObj(
                  i ->
                      executor.<Void>submit(
                          () -> {
                            start.await();
                            if (i % 2 == 0) {
                              convertForLegacyEncoders();
                            } else {
                              convertForAnnotations();
                            }
                            return null;
                          }))
              .toList();
      for (final Future<Void> use : uses) {
        use.get();
      }
    }
  }
}
