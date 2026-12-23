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

package au.csiro.pathling.fhirpath.literal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.fhirpath.encoding.ImmutableCoding;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * @author Piotr Szul
 */
class CodingLiteralTest {

  static ImmutableCoding parseLiteral(final String s) {
    return ImmutableCoding.of(CodingLiteral.fromString(s));
  }

  @Test
  void emptyCodingFromLiteral() {
    Stream.of("|", "||", "|||", "''|''", "''|''|''", "''|''||''")
        .forEach(
            literal -> {
              final IllegalArgumentException error =
                  assertThrows(
                      IllegalArgumentException.class, () -> CodingLiteral.fromString(literal));
              assertTrue(error.getMessage().contains("must have a component that is not empty"));
            });
  }

  @Test
  void fromLiteral() {
    assertEquals(ImmutableCoding.of("system", null, "code", null), parseLiteral("system|code"));
    assertEquals(
        ImmutableCoding.of("system", "version", "code", null), parseLiteral("system|code|version"));
    assertEquals(
        ImmutableCoding.of("system", "version", "code", "display"),
        parseLiteral("system|code|version|display"));
    assertThrows(
        IllegalArgumentException.class,
        () -> CodingLiteral.fromString("system|code|version|display|true"));
    assertEquals(
        ImmutableCoding.of("system", null, "code", "display"),
        parseLiteral("system|code||display"));
    assertThrows(
        IllegalArgumentException.class, () -> CodingLiteral.fromString("system|code|||false"));
  }

  @Test
  void fromLiteralWithEncoding() {
    assertEquals(ImmutableCoding.of("system", null, "code", null), parseLiteral("'system'|'code'"));
    assertEquals(
        ImmutableCoding.of("system", null, "some|code", " \\(),'"),
        parseLiteral("'system'|'some|code'||' \\\\(),\\''"));
  }

  @Test
  void toLiteral() {
    assertEquals("|", CodingLiteral.toLiteral(ImmutableCoding.empty().toCoding()));
    assertEquals(
        "system|code",
        CodingLiteral.toLiteral(ImmutableCoding.of("system", null, "code", null).toCoding()));
    assertEquals(
        "system|code|version",
        CodingLiteral.toLiteral(ImmutableCoding.of("system", "version", "code", null).toCoding()));
    assertEquals(
        "system|code|version|display",
        CodingLiteral.toLiteral(
            ImmutableCoding.of("system", "version", "code", "display").toCoding()));
    assertEquals(
        "system|code||display",
        CodingLiteral.toLiteral(ImmutableCoding.of("system", null, "code", "display").toCoding()));
    assertEquals(
        "system|",
        CodingLiteral.toLiteral(ImmutableCoding.of("system", null, null, null).toCoding()));
  }

  @Test
  void toLiteralQuoted() {
    assertEquals(
        "system|'special|code'|version|'\\'some display\\''",
        CodingLiteral.toLiteral(
            ImmutableCoding.of("system", "version", "special|code", "'some display'").toCoding()));
  }

  // A quoted component that ends in an escaped backslash is closed by the quote that follows it,
  // as it is by the lexer.
  @Test
  void fromLiteralWithTrailingEscapedBackslash() {
    assertEquals(
        ImmutableCoding.of("http://x", "v", "C:\\", null), parseLiteral("http://x|'C:\\\\'|v"));
    assertEquals(
        ImmutableCoding.of("a\\", null, "b\\\\", null), parseLiteral("'a\\\\'|'b\\\\\\\\'"));
  }

  // An escaped quote does not close a component, including when it follows an escaped backslash.
  @Test
  void fromLiteralWithEscapedQuoteAfterEscapedBackslash() {
    assertEquals(
        ImmutableCoding.of("system", null, "a\\'b", null), parseLiteral("system|'a\\\\\\'b'"));
  }

  // A component that needs quoting and ends in a backslash survives a round trip.
  @Test
  void roundTripsTrailingBackslash() {
    final ImmutableCoding coding = ImmutableCoding.of("system", null, "C:\\some dir\\", null);
    final String literal = CodingLiteral.toLiteral(coding.toCoding());
    assertEquals("system|'C:\\\\some dir\\\\'", literal);
    assertEquals(coding, parseLiteral(literal));
  }

  // The lexer ends a quoted component at the first unescaped quote, so a quote within one must be
  // escaped.
  @Test
  void fromLiteralWithUnescapedQuoteInComponent() {
    assertThrows(IllegalArgumentException.class, () -> CodingLiteral.fromString("system|'it's'"));
  }

  // A component left open by an escaped closing quote is malformed.
  @Test
  void fromLiteralWithUnterminatedComponent() {
    assertThrows(IllegalArgumentException.class, () -> CodingLiteral.fromString("system|'C:\\'|v"));
  }

  @Test
  void fromMalformedString() {
    assertThrows(
        IllegalArgumentException.class, () -> CodingLiteral.fromString("http://snomed.info/sct"));
  }
}
