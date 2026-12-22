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

package au.csiro.pathling.fhirpath.dsl;

import au.csiro.pathling.test.dsl.FhirPathDslTestBase;
import au.csiro.pathling.test.dsl.FhirPathTest;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;

/**
 * Tests for FHIRPath string functions as defined in the <a
 * href="https://hl7.org/fhirpath/">FHIRPath specification</a>: - join([separator: String]) : String
 * - startsWith(prefix: String) : Boolean - endsWith(suffix: String) : Boolean - contains(substring:
 * String) : Boolean
 */
public class StringFunctionsDslTest extends FhirPathDslTestBase {

  @FhirPathTest
  public Stream<DynamicTest> testJoin() {
    return builder()
        .withSubject(
            sb ->
                sb
                    // Empty values
                    .stringEmpty("emptyString")
                    // Single values
                    .string("singleString", "test")
                    // Arrays of strings
                    .stringArray("stringArray", "one", "two", "three")
                    // Arrays of other types
                    .integerArray("integerArray", 1, 2, 3)
                    .boolArray("booleanArray", true, false, true)
                    // Complex types
                    .element(
                        "person",
                        person -> person.string("firstName", "John").string("lastName", "Doe"))
                    .elementArray(
                        "people",
                        person1 -> person1.string("firstName", "Alice").string("lastName", "Smith"),
                        person2 -> person2.string("firstName", "Bob").string("lastName", "Jones")))
        .group("join() function with string arrays")
        // Basic join() tests with string arrays
        .testEquals(
            "onetwothree", "stringArray.join()", "join() without separator concatenates strings")
        .testEquals(
            "one,two,three", "stringArray.join(',')", "join() with comma separator works correctly")
        .testEquals(
            "one | two | three",
            "stringArray.join(' | ')",
            "join() with complex separator works correctly")
        .testEmpty("emptyString.join(',')", "join() on empty string returns empty")
        .group("join() function with single values")
        .testEquals("test", "singleString.join()", "join() on single string returns the string")
        .testEquals(
            "test",
            "singleString.join(',')",
            "join() on single string with separator returns the string")
        .group("join() function with complex expressions")
        .testEquals(
            "Alice,Bob",
            "people.where(lastName.exists()).firstName.join(',')",
            "join() works with selected properties")
        .group("join() function error cases")
        .testError("integerArray.join()", "join() error non-string type")
        .testError("person.join(',')", "join() errors on non-collection types")
        .build();
  }

  @FhirPathTest
  public Stream<DynamicTest> testStartsWith() {
    return builder()
        .withSubject(
            sb ->
                sb
                    // Empty values
                    .stringEmpty("emptyString")
                    // Single values
                    .string("singleString", "Hello, world!")
                    // Arrays of strings
                    .stringArray("stringArray", "one", "two", "three"))
        .group("startsWith() function with single values")
        .testTrue(
            "singleString.startsWith('Hello')", "startsWith() returns true when prefix matches")
        .testFalse(
            "singleString.startsWith('world')",
            "startsWith() returns false when prefix does not match")
        .testTrue("singleString.startsWith('')", "startsWith() returns true for an empty prefix")
        .testTrue(
            "singleString.startsWith('Hello, world!')",
            "startsWith() returns true when prefix equals the whole string")
        .group("startsWith() function with empty values")
        .testEmpty("emptyString.startsWith('Hello')", "startsWith() on empty input returns empty")
        .testEmpty(
            "singleString.startsWith({})", "startsWith() with empty prefix argument returns empty")
        .group("startsWith() function error cases")
        .testError(
            "stringArray.startsWith('o')",
            "startsWith() errors when input collection is not singular")
        .testError(
            "singleString.startsWith(stringArray)",
            "startsWith() errors when the argument is not singular")
        .build();
  }

  @FhirPathTest
  public Stream<DynamicTest> testEndsWith() {
    return builder()
        .withSubject(
            sb ->
                sb
                    // Empty values
                    .stringEmpty("emptyString")
                    // Single values
                    .string("singleString", "Hello, world!")
                    // Arrays of strings
                    .stringArray("stringArray", "one", "two", "three"))
        .group("endsWith() function with single values")
        .testTrue("singleString.endsWith('world!')", "endsWith() returns true when suffix matches")
        .testFalse(
            "singleString.endsWith('Hello')", "endsWith() returns false when suffix does not match")
        .testTrue("singleString.endsWith('')", "endsWith() returns true for an empty suffix")
        .testTrue(
            "singleString.endsWith('Hello, world!')",
            "endsWith() returns true when suffix equals the whole string")
        .group("endsWith() function with empty values")
        .testEmpty("emptyString.endsWith('world!')", "endsWith() on empty input returns empty")
        .testEmpty(
            "singleString.endsWith({})", "endsWith() with empty suffix argument returns empty")
        .group("endsWith() function error cases")
        .testError(
            "stringArray.endsWith('o')", "endsWith() errors when input collection is not singular")
        .testError(
            "singleString.endsWith(stringArray)",
            "endsWith() errors when the argument is not singular")
        .build();
  }

  @FhirPathTest
  public Stream<DynamicTest> testContains() {
    return builder()
        .withSubject(
            sb ->
                sb
                    // Empty values
                    .stringEmpty("emptyString")
                    // Single values
                    .string("singleString", "Hello, world!")
                    // Arrays of strings
                    .stringArray("stringArray", "one", "two", "three"))
        .group("contains() function with single values")
        .testTrue(
            "singleString.contains('lo, wo')", "contains() returns true when substring matches")
        .testFalse(
            "singleString.contains('goodbye')",
            "contains() returns false when substring does not match")
        .testTrue("singleString.contains('')", "contains() returns true for an empty substring")
        .testTrue(
            "singleString.contains('Hello, world!')",
            "contains() returns true when substring equals the whole string")
        .group("contains() function with empty values")
        .testEmpty("emptyString.contains('lo')", "contains() on empty input returns empty")
        .testEmpty(
            "singleString.contains({})", "contains() with empty substring argument returns empty")
        .group("contains() function error cases")
        .testError(
            "stringArray.contains('o')", "contains() errors when input collection is not singular")
        .testError(
            "singleString.contains(stringArray)",
            "contains() errors when the argument is not singular")
        .build();
  }
}
