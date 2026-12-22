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
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.math.BigDecimal;
import java.util.List;
import java.util.stream.Stream;
import org.hl7.fhir.r4.model.CodeableConcept;
import org.hl7.fhir.r4.model.Coding;
import org.hl7.fhir.r4.model.Encounter;
import org.hl7.fhir.r4.model.Extension;
import org.hl7.fhir.r4.model.Observation;
import org.hl7.fhir.r4.model.Observation.ObservationComponentComponent;
import org.hl7.fhir.r4.model.Quantity;
import org.hl7.fhir.r4.model.Quantity.QuantityComparator;
import org.hl7.fhir.r4.model.StringType;
import org.junit.jupiter.api.DynamicTest;

/**
 * Tests that a System.Coding has a system, version, code and display alone, that a stored Coding is
 * converted to one where it meets one or is selected as one, and that it is otherwise kept as it is
 * stored (issue #2919).
 */
public class SystemCodingDslTest extends FhirPathDslTestBase {

  private static final String EXTENSION_URL = "http://example.org/e";
  private static final String UCUM = "http://unitsofmeasure.org";
  private static final String EMPTY_LITERAL =
      "Coding literal must have a component that is not empty. It must be of form:"
          + " <system>|<code>[|<version>[|<display>]].";

  @Nonnull
  private static Coding storedCoding(
      @Nonnull final String code, @Nonnull final String id, final boolean userSelected) {
    final Coding coding = new Coding("http://s", code, null);
    coding.setUserSelected(userSelected);
    coding.setId(id);
    coding.addExtension(new Extension(EXTENSION_URL, new StringType("ext-" + id)));
    return coding;
  }

  /**
   * An Encounter with a singular Coding, a repeating one whose first two items differ only in what
   * a System.Coding does not have, and a type that has no Coding.
   */
  @Nonnull
  private static Encounter encounter() {
    final Encounter encounter = new Encounter();
    encounter.setId("e1");
    encounter.setStatus(Encounter.EncounterStatus.FINISHED);
    encounter.setClass_(storedCoding("a", "c0", true));
    encounter.addType(
        new CodeableConcept()
            .addCoding(storedCoding("a", "c1", true))
            .addCoding(storedCoding("a", "c2", false))
            .addCoding(storedCoding("b", "c3", false)));
    encounter.addType(new CodeableConcept().setText("no coding"));
    return encounter;
  }

  @Nonnull
  private static ObservationComponentComponent component(
      @Nonnull final String value,
      @Nullable final String code,
      @Nullable final QuantityComparator comparator) {
    final Quantity quantity = new Quantity().setValue(new BigDecimal(value)).setUnit("unit");
    if (code != null) {
      quantity.setSystem(UCUM).setCode(code);
    }
    if (comparator != null) {
      quantity.setComparator(comparator);
    }
    quantity.setId("q" + value);
    return new ObservationComponentComponent().setValue(quantity);
  }

  @FhirPathTest
  public Stream<DynamicTest> testLiteral() {
    return builder()
        .withResource(encounter())
        .group("System.Coding literal")
        .testEquals("http://s", "(http://s|a|v1|Alpha).system", "has a system")
        .testEquals("v1", "(http://s|a|v1|Alpha).version", "has a version")
        .testEquals("a", "(http://s|a|v1|Alpha).code", "has a code")
        .testEquals("Alpha", "(http://s|a|v1|Alpha).display", "has a display")
        .testEmpty("(http://s|a|v1|Alpha).userSelected", "has no userSelected")
        .testEmpty("(http://s|a|v1|Alpha).id", "has no id")
        .testError(
            "Coding literal must not have a fifth component, because a System.Coding has no"
                + " userSelected. It must be of form: <system>|<code>[|<version>[|<display>]].",
            "http://s|a|v1|Alpha|true",
            "with a fifth component is an error")
        .testError(
            "Coding literal must not have a fifth component, because a System.Coding has no"
                + " userSelected. It must be of form: <system>|<code>[|<version>[|<display>]].",
            "http://s|a|v1|Alpha|",
            "with an empty fifth component is an error")
        .testError(EMPTY_LITERAL, "''|''", "with two empty components is an error")
        .testError(EMPTY_LITERAL, "||", "with three empty components is an error")
        .testError(EMPTY_LITERAL, "|||", "with four empty components is an error")
        .build();
  }

  @FhirPathTest
  public Stream<DynamicTest> testStoredCodingKeepsItsShape() {
    return builder()
        .withResource(encounter())
        .group("Stored Coding")
        .testEquals("c0", "class.id", "singular keeps its id")
        .testEquals(true, "class.userSelected", "singular keeps its userSelected")
        .testEquals(
            "ext-c0",
            "class.extension('" + EXTENSION_URL + "').value.ofType(string)",
            "singular keeps its extension")
        .testEquals(List.of("c1", "c2", "c3"), "type.coding.id", "repeating keeps its ids")
        .testEquals(
            List.of(true, false, false),
            "type.coding.userSelected",
            "repeating keeps its userSelected")
        .testEquals(3, "type.coding.extension.count()", "repeating keeps its extensions")
        .group("Stored Coding combined with a stored one")
        .testEquals(
            List.of("c0", "c1", "c2", "c3"),
            "class.combine(type.coding).id",
            "combine keeps the ids")
        .testEquals(
            4, "class.combine(type.coding).extension.count()", "combine keeps the extensions")
        .testEquals(
            List.of(true, false),
            "(class | type.coding).userSelected",
            "union keeps the userSelected of the first of each set of equal Codings")
        .testEquals(List.of("c0", "c3"), "(class | type.coding).id", "union keeps the ids")
        .build();
  }

  @FhirPathTest
  public Stream<DynamicTest> testStoredCombinedWithSystem() {
    return builder()
        .withResource(encounter())
        .group("Stored Coding combined with a System one")
        .testEquals(List.of("a", "x"), "(class | http://s|x).code", "stored | System")
        .testEquals(List.of("x", "a"), "(http://s|x | class).code", "System | stored")
        .testEquals(
            List.of("a", "b", "x"),
            "(type.coding | http://s|x).code",
            "repeating | System drops duplicates")
        .testEquals(
            List.of("x", "a", "b"),
            "(http://s|x | type.coding).code",
            "System | repeating drops duplicates")
        .testEquals(
            List.of("a", "a", "b", "x"),
            "type.coding.combine(http://s|x).code",
            "repeating combined with System keeps duplicates")
        .testEquals(1, "(class | http://s|a).count()", "an equal Coding is one item")
        .testEmpty("(class | http://s|x).id", "stored | System has no id")
        .testEmpty("(http://s|x | class).id", "System | stored has no id")
        .testEmpty("(class | http://s|x).userSelected", "stored | System has no userSelected")
        .testEmpty("(http://s|x | class).userSelected", "System | stored has no userSelected")
        .testEmpty("(type.coding | http://s|x).extension", "stored | System has no extension")
        .testEmpty("(http://s|x | type.coding).extension", "System | stored has no extension")
        .testEmpty("(http://s|x).combine(type.coding).extension", "combine has no extension")
        .testEquals(
            1, "(serviceType.coding | http://s|x).count()", "an empty stored operand adds nothing")
        .testEquals(1, "(http://s|x | {}).count()", "an empty literal adds nothing")
        .build();
  }

  @FhirPathTest
  public Stream<DynamicTest> testEquality() {
    return builder()
        .withResource(encounter())
        .group("Coding equality")
        .testTrue("class = http://s|a", "stored = System ignores userSelected")
        .testTrue("http://s|a = class", "System = stored ignores userSelected")
        .testTrue("type.coding[0] = type.coding[1]", "stored = stored ignores id and userSelected")
        .testFalse("class = http://t|a", "a different system is not equal")
        .testFalse("class = http://s|b", "a different code is not equal")
        .testFalse("class = http://s|a|v1", "a different version is not equal")
        .testFalse("class = http://s|a||Alpha", "a different display is not equal")
        .testFalse("class != http://s|a", "stored != System ignores userSelected")
        .testTrue("type.coding contains http://s|a", "contains")
        .testTrue("http://s|b in type.coding", "in")
        .testEquals(
            List.of("c1", "c3"), "type.coding.distinct().id", "distinct keeps the first as stored")
        .testEquals(2, "type.coding.distinct().extension.count()", "distinct keeps the extensions")
        .testEmpty("serviceType.coding = http://s|a", "an empty operand is empty")
        .build();
  }

  @FhirPathTest
  public Stream<DynamicTest> testSelectedAsSystemCoding() {
    return builder()
        .withResource(encounter())
        .group("as and ofType System.Coding")
        .testEquals("a", "class.as(System.Coding).code", "as() gives the Coding")
        .testEquals("a", "(class as System.Coding).code", "the as operator gives the Coding")
        .testEmpty("class.as(System.Coding).id", "as() drops the id")
        .testEmpty("class.as(System.Coding).userSelected", "as() drops userSelected")
        .testEmpty("class.as(System.Coding).extension", "as() drops the extensions")
        .testEquals(
            List.of("a", "a", "b"), "type.coding.ofType(System.Coding).code", "ofType() repeats")
        .testEmpty("type.coding.ofType(System.Coding).id", "ofType() drops the ids")
        .testEmpty("type.coding.ofType(System.Coding).extension", "ofType() drops the extensions")
        .testEquals("a", "(http://s|a).ofType(System.Coding).code", "a System Coding is unchanged")
        .testEmpty("serviceType.coding.ofType(System.Coding)", "an empty collection is empty")
        .testError("type.coding.as(System.Coding)", "as() of more than one item is an error")
        .group("as and ofType FHIR.Coding")
        .testEquals("c0", "class.as(FHIR.Coding).id", "as(FHIR.Coding) keeps the id")
        .testEquals("c0", "class.as(Coding).id", "as(Coding) keeps the id")
        .testEquals(
            List.of("c1", "c2", "c3"), "type.coding.ofType(Coding).id", "ofType(Coding) keeps ids")
        .testEquals(
            3,
            "type.coding.ofType(FHIR.Coding).extension.count()",
            "ofType(FHIR.Coding) keeps the extensions")
        .group("is")
        .testTrue("class is System.Coding", "a stored Coding is still a System.Coding")
        .testTrue("class is FHIR.Coding", "a stored Coding is still a FHIR.Coding")
        .testTrue("http://s|a is FHIR.Coding", "a System Coding is still a FHIR.Coding")
        .group("type()")
        .testEquals("FHIR", "class.type().namespace", "a stored Coding is of the FHIR namespace")
        .testEquals("System", "(http://s|a).type().namespace", "a literal is of System")
        .build();
  }

  @FhirPathTest
  public Stream<DynamicTest> testToString() {
    return builder()
        .withResource(encounter())
        .group("Coding toString()")
        .testEquals("http://s|a", "class.toString()", "a stored Coding has no fifth component")
        .testEquals(
            "http://s|a|v1|Alpha", "(http://s|a|v1|Alpha).toString()", "a literal round-trips")
        .testEquals("http://s|", "(http://s|).toString()", "a literal with only a system")
        .testEquals("|a", "(|a).toString()", "a literal with only a code")
        .testEquals("|||d", "(|||d).toString()", "a literal with only a display")
        .testEmpty("serviceType.coding.toString()", "an empty collection is empty")
        .build();
  }

  @FhirPathTest
  public Stream<DynamicTest> testSelectedAsSystemQuantity() {
    final Observation observation = new Observation();
    observation.setId("o1");
    observation.setStatus(Observation.ObservationStatus.FINAL);
    observation.setValue(component("5", "mg", null).getValueQuantity());
    observation.addComponent(component("1", "mg", null));
    // A quantity with a comparator has no System form.
    observation.addComponent(component("2", "mg", QuantityComparator.LESS_THAN));
    // Neither has one whose value a System.Decimal cannot hold.
    observation.addComponent(component("1.0E33", "mg", null));
    // A quantity without a system and code has one.
    observation.addComponent(component("4", null, null));
    // A quantity without a value has one.
    final Quantity withoutValue = new Quantity().setUnit("mg").setSystem(UCUM).setCode("mg");
    observation.addComponent(new ObservationComponentComponent().setValue(withoutValue));
    // A quantity with more digits than a System.Decimal holds is rounded.
    observation.addComponent(component("0.12345678901234", "mg", null));
    return builder()
        .withResource(observation)
        .group("as and ofType System.Quantity")
        .testEquals("mg", "value.as(System.Quantity).code", "as() gives the quantity")
        .testEmpty("value.as(System.Quantity).id", "as() drops the id")
        .testEquals("q5", "value.as(Quantity).id", "as(Quantity) keeps the id")
        .testEquals("q5", "value.as(FHIR.Quantity).id", "as(FHIR.Quantity) keeps the id")
        .testEquals(
            4,
            "component.value.ofType(System.Quantity).count()",
            "ofType() drops the quantities that have no System form")
        .testEquals(
            4.0,
            "component.value.ofType(System.Quantity).where(code.empty()).value",
            "ofType() keeps a quantity without a system and code")
        .testEquals(
            6, "component.value.ofType(Quantity).count()", "ofType(Quantity) keeps every quantity")
        .testEquals(
            "0.12345679 'mg'",
            "component[5].value.ofType(System.Quantity).toString()",
            "ofType() rounds the value")
        .testEquals(
            "0.12345679 'mg'",
            "component[5].value.as(System.Quantity).toString()",
            "as() rounds the value")
        .testEquals(
            "0.12345678901234 'mg'",
            "component[5].value.ofType(Quantity).toString()",
            "ofType(Quantity) keeps the stored value")
        .testEmpty("component[1].value.as(System.Quantity)", "as() of a quantity with a comparator")
        .testEmpty("component[2].value.as(System.Quantity)", "as() of a quantity out of range")
        .testTrue(
            "component[1].value.ofType(Quantity) is System.Quantity",
            "is does not depend on the conversion")
        .testEquals(7.0, "(7 'mg').as(System.Quantity).value", "a System quantity is unchanged")
        .build();
  }
}
