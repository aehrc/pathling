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

package au.csiro.pathling.schema;

import static au.csiro.pathling.schema.SchemaFixtures.DEFINITIONS;
import static au.csiro.pathling.schema.SchemaFixtures.array;
import static au.csiro.pathling.schema.SchemaFixtures.field;
import static au.csiro.pathling.schema.SchemaFixtures.names;
import static au.csiro.pathling.schema.SchemaFixtures.struct;
import static au.csiro.pathling.schema.SchemaFixtures.structAt;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.definition.DefinitionContext;
import au.csiro.pathling.definition.NodeDefinition;
import au.csiro.pathling.definition.defaults.DefaultDefinitionContext;
import au.csiro.pathling.definition.defaults.DefaultPrimitiveDefinition;
import au.csiro.pathling.definition.defaults.DefaultResourceDefinition;
import au.csiro.pathling.definition.defaults.DefaultResourceTag;
import au.csiro.pathling.utilities.CanonicalStructure;
import au.csiro.pathling.utilities.StructureMerge;
import jakarta.annotation.Nonnull;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Tests the canonical structure taken from the FHIR definitions: the order of the fields at a node,
 * descent by field name, and termination over a graph that is cyclic (FR-057).
 *
 * <p>The order includes the layout's own fields, which have no definition element to take a
 * position from: {@code resourceType} at the head of a resource, the metadata group immediately
 * after the primitive it accompanies, and the annotations at the end of the container the annotated
 * element owns: a primitive's metadata group, or a complex element's own structure.
 */
class DefinitionCanonicalStructureTest {

  @Nonnull
  private static CanonicalStructure patient() {
    return DefinitionCanonicalStructure.forResource(DEFINITIONS, "Patient");
  }

  @Nonnull
  private static DefinitionCanonicalStructure child(
      @Nonnull final DefinitionCanonicalStructure structure, @Nonnull final String name) {
    return structure.elementStructure(structure.entry(name).orElseThrow()).orElseThrow();
  }

  private static CanonicalStructure descend(
      @Nonnull final CanonicalStructure structure, @Nonnull final String name) {
    return structure.field(name).orElseThrow();
  }

  @Test
  void ordersAResourceByDefinitionOrderWithTheLayoutFieldsAtTheirFixedPositions() {
    final List<String> expected =
        List.of(
            "resourceType",
            "id",
            "_id",
            "meta",
            "implicitRules",
            "_implicitRules",
            "language",
            "_language",
            "text",
            "extension",
            "modifierExtension",
            "identifier",
            "active",
            "_active",
            "name",
            "telecom",
            "gender",
            "_gender",
            "birthDate",
            "_birthDate",
            "deceasedBoolean",
            "_deceasedBoolean",
            "deceasedDateTime",
            "_deceasedDateTime",
            "address",
            "maritalStatus",
            "multipleBirthBoolean",
            "_multipleBirthBoolean",
            "multipleBirthInteger",
            "_multipleBirthInteger",
            "photo",
            "contact",
            "communication",
            "generalPractitioner",
            "managingOrganization",
            "link");
    assertEquals(expected, patient().fieldOrder());
  }

  @Test
  void placesTheCanonicalAnnotationsAtTheEndOfAQuantity() {
    final List<String> order =
        descend(
                DefinitionCanonicalStructure.forResource(DEFINITIONS, "Observation"),
                "valueQuantity")
            .fieldOrder();
    // The names are spelled out rather than taken from LayoutFields, because the first of them is
    // the name the Parquet on FHIR specification gives its own annotation and is therefore part of
    // the contract with any other implementation, not an internal choice. The order is part of the
    // contract too: the specification's form comes first, so a consumer reading the specification's
    // layout finds the specification's annotation where it expects it.
    assertEquals(
        List.of(
            "id",
            "_id",
            "extension",
            "value",
            "_value",
            "comparator",
            "_comparator",
            "unit",
            "_unit",
            "system",
            "_system",
            "code",
            "_code",
            "__canonical_code",
            "__canonical_value_exact"),
        order);
  }

  @Test
  void placesNoAnnotationBesideAnElement() {
    // An annotation lives in the container its element owns, so none is a field of the structure
    // that carries the element.
    assertTrue(
        DefinitionCanonicalStructure.forResource(DEFINITIONS, "Observation").fieldOrder().stream()
            .noneMatch(name -> name.startsWith("__")));
  }

  @Test
  void descendsByFieldNameToTheStructureForThatElement() {
    assertEquals(
        List.of(
            "id",
            "_id",
            "extension",
            "use",
            "_use",
            "text",
            "_text",
            "family",
            "_family",
            "given",
            "_given",
            "prefix",
            "_prefix",
            "suffix",
            "_suffix",
            "period"),
        descend(patient(), "name").fieldOrder());
    // The bounds of a period are themselves date times, so each carries a metadata group, which
    // holds their range annotations.
    assertEquals(
        List.of("id", "_id", "extension", "start", "_start", "end", "_end"),
        descend(descend(patient(), "name"), "period").fieldOrder());
  }

  @Test
  void describesTheMetadataGroupBesideAPrimitive() {
    final CanonicalStructure group = descend(patient(), "_gender");
    assertEquals(List.of("id", "extension"), group.fieldOrder());
    assertTrue(group.field("extension").isPresent());
  }

  /**
   * A resource that is not a domain resource has no {@code extension} of its own, and its
   * primitives' groups still carry extensions of the Extension type's own shape (T061a).
   */
  @Test
  void givesAGroupTheExtensionShapeOnAResourceWithoutExtensions() {
    final DefinitionCanonicalStructure patientGroupExtension =
        DefinitionCanonicalStructure.forResource(DEFINITIONS, "Patient")
            .metadataGroup("_gender")
            .orElseThrow()
            .extensionStructure("extension")
            .orElseThrow();
    for (final String[] typeAndPrimitive :
        List.of(
            new String[] {"Binary", "_contentType"},
            new String[] {"Bundle", "_timestamp"},
            new String[] {"Parameters", "_language"})) {
      final DefinitionCanonicalStructure resource =
          DefinitionCanonicalStructure.forResource(DEFINITIONS, typeAndPrimitive[0]);
      assertTrue(
          resource.entry("extension").isEmpty(),
          typeAndPrimitive[0] + " declares no extension of its own");
      final DefinitionCanonicalStructure extension =
          resource
              .metadataGroup(typeAndPrimitive[1])
              .orElseThrow()
              .extensionStructure("extension")
              .orElseThrow();
      assertEquals(
          patientGroupExtension.fieldOrder(),
          extension.fieldOrder(),
          "the extensions of a group on " + typeAndPrimitive[0] + " are not of the Extension type");
      assertTrue(extension.entry("url").isPresent());
      assertTrue(extension.entry("valueReference").isPresent());
    }
  }

  @Test
  void placesAPrimitivesAnnotationsInItsMetadataGroupAfterItsIdAndExtensions() {
    assertEquals(
        List.of("id", "extension", "__start", "__end"),
        descend(patient(), "_birthDate").fieldOrder());
    assertEquals(
        List.of("id", "extension", "__numeric"),
        descend(
                descend(
                    DefinitionCanonicalStructure.forResource(DEFINITIONS, "Observation"),
                    "valueQuantity"),
                "_value")
            .fieldOrder());
  }

  @Test
  void knowsNoStructureBeneathAPrimitiveOrAnAnnotation() {
    assertTrue(patient().field("birthDate").isEmpty());
    assertTrue(descend(patient(), "_birthDate").field("__start").isEmpty());
    assertTrue(patient().field("resourceType").isEmpty());
  }

  @Test
  void distinguishesTwoBackboneElementsOfTheSameResource() {
    // Every backbone element reports the same FHIR type, so a structure memoised by type would
    // hand the children of one of these to the other.
    // Both are descended from one structure, because a memo keyed by type only confuses them
    // where they share it.
    final CanonicalStructure patient = patient();
    final List<String> contact = descend(patient, "contact").fieldOrder();
    final List<String> link = descend(patient, "link").fieldOrder();

    assertEquals(
        List.of(
            "id",
            "_id",
            "extension",
            "modifierExtension",
            "relationship",
            "name",
            "telecom",
            "address",
            "gender",
            "_gender",
            "organization",
            "period"),
        contact);
    assertEquals(
        List.of("id", "_id", "extension", "modifierExtension", "other", "type", "_type"), link);
    assertNotEquals(contact, link);
  }

  @Test
  void reachesTheSameStructureForTheSameTypeByAnyPath() {
    // The memo is what makes a merge that descends the same types repeatedly affordable.
    final CanonicalStructure patient = patient();
    final CanonicalStructure fromPatient = descend(patient, "name");
    final CanonicalStructure fromContact = descend(descend(patient, "contact"), "name");
    assertSame(fromPatient, fromContact);
  }

  @Test
  @Timeout(30)
  void descendsASelfRecursiveTypeToAnArbitraryDepthWithoutExpandingIt() {
    CanonicalStructure extension = descend(patient(), "extension");
    final List<String> expected = extension.fieldOrder();
    assertEquals(List.of("id", "_id", "extension", "url", "_url"), expected.subList(0, 5));

    for (int i = 0; i < 100; i++) {
      final CanonicalStructure next = descend(extension, "extension");
      assertEquals(expected, next.fieldOrder());
      // The same structure answers at every depth, so nothing is expanded by descending further.
      assertSame(extension, next);
      extension = next;
    }
  }

  @Test
  @Timeout(30)
  void descendsACycleThroughTheEntriesTheTransformWalks() {
    // The transform descends through entries rather than names, and a cursor bug on a cyclic graph
    // hangs rather than failing, so the path it takes is exercised on its own (T031c). An
    // identifier carries an assigner, which is a reference, which carries an identifier.
    final DefinitionCanonicalStructure patient =
        DefinitionCanonicalStructure.forResource(DEFINITIONS, "Patient");
    DefinitionCanonicalStructure identifier = child(patient, "identifier");
    final DefinitionCanonicalStructure first = identifier;

    for (int i = 0; i < 100; i++) {
      identifier = child(child(identifier, "assigner"), "identifier");
      // The same structure answers at every depth, so descending further expands nothing.
      assertSame(first, identifier);
    }
    assertTrue(identifier.entry("system").isPresent());
  }

  @Test
  void expandsNothingUntilItIsAsked() {
    final CountingNodeDefinition counting =
        new CountingNodeDefinition(DEFINITIONS.findResourceDefinition("Patient"));
    final CanonicalStructure structure = DefinitionCanonicalStructure.of(counting, true);
    assertEquals(0, counting.getChildrenCalls());

    structure.fieldOrder();
    assertEquals(1, counting.getChildrenCalls());

    structure.fieldOrder();
    structure.field("name");
    structure.field("contact");
    assertEquals(1, counting.getChildrenCalls());
  }

  @Test
  void mergesTwoPrunedStructuresIntoDefinitionOrderRatherThanDiscoveryOrder() {
    // Neither operand determines the order: each is a subsequence of the canonical one, at the top
    // level and within the nested structure alike.
    final StructType left =
        struct(
            field("gender", DataTypes.StringType),
            field("birthDate", DataTypes.StringType),
            field("name", array(struct(field("given", array(DataTypes.StringType))))));
    final StructType right =
        struct(
            field("resourceType", DataTypes.StringType),
            field("active", DataTypes.BooleanType),
            field("_birthDate", struct(field("id", DataTypes.StringType))),
            field("name", array(struct(field("family", DataTypes.StringType)))));

    final StructType merged = StructureMerge.merge(left, right, patient());
    assertEquals(
        List.of("resourceType", "active", "name", "gender", "birthDate", "_birthDate"),
        names(merged));
    assertEquals(List.of("family", "given"), names(structAt(merged, "name")));

    // The merge is commutative, so the other order gives the same result.
    assertEquals(merged, StructureMerge.merge(right, left, patient()));
  }

  @Test
  void mergesTheVariantsOfAnOpenChoiceInTheOrderTheSpecificationListsThem() {
    // An open choice declares no order of its own, and the order the definition library reports
    // for it differs between runs, so the merge must take it from the specification's list of
    // open types: string before Address before Coding, at the top level and within a nested
    // extension alike.
    final StructType left =
        struct(
            field(
                "extension",
                array(
                    struct(
                        field("valueCoding", struct(field("code", DataTypes.StringType))),
                        field(
                            "extension",
                            array(
                                struct(
                                    field(
                                        "valueCoding", struct(field("code", DataTypes.StringType))),
                                    field("valueString", DataTypes.StringType))))))));
    final StructType right =
        struct(
            field(
                "extension",
                array(
                    struct(
                        field("valueAddress", struct(field("city", DataTypes.StringType))),
                        field("valueString", DataTypes.StringType)))));

    final StructType merged = StructureMerge.merge(left, right, patient());
    assertEquals(
        List.of("extension", "valueString", "valueAddress", "valueCoding"),
        names(structAt(merged, "extension")));
    assertEquals(
        List.of("valueString", "valueCoding"), names(structAt(merged, "extension", "extension")));
    assertEquals(merged, StructureMerge.merge(right, left, patient()));
  }

  @Test
  void keepsTheFieldOrderOfAStructuredAnnotationThroughAMerge() {
    // The exact canonical value is read by position, so a merge of quantities of differing shape
    // must keep the order its type declares. Ordering its fields by name would swap them.
    final StructType exact =
        struct(
            field("value", DataTypes.createDecimalType(38, 0)),
            field("scale", DataTypes.IntegerType));
    final StructType left =
        struct(
            field("value", DataTypes.StringType),
            field("comparator", DataTypes.StringType),
            field("__canonical_value_exact", exact));
    final StructType right =
        struct(field("value", DataTypes.StringType), field("__canonical_value_exact", exact));
    final CanonicalStructure quantity =
        descend(
            DefinitionCanonicalStructure.forResource(DEFINITIONS, "Observation"), "valueQuantity");

    final StructType merged = StructureMerge.merge(left, right, quantity);
    assertEquals(List.of("value", "scale"), names(structAt(merged, "__canonical_value_exact")));
    // A structure only one operand carries is ordered the same way.
    final StructType bare = struct(field("value", DataTypes.StringType));
    assertEquals(
        List.of("value", "scale"),
        names(structAt(StructureMerge.merge(left, bare, quantity), "__canonical_value_exact")));
  }

  /**
   * Whether a node is a resource decides whether it carries {@code resourceType}, so one type
   * reached both as a resource and not within one memo must yield a structure for each.
   */
  @Test
  void keepsAResourceAndTheSameTypeReachedAsAnElementApart() {
    final NodeDefinition patient = DEFINITIONS.findResourceDefinition("Patient");
    final Map<Object, DefinitionCanonicalStructure> memo = new HashMap<>();

    final DefinitionCanonicalStructure asResource =
        DefinitionCanonicalStructure.of(patient, true, memo);
    final DefinitionCanonicalStructure asElement =
        DefinitionCanonicalStructure.of(patient, false, memo);

    assertTrue(asResource.fieldOrder().contains("resourceType"));
    assertFalse(asElement.fieldOrder().contains("resourceType"));
    assertSame(asResource, DefinitionCanonicalStructure.of(patient, true, memo));
  }

  /**
   * The null type, which a YAML subject's empty list or null is given, is not a primitive (R23).
   */
  @Test
  void doesNotTakeTheNullTypeForAPrimitive() {
    assertFalse(PrimitiveTypes.isPrimitive(FHIRDefinedType.NULL));
  }

  /**
   * An element the definitions type as null is accepted, beside the typed elements, and has no
   * metadata group, because it holds no value a group could annotate (R23).
   */
  @Test
  void acceptsAnElementTypedAsNullWithoutAMetadataGroup() {
    final DefinitionContext definitions =
        DefaultDefinitionContext.of(
            DefaultResourceDefinition.of(
                DefaultResourceTag.of("Test"),
                DefaultPrimitiveDefinition.single("s", FHIRDefinedType.STRING),
                DefaultPrimitiveDefinition.of("emptycoll", FHIRDefinedType.NULL, -1)));

    final List<String> order =
        DefinitionCanonicalStructure.forResource(definitions, "Test").fieldOrder();

    assertTrue(order.containsAll(List.of("resourceType", "s", "_s")));
    assertFalse(order.contains("_emptycoll"));
  }

  /**
   * An element typed as null has no structure, so the search for the extension element that a
   * metadata group takes its shape from passes over it (R23).
   */
  @Test
  void givesAMetadataGroupBesideAnElementTypedAsNull() {
    final DefinitionCanonicalStructure structure =
        DefinitionCanonicalStructure.forResource(
            DefaultDefinitionContext.of(
                DefaultResourceDefinition.of(
                    DefaultResourceTag.of("Test"),
                    DefaultPrimitiveDefinition.of("emptycoll", FHIRDefinedType.NULL, -1),
                    DefaultPrimitiveDefinition.single("s", FHIRDefinedType.STRING))),
            "Test");

    assertTrue(structure.elementStructure(structure.entry("emptycoll").orElseThrow()).isEmpty());
    assertTrue(structure.metadataGroup("_s").isPresent());
  }
}
