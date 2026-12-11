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

package au.csiro.pathling.io;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import au.csiro.pathling.definition.ResourceDefinition;
import jakarta.annotation.Nonnull;
import java.util.List;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.MetadataBuilder;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;

/**
 * Tests the schema check from schemas alone: the layout rule for stored and defined schemas (T005,
 * FR-003, FR-006, FR-007), the inferred-JSON rule (T006, FR-004, FR-006) and the inferred-XML rule
 * (FR-005).
 */
class SchemaCheckTest {

  /** An Observation schema holding every annotation, each at its stored type. */
  @Nonnull
  private static final String ANNOTATED_OBSERVATION =
      "resourceType STRING, id STRING, effectiveDateTime STRING,"
          + " _effectiveDateTime STRUCT<__start: TIMESTAMP, __end: TIMESTAMP>,"
          + " valueQuantity STRUCT<value: STRING, _value: STRUCT<__numeric: DECIMAL(38,8)>,"
          + " unit: STRING, system: STRING, code: STRING, __canonical_code: STRING,"
          + " __canonical_value_exact: STRUCT<value: DECIMAL(38,0), scale: INT>>";

  @Nonnull
  private static ResourceDefinition resource(@Nonnull final String resourceType) {
    return TransformFixtures.DEFINITIONS.findResourceDefinition(resourceType);
  }

  private static void assertLayoutPasses(
      @Nonnull final String resourceType,
      @Nonnull final StructType schema,
      final boolean checkAnnotations) {
    assertDoesNotThrow(
        () -> SchemaCheck.layout(resource(resourceType), schema, checkAnnotations),
        schema.simpleString());
  }

  private static void assertLayoutPasses(
      @Nonnull final String resourceType, @Nonnull final String ddl) {
    // Stored and defined schemas follow the same rule outside their annotations.
    assertLayoutPasses(resourceType, StructType.fromDDL(ddl), true);
    assertLayoutPasses(resourceType, StructType.fromDDL(ddl), false);
  }

  private static void assertLayoutFails(
      @Nonnull final String resourceType,
      @Nonnull final StructType schema,
      final boolean checkAnnotations,
      @Nonnull final String message) {
    final ResourceDefinition resource = resource(resourceType);
    final NonConformantSchemaException error =
        assertThrows(
            NonConformantSchemaException.class,
            () -> SchemaCheck.layout(resource, schema, checkAnnotations),
            schema.simpleString());
    assertEquals(message, error.getMessage());
  }

  private static void assertLayoutFails(
      @Nonnull final String resourceType,
      @Nonnull final String ddl,
      @Nonnull final String message) {
    assertLayoutFails(resourceType, StructType.fromDDL(ddl), true, message);
    assertLayoutFails(resourceType, StructType.fromDDL(ddl), false, message);
  }

  private static void assertInferredJsonPasses(
      @Nonnull final String resourceType, @Nonnull final String ddl) {
    assertDoesNotThrow(
        () -> SchemaCheck.inferredJson(resource(resourceType), StructType.fromDDL(ddl)), ddl);
  }

  private static void assertInferredJsonFails(
      @Nonnull final String resourceType,
      @Nonnull final String ddl,
      @Nonnull final String message) {
    final ResourceDefinition resource = resource(resourceType);
    final StructType schema = StructType.fromDDL(ddl);
    final NonConformantSchemaException error =
        assertThrows(
            NonConformantSchemaException.class,
            () -> SchemaCheck.inferredJson(resource, schema),
            ddl);
    assertEquals(message, error.getMessage());
  }

  private static void assertInferredXmlPasses(
      @Nonnull final String resourceType, @Nonnull final String ddl) {
    assertDoesNotThrow(
        () -> SchemaCheck.inferredXml(resource(resourceType), StructType.fromDDL(ddl)), ddl);
  }

  private static void assertInferredXmlFails(
      @Nonnull final String resourceType,
      @Nonnull final String ddl,
      @Nonnull final String message) {
    final ResourceDefinition resource = resource(resourceType);
    final StructType schema = StructType.fromDDL(ddl);
    final NonConformantSchemaException error =
        assertThrows(
            NonConformantSchemaException.class,
            () -> SchemaCheck.inferredXml(resource, schema),
            ddl);
    assertEquals(message, error.getMessage());
  }

  // The layout rule (T005).

  @Test
  void layoutPassesEachPrimitiveAtItsStoredType() {
    assertLayoutPasses(
        "Patient",
        "resourceType STRING, id STRING, active BOOLEAN, gender STRING, birthDate STRING,"
            + " multipleBirthInteger INT, photo ARRAY<STRUCT<data: BINARY, size: INT>>,"
            + " extension ARRAY<STRUCT<url: STRING, valueDecimal: STRING>>");
    assertLayoutPasses(
        "Observation",
        "resourceType STRING, status STRING, valueQuantity STRUCT<value: STRING>,"
            + " component ARRAY<STRUCT<valueInteger: INT, valueBoolean: BOOLEAN>>");
  }

  @Test
  void layoutFailsAPrimitiveAtAnyOtherType() {
    assertLayoutFails(
        "Patient",
        NonConformantParquetFixtures.multipleBirthIntegerAsLong(TransformFixtures.spark()).schema(),
        true,
        "Patient: multipleBirthInteger: expected integer (stored as int), found bigint");
    assertLayoutFails(
        "Patient",
        NonConformantParquetFixtures.decimalAsParquetDecimal(TransformFixtures.spark()).schema(),
        true,
        "Patient: extension.valueDecimal: expected decimal (stored as string), found"
            + " decimal(10,2)");
    assertLayoutFails(
        "Observation",
        "resourceType STRING, valueQuantity STRUCT<value: DOUBLE>",
        "Observation: valueQuantity.value: expected decimal (stored as string), found double");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, birthDate INT",
        "Patient: birthDate: expected date (stored as string), found int");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, active STRING",
        "Patient: active: expected boolean (stored as boolean), found string");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, photo ARRAY<STRUCT<data: STRING>>",
        "Patient: photo.data: expected base64Binary (stored as binary), found string");
    // A collated string is a type of its own, not the string the layout stores text at.
    assertLayoutFails(
        "Patient",
        "resourceType STRING, gender STRING COLLATE UTF8_LCASE",
        "Patient: gender: expected code (stored as string), found string collate UTF8_LCASE");
    assertLayoutFails(
        "Patient", "resourceType INT", "Patient: resourceType: expected string, found int");
  }

  @Test
  void layoutFailsACardinalityThatContradictsTheDefinitions() {
    assertLayoutFails(
        "Patient",
        "resourceType STRING, name STRUCT<family: STRING>",
        "Patient: name: expected an array of HumanName, found a structure");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, gender ARRAY<STRING>",
        "Patient: gender: expected code, found an array of string");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, name ARRAY<STRUCT<given: STRING>>",
        "Patient: name.given: expected an array of string, found string");
  }

  @Test
  void layoutChecksMetadataGroups() {
    assertLayoutPasses(
        "Patient",
        "resourceType STRING, birthDate STRING, _birthDate STRUCT<id: STRING,"
            + " extension: ARRAY<STRUCT<url: STRING, valueString: STRING>>>,"
            + " name ARRAY<STRUCT<given: ARRAY<STRING>, _given: ARRAY<STRUCT<id: STRING>>>>");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, _birthDate STRING",
        "Patient: _birthDate: expected a metadata group, found string");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, name ARRAY<STRUCT<_given: STRUCT<id: STRING>>>",
        "Patient: name._given: expected an array of metadata groups, found a structure");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, _birthDate STRUCT<id: INT>",
        "Patient: _birthDate.id: expected string, found int");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, _birthDate STRUCT<extension: STRUCT<url: STRING>>",
        "Patient: _birthDate.extension: expected an array of Extension, found a structure");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, _birthDate STRUCT<extension: ARRAY<STRUCT<url: INT>>>",
        "Patient: _birthDate.extension.url: expected uri (stored as string), found int");
  }

  @Test
  void layoutFailsAFieldTheDefinitionsDoNotDescribe() {
    assertLayoutFails(
        "Patient",
        NonConformantParquetFixtures.rescuedDataColumn(TransformFixtures.spark()).schema(),
        true,
        "Patient: _rescued_data: expected no field (not described by the definitions), found"
            + " string");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, contained ARRAY<STRUCT<resourceType: STRING>>",
        "Patient: contained: expected no field (not described by the definitions), found an"
            + " array of structures");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, name ARRAY<STRUCT<family: STRING, nickname: STRING>>",
        "Patient: name.nickname: expected no field (not described by the definitions), found"
            + " string");
    assertLayoutFails(
        "Patient",
        "resourceType STRING, _birthDate STRUCT<id: STRING, note: STRING>",
        "Patient: _birthDate.note: expected no field (not described by the definitions), found"
            + " string");
  }

  @Test
  void layoutPassesASubsetOfTheLayout() {
    assertLayoutPasses(
        "Patient",
        NonConformantParquetFixtures.layoutSubset(TransformFixtures.spark()).schema(),
        true);
    assertLayoutPasses("Patient", "gender STRING");
  }

  @Test
  void storedSchemaChecksKnownAnnotationsAndIgnoresUnknownOnes() {
    assertLayoutPasses("Observation", StructType.fromDDL(ANNOTATED_OBSERVATION), true);
    // A numeric annotation at the type pre-release builds stored it at is accepted (R35).
    assertLayoutPasses(
        "Observation",
        StructType.fromDDL(ANNOTATED_OBSERVATION.replace("DECIMAL(38,8)", "DECIMAL(38,6)")),
        true);
    assertLayoutFails(
        "Observation",
        NonConformantParquetFixtures.numericAnnotationAsString(TransformFixtures.spark()).schema(),
        true,
        "Observation: valueQuantity._value.__numeric: expected decimal(38,8) or decimal(38,6),"
            + " found string");
    assertLayoutPasses(
        "Observation",
        NonConformantParquetFixtures.unknownAnnotation(TransformFixtures.spark()).schema(),
        true);
    assertLayoutFails(
        "Observation",
        StructType.fromDDL("resourceType STRING, _effectiveDateTime STRUCT<__start: STRING>"),
        true,
        "Observation: _effectiveDateTime.__start: expected timestamp, found string");
    assertLayoutFails(
        "Observation",
        StructType.fromDDL("resourceType STRING, valueQuantity STRUCT<__canonical_code: INT>"),
        true,
        "Observation: valueQuantity.__canonical_code: expected string, found int");
    assertLayoutFails(
        "Observation",
        StructType.fromDDL(
            "resourceType STRING, valueQuantity STRUCT<__canonical_value_exact:"
                + " STRUCT<value: DECIMAL(38,0), scale: BIGINT>>"),
        true,
        "Observation: valueQuantity.__canonical_value_exact: expected"
            + " struct<value:decimal(38,0),scale:int>, found"
            + " struct<value:decimal(38,0),scale:bigint>");
    assertLayoutPasses(
        "Observation",
        StructType.fromDDL(
            "resourceType STRING, valueQuantity STRUCT<__canonical_value_exact:"
                + " STRUCT<scale: INT, value: DECIMAL(38,0)>>"),
        true);
    assertLayoutPasses(
        "Observation",
        StructType.fromDDL("resourceType STRING, valueQuantity STRUCT<value: STRING, __foo: INT>"),
        true);
  }

  /**
   * A stored schema accepts {@code bigint}, the type Spark reads the unsigned logical type as, for
   * an {@code unsignedInt} or a {@code positiveInt}, and for no other integer; a defined schema
   * accepts it for neither (FR-007).
   */
  @Test
  void onlyAStoredSchemaAcceptsBigintForTheUnsignedTypes() {
    final StructType unsigned =
        StructType.fromDDL("resourceType STRING, priority BIGINT, minutesDuration BIGINT");
    assertLayoutPasses("Appointment", unsigned, true);
    assertLayoutFails(
        "Appointment",
        unsigned,
        false,
        "Appointment: priority: expected unsignedInt (stored as int), found bigint");
    assertLayoutFails(
        "Appointment",
        StructType.fromDDL("resourceType STRING, minutesDuration BIGINT"),
        false,
        "Appointment: minutesDuration: expected positiveInt (stored as int), found bigint");
    assertLayoutFails(
        "Patient",
        StructType.fromDDL("resourceType STRING, multipleBirthInteger BIGINT"),
        true,
        "Patient: multipleBirthInteger: expected integer (stored as int), found bigint");
  }

  @Test
  void definedSchemaIgnoresItsAnnotations() {
    assertLayoutPasses(
        "Observation",
        NonConformantParquetFixtures.numericAnnotationAsString(TransformFixtures.spark()).schema(),
        false);
    assertLayoutPasses(
        "Observation",
        StructType.fromDDL(
            "resourceType STRING, _effectiveDateTime STRUCT<__start: STRING, __foo: INT>,"
                + " valueQuantity STRUCT<__canonical_code: INT,"
                + " __canonical_value_exact: STRING>"),
        false);
  }

  @Test
  void layoutIgnoresNullabilityAndFieldMetadata() {
    final Metadata metadata = new MetadataBuilder().putString("comment", "kept").build();
    final StructType patient =
        new StructType()
            .add("resourceType", DataTypes.StringType, false, metadata)
            .add(
                "name",
                DataTypes.createArrayType(
                    new StructType()
                        .add("family", DataTypes.StringType, false, metadata)
                        .add(
                            "given", DataTypes.createArrayType(DataTypes.StringType, false), false),
                    false),
                false,
                metadata);
    final StructType observation =
        new StructType()
            .add(
                "valueQuantity",
                new StructType()
                    .add(
                        "__canonical_value_exact",
                        new StructType()
                            .add("value", DataTypes.createDecimalType(38, 0), false, metadata)
                            .add("scale", DataTypes.IntegerType, false),
                        false),
                false);

    assertLayoutPasses("Patient", patient, true);
    assertLayoutPasses("Observation", observation, true);
  }

  // The inferred-JSON rule (T006).

  @Test
  void inferredJsonPassesEveryAcceptedType() {
    assertInferredJsonPasses(
        "Patient",
        "resourceType STRING, id STRING, active BOOLEAN, gender STRING, birthDate STRING,"
            + " _birthDate STRUCT<extension: ARRAY<STRUCT<url: STRING, valueString: STRING>>>,"
            + " multipleBirthInteger BIGINT, photo ARRAY<STRUCT<data: STRING, size: BIGINT>>,"
            + " name ARRAY<STRUCT<family: STRING, given: ARRAY<STRING>,"
            + " _given: ARRAY<STRUCT<id: STRING>>>>");
    // An integer beyond the range of bigint is inferred as a decimal of scale 0.
    assertInferredJsonPasses(
        "Patient",
        "resourceType STRING, multipleBirthInteger DECIMAL(20,0),"
            + " photo ARRAY<STRUCT<size: DECIMAL(38,0)>>");
    for (final String decimal : List.of("DOUBLE", "BIGINT", "DECIMAL(20,0)", "DECIMAL(5,2)")) {
      assertInferredJsonPasses(
          "Observation",
          "resourceType STRING, status STRING, valueQuantity STRUCT<value: "
              + decimal
              + ", unit: STRING>, component ARRAY<STRUCT<valueInteger: BIGINT>>");
    }
  }

  @Test
  void inferredJsonFailsATypeCorrectlyEncodedFhirCannotGive() {
    assertInferredJsonFails(
        "Patient",
        "resourceType STRING, multipleBirthInteger STRING",
        "Patient: multipleBirthInteger: expected integer (inferred as bigint or a decimal of scale"
            + " 0), found string");
    assertInferredJsonFails(
        "Patient",
        "resourceType STRING, name ARRAY<STRUCT<family: BIGINT>>",
        "Patient: name.family: expected string (inferred as string), found bigint");
    assertInferredJsonFails(
        "Patient",
        "resourceType STRING, multipleBirthInteger DOUBLE",
        "Patient: multipleBirthInteger: expected integer (inferred as bigint or a decimal of scale"
            + " 0), found double");
    assertInferredJsonFails(
        "Patient",
        "resourceType STRING, multipleBirthInteger DECIMAL(21,1)",
        "Patient: multipleBirthInteger: expected integer (inferred as bigint or a decimal of scale"
            + " 0), found decimal(21,1)");
    assertInferredJsonFails(
        "Observation",
        "resourceType STRING, valueQuantity STRUCT<value: STRING>",
        "Observation: valueQuantity.value: expected decimal (inferred as double, bigint or"
            + " decimal), found string");
  }

  @Test
  void inferredJsonFailsAnArrayOrAStructureInTheWrongPlace() {
    assertInferredJsonFails(
        "Patient",
        "resourceType STRING, gender ARRAY<STRING>",
        "Patient: gender: expected code, found an array of string");
    assertInferredJsonFails(
        "Patient",
        "resourceType STRING, name STRUCT<family: STRING>",
        "Patient: name: expected an array of HumanName, found a structure");
    assertInferredJsonFails(
        "Patient",
        "resourceType STRING, name ARRAY<STRUCT<given: STRING>>",
        "Patient: name.given: expected an array of string, found string");
    assertInferredJsonFails(
        "Patient",
        "resourceType STRING, gender STRUCT<text: STRING>",
        "Patient: gender: expected code (inferred as string), found a structure");
    assertInferredJsonFails(
        "Patient",
        "resourceType STRING, maritalStatus STRING",
        "Patient: maritalStatus: expected CodeableConcept, found string");
  }

  @Test
  void inferredJsonDropsFieldsTheDefinitionsDoNotDescribe() {
    final SchemaWalk walk = SchemaWalk.inferredJson(resource("Patient"));

    walk.walk(
        StructType.fromDDL(
            "resourceType STRING, nickname BIGINT, _rescued_data STRING,"
                + " contained ARRAY<STRUCT<resourceType: STRING>>,"
                + " name ARRAY<STRUCT<family: STRING, note: STRUCT<text: BIGINT>>>,"
                + " _birthDate STRUCT<id: STRING, __start: BIGINT, note: STRING>"));

    // Contained resources and annotations are dropped without a record.
    assertEquals(
        List.of("nickname", "_rescued_data", "name.note", "_birthDate.note"), walk.dropped());
  }

  @Test
  void inferredJsonDropsAFieldWhoseNameMatchesAnElementOnlyIgnoringCase() {
    final SchemaWalk walk = SchemaWalk.inferredJson(resource("Patient"));

    final StructType kept =
        walk.walk(
            StructType.fromDDL(
                "resourceType STRING, Gender BIGINT, gender STRING,"
                    + " name ARRAY<STRUCT<Family: STRING, family: STRING>>,"
                    + " _birthDate STRUCT<ID: STRING>,"
                    + " Contained ARRAY<STRUCT<resourceType: STRING>>"));

    // FHIR names are case-sensitive, so each variant is an undescribed field, and the defined name
    // beside it is kept.
    assertEquals(List.of("Gender", "name.Family", "_birthDate.ID", "Contained"), walk.dropped());
    assertEquals(
        StructType.fromDDL(
            "resourceType STRING, name ARRAY<STRUCT<family: STRING>>, gender STRING,"
                + " _birthDate STRUCT<>"),
        kept);
  }

  @Test
  void inferredJsonPassesContainedAndInlineResources() {
    assertInferredJsonPasses(
        "Patient",
        "resourceType STRING, contained ARRAY<STRUCT<resourceType: STRING>>,"
            + " _birthDate STRUCT<id: STRING, __start: BIGINT>");
    assertInferredJsonPasses(
        "Parameters",
        "resourceType STRING, parameter ARRAY<STRUCT<name: STRING,"
            + " resource: STRUCT<resourceType: STRING, id: STRING>>>");
  }

  // The inferred-XML rule (FR-005), on schemas shaped as Spark's XML inference gives them.

  @Test
  void inferredXmlPassesARepeatingElementSeenOnceAndTextInAPrimitive() {
    assertInferredXmlPasses(
        "Patient",
        "_xmlns STRING, id STRUCT<_value: STRING>, gender STRING,"
            + " birthDate STRUCT<_value: STRING, extension: STRUCT<_url: STRING,"
            + " valueString: STRUCT<_value: STRING>>>,"
            + " name STRUCT<family: STRUCT<_value: STRING>>");
  }

  @Test
  void inferredXmlFailsASingularElementSeenTwiceAndTextWhereAStructureIsExpected() {
    assertInferredXmlFails(
        "Patient",
        "gender ARRAY<STRUCT<_value: STRING>>",
        "Patient: gender: expected code, found an array of structures");
    assertInferredXmlFails(
        "Patient",
        "maritalStatus STRING",
        "Patient: maritalStatus: expected CodeableConcept, found text");
    assertInferredXmlFails(
        "Patient",
        "birthDate STRUCT<_value: STRING, extension: STRING>",
        "Patient: birthDate.extension: expected Extension, found text");
  }

  @Test
  void inferredXmlDropsElementsAndAttributesTheDefinitionsDoNotDescribe() {
    assertEquals(
        List.of("favouriteColour", "name.family.baz", "name.nickname", "name.bar", "gender.foo"),
        SchemaWalk.walkXml(
            resource("Patient"),
            StructType.fromDDL(
                "_xmlns STRING, favouriteColour STRUCT<_value: STRING>,"
                    + " name STRUCT<family: STRUCT<_value: STRING, baz: STRING>,"
                    + " nickname STRUCT<_value: STRING>, _bar: STRING>,"
                    + " gender STRUCT<_value: STRING, _foo: STRING>")));
  }

  @Test
  void inferredXmlDropsAnElementOrAttributeWhoseNameMatchesOneDefinedOnlyIgnoringCase() {
    assertEquals(
        List.of("Gender", "name.Family", "name.ID", "gender.Value", "Contained"),
        SchemaWalk.walkXml(
            resource("Patient"),
            StructType.fromDDL(
                "Gender STRUCT<_value: STRING>,"
                    + " name STRUCT<Family: STRUCT<_value: STRING>, _ID: STRING>,"
                    + " gender STRUCT<_Value: STRING, _value: STRING>,"
                    + " Contained STRUCT<Organization: STRUCT<id: STRUCT<_value: STRING>>>")));
  }

  @Test
  void inferredXmlPassesNamespaceDeclarationsAndContainedResources() {
    assertInferredXmlPasses(
        "Patient",
        "_xmlns STRING, `_xmlns:xsi` STRING, `_xsi:schemaLocation` STRING,"
            + " contained STRUCT<Patient: STRUCT<id: STRUCT<_value: STRING>>>,"
            + " name STRUCT<_id: STRING, family: STRUCT<_value: STRING, _id: STRING>>");
  }
}
