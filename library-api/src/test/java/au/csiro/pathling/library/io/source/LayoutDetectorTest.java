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

package au.csiro.pathling.library.io.source;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.definition.fhir.FhirDefinitionContext;
import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.io.FhirReader;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.TestHelpers;
import au.csiro.pathling.schema.LayoutFields;
import jakarta.annotation.Nonnull;
import java.util.List;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Tests the layout detector on schemas alone (US7, FR-037 to FR-039, FR-066).
 *
 * <p>The full schemas come from the two real writers, the previous encoder and the Parquet on FHIR
 * transform, so that a marker the detector relies on cannot drift away from what is actually
 * stored. The sparse, mixed and nested cases are built by hand, because no writer produces them on
 * request.
 *
 * <p>Reading through a source and writing through a sink are the wiring step's tests, not these.
 *
 * @author Piotr Szul
 */
class LayoutDetectorTest {

  /** The refusal of the Patient data without a layout column. */
  private static final String NO_LAYOUT_COLUMN_MESSAGE =
      "The Patient data has no layout column: it does not carry __pof_v1, the root column that"
          + " identifies the Parquet on FHIR layout this release expects. Re-import the data from"
          + " its source with this release, into a new location or by overwriting this one, or read"
          + " it with layout detection disabled, recompute its annotations, add __pof_v1 as a null"
          + " boolean column and overwrite a new location with the result, or this one where it is"
          + " a Delta table at a path, as described at "
          + "https://pathling.csiro.au/docs/libraries/io/schema"
          + "#upgrading-a-table-without-a-layout-column.";

  private static SparkSession spark;
  private static PathlingContext context;

  /** Set up Spark and the Pathling context, which the new-layout transform needs. */
  @BeforeAll
  static void setUp() {
    spark = TestHelpers.spark();
    context = PathlingContext.create(spark);
  }

  /** Stop Spark. */
  @AfterAll
  static void tearDown() {
    spark.stop();
  }

  // The layout column.

  /**
   * A full schema written by ingest is the Parquet on FHIR layout, on its layout column, and
   * carries no previous-layout marker. It includes a decimal and a quantity, which are where the
   * previous layout's companions lived, so that a false positive there would show.
   */
  @Test
  void ingestedSchemaIsTheParquetOnFhirLayout() {
    final StructType observation =
        newLayout(
            "Observation",
            """
            {"resourceType":"Observation","id":"o1","status":"final",
             "code":{"coding":[{"system":"http://loinc.org","code":"1234-5"}]},
             "valueQuantity":{"value":1.50,"unit":"mg","system":"http://unitsofmeasure.org",
                              "code":"mg"},
             "extension":[{"url":"http://example.org/e","valueDecimal":2.5}]}\
            """);
    final StructType patient =
        newLayout(
            "Patient",
            """
            {"resourceType":"Patient","id":"p1","gender":"male",
             "name":[{"family":"Alpha","given":["Beta"]}],
             "contact":[{"name":{"family":"Gamma"}}]}\
            """);

    for (final StructType schema : List.of(observation, patient)) {
      final LayoutDetection detection = LayoutDetector.detect(schema);
      assertEquals(StorageLayout.PARQUET_ON_FHIR, detection.getLayout(), schema::treeString);
      assertTrue(detection.isSupported());
      assertEquals(List.of(), detection.getPreviousLayoutMarkers());
      assertEquals(List.of("__pof_v1"), detection.getLayoutColumns());
    }
  }

  /**
   * A schema with the layout column is the Parquet on FHIR layout whatever other fields it has:
   * none at all, as an empty table may have, or fields that are no marker of either layout.
   */
  @Test
  void layoutColumnAloneIdentifiesTheLayout() {
    final StructType onlyTheColumn = marked();
    final StructType unmarkedFields = marked(string("id"), string("gender"));
    final StructType columnFirst =
        struct(field("__pof_v1", DataTypes.BooleanType), string("id"), string("gender"));

    for (final StructType schema : List.of(onlyTheColumn, unmarkedFields, columnFirst)) {
      final LayoutDetection detection = LayoutDetector.detect(schema);
      assertEquals(StorageLayout.PARQUET_ON_FHIR, detection.getLayout(), schema::treeString);
      assertDoesNotThrow(() -> LayoutDetector.check("Patient", schema));
    }
  }

  /**
   * A schema without a layout column is refused, even where it carries fields only the Parquet on
   * FHIR layout writes, because those no longer classify anything (FR-066).
   */
  @Test
  void schemaWithoutALayoutColumnIsRefused() {
    final StructType plain = struct(string("id"), string("gender"));
    final StructType withNewLayoutFields =
        struct(
            string("resourceType"),
            string("id"),
            field("_id", struct(string("id"))),
            field("__value_numeric", new DecimalType(38, 8)));

    for (final StructType schema : List.of(plain, withNewLayoutFields, new StructType())) {
      final LayoutDetection detection = LayoutDetector.detect(schema);
      assertEquals(StorageLayout.NO_LAYOUT_COLUMN, detection.getLayout(), schema::treeString);
      assertFalse(detection.isSupported());
      assertEquals(List.of(), detection.getLayoutColumns());
    }
  }

  /** A field named as a layout column but not of boolean type is not a layout column. */
  @Test
  void layoutColumnMustBeBoolean() {
    for (final DataType type :
        List.of(DataTypes.StringType, DataTypes.IntegerType, DataTypes.NullType)) {
      final StructType schema = struct(string("id"), field("__pof_v1", type));

      final LayoutDetection detection = LayoutDetector.detect(schema);

      assertEquals(StorageLayout.NO_LAYOUT_COLUMN, detection.getLayout(), type::simpleString);
      assertEquals(List.of(), detection.getLayoutColumns());
    }
  }

  /** A name that is not {@code __pof_v} and a positive integer does not name a layout column. */
  @Test
  void layoutColumnNameHasAPositiveVersion() {
    for (final String name : List.of("__pof_v0", "__pof_v01", "__pof_v", "__pof_vx", "pof_v1")) {
      final StructType schema = struct(string("id"), bool(name));

      assertEquals(StorageLayout.NO_LAYOUT_COLUMN, LayoutDetector.detect(schema).getLayout(), name);
    }
  }

  /** A layout column of a version this release does not support is refused, whatever its digits. */
  @Test
  void higherVersionIsUnsupported() {
    for (final String name : List.of("__pof_v2", "__pof_v10")) {
      final LayoutDetection detection = LayoutDetector.detect(struct(string("id"), bool(name)));

      assertEquals(StorageLayout.UNSUPPORTED_VERSION, detection.getLayout(), name);
      assertFalse(detection.isSupported());
      assertEquals(List.of(name), detection.getLayoutColumns());
    }
  }

  /** A schema with more than one layout column is refused, even if one of them is supported. */
  @Test
  void moreThanOneLayoutColumnIsRefused() {
    final LayoutDetection detection = LayoutDetector.detect(marked(string("id"), bool("__pof_v2")));

    assertEquals(StorageLayout.MULTIPLE_LAYOUT_COLUMNS, detection.getLayout());
    assertEquals(List.of("__pof_v2", "__pof_v1"), detection.getLayoutColumns());
  }

  /**
   * A layout column together with the previous layout's root versioned id is refused as mixed, as
   * an append of marked data beside a previous-layout table produces.
   */
  @Test
  void layoutColumnWithTheVersionedIdIsMixed() {
    final StructType mixed = previousLayout("Patient", true).add(LayoutFields.LAYOUT_COLUMN);

    final LayoutDetection detection = LayoutDetector.detect(mixed);

    assertEquals(StorageLayout.MIXED, detection.getLayout());
    assertFalse(detection.isSupported());
    assertTrue(detection.getPreviousLayoutMarkers().contains("id_versioned"));
    assertTrue(detection.getPreviousLayoutMarkers().contains("_fid"));
    assertEquals(List.of("__pof_v1"), detection.getLayoutColumns());
  }

  /**
   * A marked schema carrying a nested {@code _fid}, without the root versioned id, is the Parquet
   * on FHIR layout, with the field still cited as evidence (decision 100).
   */
  @Test
  void markedSchemaWithANestedPreviousLayoutFieldIsAccepted() {
    final StructType schema =
        marked(string("id"), field("name", array(struct(string("family"), integer("_fid")))));

    final LayoutDetection detection = LayoutDetector.detect(schema);

    assertEquals(StorageLayout.PARQUET_ON_FHIR, detection.getLayout());
    assertEquals(List.of("name._fid"), detection.getPreviousLayoutMarkers());
    assertDoesNotThrow(() -> LayoutDetector.check("Patient", schema));
  }

  // The previous layout, which has no layout column.

  /** A full previous-layout schema is classified as the previous layout, citing its markers. */
  @Test
  void fullPreviousLayoutSchemaIsThePreviousLayout() {
    final StructType schema = previousLayout("Observation", true);

    final LayoutDetection detection = LayoutDetector.detect(schema);

    assertEquals(StorageLayout.PREVIOUS, detection.getLayout());
    assertFalse(detection.isSupported());
    final List<String> markers = detection.getPreviousLayoutMarkers();
    assertTrue(markers.contains("_fid"), markers::toString);
    assertTrue(markers.contains("_extension"), markers::toString);
    assertTrue(markers.contains("id_versioned"), markers::toString);
    assertTrue(markers.contains("valueQuantity._fid"), markers::toString);
    assertTrue(markers.contains("valueQuantity.value_scale"), markers::toString);
    assertTrue(markers.contains("valueQuantity._value_canonicalized"), markers::toString);
    assertTrue(markers.contains("valueQuantity._code_canonicalized"), markers::toString);
    assertEquals(List.of(), detection.getLayoutColumns());
  }

  /**
   * A previous-layout schema encoded with extensions disabled carries neither {@code _fid} nor
   * {@code _extension}, and a resource without decimals or quantities carries neither of their
   * companions, so the versioned id is all that is left to identify it. It must still be enough.
   */
  @Test
  void previousLayoutWithoutExtensionsIsIdentifiedByTheVersionedId() {
    final StructType schema = previousLayout("Patient", false);

    final LayoutDetection detection = LayoutDetector.detect(schema);

    assertEquals(StorageLayout.PREVIOUS, detection.getLayout());
    assertEquals(List.of("id_versioned"), detection.getPreviousLayoutMarkers());
  }

  /** A sparse previous-layout schema is still the previous layout, on its root versioned id. */
  @Test
  void sparsePreviousLayoutSchemaIsThePreviousLayout() {
    final StructType versionedId = struct(string("id"), string("id_versioned"), string("gender"));

    final LayoutDetection detection = LayoutDetector.detect(versionedId);

    assertEquals(StorageLayout.PREVIOUS, detection.getLayout());
    assertEquals(List.of("id_versioned"), detection.getPreviousLayoutMarkers());
  }

  /**
   * Previous-layout evidence without the root versioned id does not classify a schema as the
   * previous layout (decision 100): it is cited, and the schema, which has no layout column, is
   * refused for that.
   */
  @Test
  void previousLayoutEvidenceWithoutTheVersionedIdIsNotDecisive() {
    final StructType nestedFid =
        struct(string("id"), field("name", array(struct(string("family"), integer("_fid")))));
    final StructType scale =
        struct(string("id"), field("value", new DecimalType(32, 6)), integer("value_scale"));
    final StructType nestedVersionedId =
        struct(
            string("id"), field("contained", array(struct(string("id"), string("id_versioned")))));

    for (final StructType schema : List.of(nestedFid, scale, nestedVersionedId)) {
      assertEquals(
          StorageLayout.NO_LAYOUT_COLUMN,
          LayoutDetector.detect(schema).getLayout(),
          schema::treeString);
    }
    assertEquals(List.of("name._fid"), previousMarkers(nestedFid));
    assertEquals(List.of("value_scale"), previousMarkers(scale));
    assertEquals(List.of("contained.id_versioned"), previousMarkers(nestedVersionedId));
  }

  /**
   * Fields that resemble a previous-layout marker without being one are not taken as one.
   * New-layout metadata groups and annotations begin with an underscore too, and a decimal can
   * appear without a scale companion, so neither a leading underscore nor a decimal type is
   * evidence on its own.
   */
  @Test
  void lookalikesAreNotPreviousLayoutMarkers() {
    final StructType schema =
        marked(
            string("resourceType"),
            string("id"),
            field("_id", struct(string("id"))),
            field("value", new DecimalType(32, 6)),
            string("count_scale"),
            string("_fid_note"),
            field("__value_numeric", new DecimalType(38, 18)),
            field(
                "name",
                array(
                    struct(
                        array(DataTypes.StringType, "given"),
                        field("_given", array(struct(string("id"))))))));

    final LayoutDetection detection = LayoutDetector.detect(schema);

    assertEquals(List.of(), detection.getPreviousLayoutMarkers());
    assertEquals(StorageLayout.PARQUET_ON_FHIR, detection.getLayout());
  }

  /** A field of a marker's name but not its type is not a marker. */
  @Test
  void markersMustHaveTheirTypeAsWellAsTheirName() {
    final StructType schema =
        struct(
            string("id"),
            string("_fid"),
            string("_extension"),
            integer("id_versioned"),
            string("value"),
            integer("value_scale"));

    assertEquals(List.of(), previousMarkers(schema));
  }

  // T040: the nested walk.

  /** Detection reaches markers in structures, arrays of structures and deeper nestings. */
  @Test
  void detectionWalksNestedStructuresAndArrays() {
    final StructType quantity =
        struct(
            field("value", new DecimalType(32, 6)),
            integer("value_scale"),
            field("_value_canonicalized", struct(string("value"))),
            string("_code_canonicalized"));
    final StructType schema =
        struct(
            string("id"),
            field("meta", struct(string("versionId"), integer("_fid"))),
            field(
                "contact", array(struct(field("name", struct(string("family"), integer("_fid")))))),
            field("component", array(struct(field("valueQuantity", quantity)))),
            field("grid", DataTypes.createArrayType(array(struct(integer("_fid"))))),
            field(
                "repeating",
                struct(
                    field("values", array(new DecimalType(32, 6))),
                    array(DataTypes.IntegerType, "values_scale"))));

    assertEquals(
        List.of(
            "meta._fid",
            "contact.name._fid",
            "component.valueQuantity.value_scale",
            "component.valueQuantity._value_canonicalized",
            "component.valueQuantity._code_canonicalized",
            "grid._fid",
            "repeating.values_scale"),
        previousMarkers(schema));
  }

  /** Detection reaches into the values of a map, which is where the extension table keeps them. */
  @Test
  void detectionWalksMapValues() {
    final StructType schema =
        struct(
            string("id"),
            field(
                "lookup",
                DataTypes.createMapType(
                    DataTypes.StringType, array(struct(string("url"), integer("_fid"))))));

    assertEquals(List.of("lookup._fid"), previousMarkers(schema));
  }

  // The actionable messages.

  /**
   * A schema without a layout column is refused with a message naming the resource type and {@code
   * __pof_v1}, both remedies, and the recipe for the second.
   */
  @Test
  void missingLayoutColumnIsRefusedWithBothRemedies() {
    final StructType schema = struct(string("id"));
    final UnsupportedLayoutException error =
        assertThrows(
            UnsupportedLayoutException.class, () -> LayoutDetector.check("Patient", schema));

    assertEquals(NO_LAYOUT_COLUMN_MESSAGE, error.getMessage());
    assertEquals("Patient", error.getResourceType());
    assertSame(StorageLayout.NO_LAYOUT_COLUMN, error.getDetection().getLayout());
  }

  /** An unsupported version is refused naming the version found and the version supported. */
  @Test
  void unsupportedVersionIsRefusedNamingBothVersions() {
    final StructType schema = struct(string("id"), bool("__pof_v10"));
    final UnsupportedLayoutException error =
        assertThrows(
            UnsupportedLayoutException.class, () -> LayoutDetector.check("Patient", schema));

    assertEquals(
        "The Patient data carries the layout column __pof_v10, which identifies version 10 of the "
            + "Parquet on FHIR layout, written by a newer release. This release supports version 1 "
            + "(__pof_v1) only. Read it with a release that supports that version.",
        error.getMessage());
  }

  /** More than one layout column is refused naming each of them. */
  @Test
  void moreThanOneLayoutColumnIsRefusedNamingThem() {
    final StructType schema = marked(bool("__pof_v2"));
    final UnsupportedLayoutException error =
        assertThrows(
            UnsupportedLayoutException.class, () -> LayoutDetector.check("Patient", schema));

    assertEquals(
        "The Patient data carries more than one layout column (__pof_v2, __pof_v1), so its "
            + "layout cannot be identified. Re-import the data from its source with this release, "
            + "into a new location or by overwriting this one.",
        error.getMessage());
  }

  /** A mixed schema's message says the data mixes both layouts, citing the earlier layout. */
  @Test
  void mixedLayoutIsRefusedWithAMessageCitingTheEarlierLayout() {
    final StructType schema = marked(string("id"), string("id_versioned"));
    final UnsupportedLayoutException error =
        assertThrows(
            UnsupportedLayoutException.class, () -> LayoutDetector.check("Condition", schema));

    assertEquals(
        "The Condition data carries the layout column __pof_v1 and also id_versioned, which "
            + "identifies the layout written by earlier releases of Pathling, so it mixes the two "
            + "layouts, as appending new data to earlier data does. Fields identifying the earlier "
            + "layout: id_versioned. Re-import the data from its source with this release, into a "
            + "new location or by overwriting this one, because appending to or merging into this "
            + "data is refused, and data in the earlier layout cannot be converted in place. Where "
            + "the data is a directory of files, the directory holds files of the earlier layout: "
            + "remove them, or re-import their data from its source.",
        error.getMessage());
  }

  /**
   * A previous-layout schema is refused with a message naming the resource type, the detected
   * layout, the expected layout, the evidence and the remedies: a re-import from source, or the
   * legacy export where there is no source.
   */
  @Test
  void previousLayoutIsRefusedWithAnActionableMessage() {
    final StructType schema =
        struct(
            string("id"),
            string("id_versioned"),
            field("name", array(struct(string("family"), integer("_fid")))));

    final UnsupportedLayoutException error =
        assertThrows(
            UnsupportedLayoutException.class, () -> LayoutDetector.check("Patient", schema));

    assertEquals(
        "The Patient data is stored in the layout written by earlier releases of Pathling, "
            + "not the Parquet on FHIR layout this release expects. "
            + "Fields identifying the earlier layout: id_versioned, name._fid. "
            + "Re-import the data from its source with this release, into a new location or "
            + "by overwriting this one. Where there is no source, the legacy export, the "
            + "au.csiro.pathling:legacy-export artifact, converts the data to NDJSON for "
            + "re-import. Data in the earlier layout cannot be converted in place.",
        error.getMessage());
    assertEquals("Patient", error.getResourceType());
    assertSame(StorageLayout.PREVIOUS, error.getDetection().getLayout());
  }

  /** A long list of evidence is cut short, so that the message stays readable. */
  @Test
  void longEvidenceIsAbbreviated() {
    final StructType schema = previousLayout("Patient", true);
    final List<String> markers = LayoutDetector.detect(schema).getPreviousLayoutMarkers();
    assertTrue(markers.size() > LayoutDetector.MAX_CITED_MARKERS, markers::toString);

    final UnsupportedLayoutException error =
        assertThrows(
            UnsupportedLayoutException.class, () -> LayoutDetector.check("Patient", schema));

    final String cited =
        String.join(", ", markers.subList(0, LayoutDetector.MAX_CITED_MARKERS))
            + " and "
            + (markers.size() - LayoutDetector.MAX_CITED_MARKERS)
            + " more";
    assertTrue(
        error.getMessage().contains("Fields identifying the earlier layout: " + cited + ". "),
        error.getMessage());
  }

  /**
   * Data to be written without a layout column is refused with a message that says how to keep the
   * column, rather than how to upgrade a stored table.
   */
  @Test
  void unmarkedBatchIsRefusedSayingHowToKeepTheColumn() {
    final StructType schema = struct(string("id"), string("gender"));
    final UnsupportedLayoutException error =
        assertThrows(
            UnsupportedLayoutException.class, () -> LayoutDetector.checkBatch("Patient", schema));

    assertEquals(
        "The Patient data to be written has no layout column: it does not carry __pof_v1, the "
            + "root column that identifies the Parquet on FHIR layout this release expects. "
            + "Pathling writes only data that identifies its layout: keep __pof_v1 when selecting "
            + "columns from data that Pathling encoded or read, or add it as a null boolean "
            + "column.",
        error.getMessage());
    assertSame(StorageLayout.NO_LAYOUT_COLUMN, error.getDetection().getLayout());
  }

  /** Data to be written is refused for every outcome a read refuses, and accepted when marked. */
  @Test
  void batchCheckRefusesWhatTheReadRefuses() {
    for (final StructType schema :
        List.of(
            struct(string("id"), bool("__pof_v2")),
            marked(bool("__pof_v2")),
            marked(string("id"), string("id_versioned")),
            struct(string("id"), string("id_versioned")))) {
      final UnsupportedLayoutException error =
          assertThrows(
              UnsupportedLayoutException.class,
              () -> LayoutDetector.checkBatch("Patient", schema),
              schema::treeString);
      assertTrue(
          error
              .getMessage()
              .endsWith(
                  "Pathling writes only data that carries exactly one layout column, __pof_v1, "
                      + "and no field of the layout written by earlier releases."),
          error.getMessage());
    }
    assertDoesNotThrow(() -> LayoutDetector.checkBatch("Patient", marked(string("id"))));
  }

  // Helpers.

  @Nonnull
  private static List<String> previousMarkers(@Nonnull final StructType schema) {
    return LayoutDetector.detect(schema).getPreviousLayoutMarkers();
  }

  @Nonnull
  private static StructType previousLayout(
      @Nonnull final String resourceType, final boolean extensions) {
    return FhirEncoders.forR4()
        .withExtensionsEnabled(extensions)
        .getOrCreate()
        .of(resourceType)
        .schema();
  }

  @Nonnull
  private static StructType newLayout(
      @Nonnull final String resourceType, @Nonnull final String json) {
    return FhirReader.of(spark, FhirDefinitionContext.of(context.getFhirContext()))
        .json()
        .read(resourceType, spark.createDataset(List.of(json), Encoders.STRING()))
        .schema();
  }

  @Nonnull
  private static StructType marked(@Nonnull final StructField... fields) {
    return struct(fields).add(LayoutFields.LAYOUT_COLUMN);
  }

  @Nonnull
  private static StructField bool(@Nonnull final String name) {
    return field(name, DataTypes.BooleanType);
  }

  @Nonnull
  private static StructType struct(@Nonnull final StructField... fields) {
    return new StructType(fields);
  }

  @Nonnull
  private static StructField field(@Nonnull final String name, @Nonnull final DataType type) {
    return StructField.apply(name, type, true, Metadata.empty());
  }

  @Nonnull
  private static StructField string(@Nonnull final String name) {
    return field(name, DataTypes.StringType);
  }

  @Nonnull
  private static StructField integer(@Nonnull final String name) {
    return field(name, DataTypes.IntegerType);
  }

  @Nonnull
  private static StructField array(
      @Nonnull final DataType elementType, @Nonnull final String name) {
    return field(name, DataTypes.createArrayType(elementType));
  }

  @Nonnull
  private static ArrayType array(@Nonnull final DataType elementType) {
    return DataTypes.createArrayType(elementType);
  }
}
