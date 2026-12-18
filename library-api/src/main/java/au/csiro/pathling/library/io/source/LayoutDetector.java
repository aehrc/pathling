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

import au.csiro.pathling.encoders.ExtensionSupport;
import au.csiro.pathling.encoders.QuantitySupport;
import au.csiro.pathling.encoders.datatypes.DecimalCustomCoder;
import au.csiro.pathling.schema.LayoutFields;
import jakarta.annotation.Nonnull;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/**
 * Classifies a resource table by its layout, from its schema alone (US7, FR-037 to FR-039, FR-066).
 *
 * <p>The layout is identified by its layout column: a root field named {@code __pof_v<n>}, where
 * {@code <n>} is the version of the layout, of boolean type (ADR-0006). A field of that name and
 * another type is not a layout column. A schema with exactly one layout column, of a version this
 * release supports, and without the previous layout's root versioned id, is the Parquet on FHIR
 * layout, whatever other fields it has. Every other schema is refused:
 *
 * <ul>
 *   <li>a schema with more than one layout column, because its layout is ambiguous;
 *   <li>a schema with a layout column and the previous layout's root versioned id, as mixing the
 *       two layouts;
 *   <li>a schema whose layout column is of a version this release does not support, as written by a
 *       newer release;
 *   <li>a schema without a layout column, as the previous layout where it carries the root
 *       versioned id, and otherwise as lacking a layout column.
 * </ul>
 *
 * <p>The previous layout's markers are collected as evidence, so that a refusal can cite them. A
 * marker is a field that only the previous layout writes, recognised by its name and type together:
 * the {@code _fid} beside every complex element, the {@code _extension} map at the root, the {@code
 * _scale} companion beside a decimal, the {@code id_versioned} companion beside the id, and the
 * {@code _value_canonicalized} and {@code _code_canonicalized} fields of a quantity. Only the
 * {@code id_versioned} beside a string {@code id} at the root, which the previous encoder writes
 * for every resource, with extensions enabled or not (decision 100), takes part in the
 * classification.
 *
 * <p>Detection reads nothing but the schema it is given, so it needs no file access beyond the
 * schema the read already obtains, and it identifies an empty table as well as a full one (FR-038).
 *
 * @author Piotr Szul
 */
public final class LayoutDetector {

  /** The largest number of markers a refusal cites before abbreviating the rest. */
  public static final int MAX_CITED_MARKERS = 5;

  @Nonnull private static final String VERSIONED_ID = "id_versioned";

  @Nonnull private static final String ID = "id";

  /** The layout column of the one version of the layout this release supports. */
  @Nonnull private static final String SUPPORTED = LayoutFields.LAYOUT_COLUMN.name();

  @Nonnull
  private static final Set<String> QUANTITY_CANONICAL_FIELDS =
      Set.of(
          QuantitySupport.VALUE_CANONICALIZED_FIELD_NAME(),
          QuantitySupport.CODE_CANONICALIZED_FIELD_NAME());

  @Nonnull private static final String PATH_SEPARATOR = ".";

  /** The remedy of re-importing data, which every refusal of stored data but one offers. */
  @Nonnull
  private static final String REIMPORT =
      "Re-import the data from its source with this release, into a new location or by "
          + "overwriting this one";

  private LayoutDetector() {}

  /**
   * Classifies a schema by its layout.
   *
   * @param schema the schema of a resource table
   * @return the layout, the previous layout's markers that were found, and the layout columns
   */
  @Nonnull
  public static LayoutDetection detect(@Nonnull final StructType schema) {
    final List<String> previous = markers(schema, "");
    final List<String> columns =
        Arrays.stream(schema.fields())
            .filter(LayoutFields::isLayoutColumn)
            .map(StructField::name)
            .toList();
    final boolean versionedId = hasRootVersionedId(schema);
    final StorageLayout layout;
    if (columns.size() > 1) {
      layout = StorageLayout.MULTIPLE_LAYOUT_COLUMNS;
    } else if (columns.isEmpty()) {
      layout = versionedId ? StorageLayout.PREVIOUS : StorageLayout.NO_LAYOUT_COLUMN;
    } else if (versionedId) {
      layout = StorageLayout.MIXED;
    } else if (SUPPORTED.equals(columns.get(0))) {
      layout = StorageLayout.PARQUET_ON_FHIR;
    } else {
      layout = StorageLayout.UNSUPPORTED_VERSION;
    }
    return new LayoutDetection(layout, previous, columns);
  }

  /**
   * Classifies the schema of a stored table and refuses it if its layout is not accepted.
   *
   * @param resourceType the resource type the table holds, for the message
   * @param schema the schema of the table
   * @return the classification, where the layout is accepted
   * @throws UnsupportedLayoutException if the schema is not in a layout this release reads
   */
  @Nonnull
  public static LayoutDetection check(
      @Nonnull final String resourceType, @Nonnull final StructType schema) {
    final LayoutDetection detection = detect(schema);
    if (!detection.isSupported()) {
      throw new UnsupportedLayoutException(
          message(resourceType, schema, detection), resourceType, detection);
    }
    return detection;
  }

  /**
   * Classifies the schema of a dataset about to be projected onto a schema set's schema, which
   * gives it the supported layout column, and refuses any layout but that one or no layout column.
   *
   * @param resourceType the resource type of the data, for the message
   * @param schema the schema of the data
   * @throws UnsupportedLayoutException if the schema is in another layout
   */
  public static void checkProjected(
      @Nonnull final String resourceType, @Nonnull final StructType schema) {
    final LayoutDetection detection = detect(schema);
    if (!detection.isSupported() && detection.getLayout() != StorageLayout.NO_LAYOUT_COLUMN) {
      throw new UnsupportedLayoutException(
          message(resourceType, schema, detection), resourceType, detection);
    }
  }

  /**
   * Classifies the schema of data a sink is about to write and refuses it if its layout is not
   * accepted, so that every table Pathling writes identifies its layout (FR-067).
   *
   * @param resourceType the resource type of the data, for the message
   * @param schema the schema of the data
   * @throws UnsupportedLayoutException if the schema is not in a layout this release writes
   */
  public static void checkBatch(
      @Nonnull final String resourceType, @Nonnull final StructType schema) {
    final LayoutDetection detection = detect(schema);
    if (!detection.isSupported()) {
      throw new UnsupportedLayoutException(
          "The "
              + resourceType
              + " data to be written "
              + finding(schema, detection)
              + " "
              + batchRemedy(detection),
          resourceType,
          detection);
    }
  }

  /**
   * Builds the message refusing a stored table, naming the resource type, what was found and the
   * remedy.
   *
   * <p>The remedy is a re-import from source, into a new location or by overwriting the existing
   * one. A table without a layout column, as pre-release builds wrote, has no other remedy yet: a
   * migration of such tables is to come. Data in the previous layout cannot be converted in place,
   * because any rewrite of its fixed-precision decimals would be lossy where a re-import is not, so
   * where there is no source the legacy export converts it to NDJSON for re-import. An overwrite is
   * not refused, since it leaves one layout behind (decision 105).
   *
   * <p>Where the data mixes the two layouts, a re-import cannot append to or merge into the data,
   * which is refused too (decision 99), so it goes to a new location or overwrites. The message
   * also covers a directory of files, whose files of the earlier layout can be removed instead, so
   * that it serves every source and sink without being told where the data lives.
   *
   * @param resourceType the resource type the table holds
   * @param schema the schema of the table
   * @param detection the classification of its schema
   * @return the message
   */
  @Nonnull
  static String message(
      @Nonnull final String resourceType,
      @Nonnull final StructType schema,
      @Nonnull final LayoutDetection detection) {
    final String remedy =
        switch (detection.getLayout()) {
          case PREVIOUS ->
              REIMPORT
                  + ". Where there is no source, the legacy export, the "
                  + "au.csiro.pathling:legacy-export artifact, converts the data to NDJSON for "
                  + "re-import. Data in the earlier layout cannot be converted in place.";
          case NO_LAYOUT_COLUMN ->
              REIMPORT
                  + ". A migration for tables written by pre-release builds of this release, which"
                  + " have no layout column, is to come.";
          case UNSUPPORTED_VERSION -> "Read it with a release that supports that version.";
          case MULTIPLE_LAYOUT_COLUMNS -> REIMPORT + ".";
          case MIXED ->
              REIMPORT
                  + ", because appending to or merging into this data is refused, and data in the "
                  + "earlier layout cannot be converted in place. Where the data is a directory of "
                  + "files, the directory holds files of the earlier layout: remove them, or "
                  + "re-import their data from its source.";
          case PARQUET_ON_FHIR -> throw new IllegalArgumentException("The layout is accepted.");
        };
    return "The " + resourceType + " data " + finding(schema, detection) + " " + remedy;
  }

  /**
   * Describes what a refused schema was found to be, following the subject of the sentence. A
   * schema without a layout column whose root field is named as the supported one has that field
   * named with its type, which is not boolean.
   */
  @Nonnull
  private static String finding(
      @Nonnull final StructType schema, @Nonnull final LayoutDetection detection) {
    final List<String> columns = detection.getLayoutColumns();
    return switch (detection.getLayout()) {
      case PREVIOUS ->
          "is stored in the layout written by earlier releases of Pathling, not the Parquet on FHIR"
              + " layout this release expects. Fields identifying the earlier layout: "
              + cite(detection.getPreviousLayoutMarkers())
              + ".";
      case NO_LAYOUT_COLUMN ->
          Arrays.stream(schema.fields())
              .filter(field -> SUPPORTED.equals(field.name()))
              .findFirst()
              .map(
                  field ->
                      "has no layout column: it carries "
                          + SUPPORTED
                          + " of type "
                          + field.dataType().simpleString()
                          + ", but "
                          + SUPPORTED
                          + ", the root column that identifies the Parquet on FHIR layout this "
                          + "release expects, must be a boolean.")
              .orElse(
                  "has no layout column: it does not carry "
                      + SUPPORTED
                      + ", the root column that identifies the Parquet on FHIR layout this "
                      + "release expects.");
      case UNSUPPORTED_VERSION ->
          "carries the layout column "
              + columns.get(0)
              + ", which identifies version "
              + columns.get(0).substring(LayoutFields.LAYOUT_COLUMN_PREFIX.length())
              + " of the Parquet on FHIR layout, written by a newer release. This release supports "
              + "version "
              + SUPPORTED.substring(LayoutFields.LAYOUT_COLUMN_PREFIX.length())
              + " ("
              + SUPPORTED
              + ") only.";
      case MULTIPLE_LAYOUT_COLUMNS ->
          "carries more than one layout column ("
              + String.join(", ", columns)
              + "), so its layout cannot be identified.";
      case MIXED ->
          "carries the layout column "
              + columns.get(0)
              + " and also "
              + VERSIONED_ID
              + ", which identifies the layout written by earlier releases of Pathling, so it "
              + "mixes the two layouts, as appending new data to earlier data does. Fields "
              + "identifying the earlier layout: "
              + cite(detection.getPreviousLayoutMarkers())
              + ".";
      case PARQUET_ON_FHIR -> throw new IllegalArgumentException("The layout is accepted.");
    };
  }

  /** Describes what data a sink writes, for the refusal of data that it does not. */
  @Nonnull
  private static String batchRemedy(@Nonnull final LayoutDetection detection) {
    return detection.getLayout() == StorageLayout.NO_LAYOUT_COLUMN
        ? "Pathling writes only data that identifies its layout: keep "
            + SUPPORTED
            + " when selecting columns from data that Pathling encoded or read, or add it as a "
            + "null boolean column."
        : "Pathling writes only data that carries exactly one layout column, "
            + SUPPORTED
            + ", and no field of the layout written by earlier releases.";
  }

  @Nonnull
  private static String cite(@Nonnull final List<String> markers) {
    final String cited = String.join(", ", markers.stream().limit(MAX_CITED_MARKERS).toList());
    return markers.size() > MAX_CITED_MARKERS
        ? cited + " and " + (markers.size() - MAX_CITED_MARKERS) + " more"
        : cited;
  }

  /**
   * Finds the fields of a structure, and of every structure nested within it, that are markers of
   * the previous layout, in schema order and depth first.
   */
  @Nonnull
  private static List<String> markers(
      @Nonnull final StructType struct, @Nonnull final String prefix) {
    final boolean root = prefix.isEmpty();
    return Arrays.stream(struct.fields())
        .flatMap(
            field -> {
              final String path = prefix + field.name();
              final Stream<String> own =
                  isPreviousLayoutMarker(field, struct) && (root || !isRootOnly(field))
                      ? Stream.of(path)
                      : Stream.empty();
              return Stream.concat(own, nested(field.dataType(), path + PATH_SEPARATOR).stream());
            })
        .toList();
  }

  /** Descends through arrays and map values to the structures they hold. */
  @Nonnull
  private static List<String> nested(@Nonnull final DataType type, @Nonnull final String prefix) {
    return switch (type) {
      case final StructType struct -> markers(struct, prefix);
      case final ArrayType array -> nested(array.elementType(), prefix);
      case final MapType map -> nested(map.valueType(), prefix);
      default -> List.of();
    };
  }

  /** The markers that are only markers at the root of a table. */
  private static boolean isRootOnly(@Nonnull final StructField field) {
    return ExtensionSupport.EXTENSIONS_FIELD_NAME().equals(field.name());
  }

  private static boolean isPreviousLayoutMarker(
      @Nonnull final StructField field, @Nonnull final StructType parent) {
    final String name = field.name();
    final DataType type = field.dataType();
    final boolean fid =
        ExtensionSupport.FID_FIELD_NAME().equals(name) && DataTypes.IntegerType.equals(type);
    final boolean extensionTable =
        ExtensionSupport.EXTENSIONS_FIELD_NAME().equals(name) && type instanceof MapType;
    return fid
        || extensionTable
        || QUANTITY_CANONICAL_FIELDS.contains(name)
        || isVersionedId(field, parent)
        || isScaleCompanion(field, parent);
  }

  /** Whether the root of a schema carries the versioned id, the decisive previous-layout marker. */
  private static boolean hasRootVersionedId(@Nonnull final StructType schema) {
    return Arrays.stream(schema.fields()).anyMatch(field -> isVersionedId(field, schema));
  }

  /** The versioned id is a string beside a string id. */
  private static boolean isVersionedId(
      @Nonnull final StructField field, @Nonnull final StructType parent) {
    return VERSIONED_ID.equals(field.name())
        && DataTypes.StringType.equals(field.dataType())
        && sibling(parent, ID)
            .map(StructField::dataType)
            .filter(DataTypes.StringType::equals)
            .isPresent();
  }

  /** A scale companion holds integers and sits beside a field of the same stem holding decimals. */
  private static boolean isScaleCompanion(
      @Nonnull final StructField field, @Nonnull final StructType parent) {
    final String name = field.name();
    final String suffix = DecimalCustomCoder.SCALE_SUFFIX();
    return name.endsWith(suffix)
        && name.length() > suffix.length()
        && holds(field.dataType(), DataTypes.IntegerType)
        && sibling(parent, name.substring(0, name.length() - suffix.length()))
            .map(StructField::dataType)
            .filter(LayoutDetector::holdsDecimals)
            .isPresent();
  }

  @Nonnull
  private static Optional<StructField> sibling(
      @Nonnull final StructType parent, @Nonnull final String name) {
    return Arrays.stream(parent.fields())
        .filter(candidate -> candidate.name().equals(name))
        .findFirst();
  }

  private static boolean holds(@Nonnull final DataType type, @Nonnull final DataType leaf) {
    return type instanceof final ArrayType array
        ? holds(array.elementType(), leaf)
        : leaf.equals(type);
  }

  private static boolean holdsDecimals(@Nonnull final DataType type) {
    return type instanceof final ArrayType array
        ? holdsDecimals(array.elementType())
        : type instanceof DecimalType;
  }
}
