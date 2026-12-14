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

import static au.csiro.pathling.utilities.SparkTypes.elementTypeOf;

import au.csiro.pathling.definition.ElementDefinition;
import au.csiro.pathling.definition.ResourceDefinition;
import au.csiro.pathling.schema.DefinitionCanonicalStructure;
import au.csiro.pathling.schema.LayoutEntry;
import au.csiro.pathling.schema.LayoutFields;
import au.csiro.pathling.schema.MetadataGroupStructure;
import au.csiro.pathling.schema.annotation.AnnotationRegistry;
import au.csiro.pathling.utilities.CanonicalStructure;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;

/**
 * One walk of a schema over the canonical structure the definitions derive for a resource type,
 * which serves both {@link SchemaCanonicalisation} and {@link SchemaCheck}: canonicalisation orders
 * the fields and drops those the definitions do not describe, and the check checks each field, so
 * that both raise the same messages. The walk reads the schema alone, so no job is run.
 *
 * <p>A walk is made for one rule, which decides the type a primitive must have, whether a field the
 * definitions do not describe fails or is dropped, and whether annotations are checked. The layout
 * rule fails such a field (FR-006, FR-007). An inferred rule drops it and records its path, so that
 * the check can warn of it, a name that matches a defined one only when case is ignored included,
 * as FHIR names are case-sensitive (FR-006, R40). Canonicalisation drops it without a record. Every
 * rule requires an array exactly where the definitions give one, a structure where they give a
 * complex type, and a metadata group of the shape FHIR gives it. A failure names the resource type,
 * the path, what was expected and what was found.
 *
 * <p>Schemas Spark's XML reader infers have a shape of their own, so they are walked separately,
 * for structure only, by {@link #walkXml}.
 */
final class SchemaWalk {

  /** What a field the definitions do not describe is expected to be, which is absent. */
  @Nonnull private static final String NO_FIELD = "no field (not described by the definitions)";

  /** The types Spark's JSON inference gives a correctly encoded decimal. */
  @Nonnull private static final String INFERRED_DECIMAL = "double, bigint or decimal";

  /**
   * The types Spark's JSON inference gives a correctly encoded integer: {@code bigint}, or beyond
   * the range of {@code bigint}, a decimal type with no fractional digits.
   */
  @Nonnull private static final String INFERRED_INTEGER = "bigint or a decimal of scale 0";

  @Nonnull private static final String AN_ARRAY_OF = "an array of ";

  @Nonnull private static final String EXTENSION_TYPE = FHIRDefinedType.EXTENSION.toCode();

  /**
   * The name of a default namespace declaration, which Spark's XML reader reads as an attribute, as
   * it does a prefixed declaration such as {@code xmlns:xsi}.
   */
  @Nonnull private static final String XMLNS = "xmlns";

  @Nonnull private final ResourceDefinition resource;

  /** Whether primitives follow the inferred-JSON rule rather than the layout rule. */
  private final boolean inferredJson;

  /** Whether a field the definitions do not describe fails, rather than being dropped. */
  private final boolean failUndescribed;

  /** Whether a known annotation of the wrong type fails. */
  private final boolean checkAnnotations;

  /**
   * Whether a known annotation may also have a type an earlier build stored it at, which holds only
   * for a schema without a layout column, since every build that writes the column stores each
   * annotation at its type (DEV-11).
   */
  private final boolean earlierTypesAccepted;

  @Nonnull private final AnnotationRegistry annotations = AnnotationRegistry.builtIn();

  /**
   * The paths of the fields an inferred walk dropped because the definitions do not describe them,
   * in the order they were found.
   */
  @Nonnull private final List<String> dropped = new ArrayList<>();

  private SchemaWalk(
      @Nonnull final ResourceDefinition resource,
      final boolean inferredJson,
      final boolean failUndescribed,
      final boolean checkAnnotations,
      final boolean earlierTypesAccepted) {
    this.resource = resource;
    this.inferredJson = inferredJson;
    this.failUndescribed = failUndescribed;
    this.checkAnnotations = checkAnnotations;
    this.earlierTypesAccepted = earlierTypesAccepted;
  }

  /**
   * Returns the walk that canonicalises a schema in this layout: primitives by the layout rule,
   * fields the definitions do not describe dropped, and annotations kept in their places unchecked
   * (#2881's FR-027).
   *
   * @param resource the resource type the schema describes
   * @return the walk
   */
  @Nonnull
  static SchemaWalk canonicalising(@Nonnull final ResourceDefinition resource) {
    return new SchemaWalk(resource, false, false, false, false);
  }

  /**
   * Returns the walk of the layout rule, for stored and defined schemas (FR-007). A field the
   * definitions do not describe fails, unless its name starts with {@code __}.
   *
   * <p>A stored schema also accepts {@code bigint} for an {@code unsignedInt} or a {@code
   * positiveInt}, which is the type Spark reads the unsigned logical type {@code INT(32, false)}
   * as. The Parquet on FHIR specification requires a consumer to accept that type.
   *
   * <p>A stored schema without a layout column also accepts a known annotation at a type an earlier
   * build stored it at, which pre-release builds wrote and which such a schema can only reach
   * through a source with layout detection disabled or a dataset the caller supplies (DEV-11). A
   * stored schema with a layout column accepts each annotation at its type alone.
   *
   * @param resource the resource type the schema describes
   * @param checkAnnotations whether the schema is stored, where a known annotation of the wrong
   *     type fails; otherwise it is defined, and every annotation is ignored
   * @param marked whether the schema has a layout column
   * @return the walk
   */
  @Nonnull
  static SchemaWalk layout(
      @Nonnull final ResourceDefinition resource,
      final boolean checkAnnotations,
      final boolean marked) {
    return new SchemaWalk(resource, false, true, checkAnnotations, !marked);
  }

  /**
   * Returns the walk of the inferred-JSON rule (FR-004). A field the definitions do not describe is
   * dropped and its path recorded (FR-006, R40), as is one whose name matches a defined name only
   * when case is ignored, since FHIR names are case-sensitive. A field whose name starts with
   * {@code __}, an annotation, which the rule does not expect, and a field the definitions describe
   * and the layout does not store, as {@code contained} (FR-002), are dropped without a record.
   *
   * @param resource the resource type the schema describes
   * @return the walk
   */
  @Nonnull
  static SchemaWalk inferredJson(@Nonnull final ResourceDefinition resource) {
    return new SchemaWalk(resource, true, false, false, false);
  }

  /**
   * Returns the paths of the fields that the walks made so far dropped because the definitions do
   * not describe them, in the order they were found, which only an inferred walk records.
   *
   * @return the paths, each from the resource down
   */
  @Nonnull
  List<String> dropped() {
    return List.copyOf(dropped);
  }

  /**
   * Walks a schema in the layout, or as Spark's JSON inference gives it.
   *
   * @param schema the schema
   * @return the schema in canonical field order at every depth, without the fields the walk drops
   * @throws NonConformantSchemaException if a field does not comply with this walk's rule, or if a
   *     structure names a field more than once
   */
  @Nonnull
  StructType walk(@Nonnull final StructType schema) {
    return described(DefinitionCanonicalStructure.of(resource, true), schema, "");
  }

  /**
   * Walks a schema Spark's XML reader inferred, for structure only. Spark reads attributes, a
   * primitive's value among them, as fields prefixed with an underscore, which hold text and are
   * not checked; a repeating element that occurs once is a single value; and a primitive is a
   * structure holding its value, id and extensions. An element or an attribute the definitions do
   * not describe is dropped and its path recorded (FR-006, R40), as is one whose name matches a
   * defined name only when case is ignored, since FHIR names are case-sensitive. Dropped without a
   * record are a namespace declaration or another prefixed attribute, which is XML-level content, a
   * field whose name starts with {@code __}, and an element the definitions describe and the layout
   * does not store, as {@code contained} (FR-002). The other XML-level content, comments and
   * whitespace, never reaches Spark's schema. This is the inferred-XML rule (FR-005), whose walk is
   * made here, so that it cannot be applied with the flags of another rule.
   *
   * @param resource the resource type the schema describes
   * @param schema the inferred schema
   * @return the paths of the elements and attributes dropped because the definitions do not
   *     describe them, in the order they were found
   * @throws NonConformantSchemaException if a singular element occurs more than once, or if text is
   *     found where the definitions give a complex type
   */
  @Nonnull
  static List<String> walkXml(
      @Nonnull final ResourceDefinition resource, @Nonnull final StructType schema) {
    final SchemaWalk walk = new SchemaWalk(resource, false, false, false, false);
    walk.xmlStructure(DefinitionCanonicalStructure.of(resource, true), null, true, schema, "");
    return walk.dropped();
  }

  /** Walks a structure the definitions describe, and orders the fields it keeps. */
  @Nonnull
  private StructType described(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final StructType schema,
      @Nonnull final String parentPath) {
    final Map<String, StructField> kept = new HashMap<>();
    for (final StructField field : byName(schema, parentPath).values()) {
      final String path = path(parentPath, field.name());
      node.entry(field.name())
          .ifPresentOrElse(
              entry ->
                  describedField(node, entry, field, path)
                      .ifPresent(type -> kept.put(field.name(), type)),
              () -> {
                // An element the layout does not store is one of FR-002's exceptions, and is
                // dropped where the schema was inferred from the content.
                if (!(inferredJson && node.omits(field.name()))) {
                  undescribed(field, path);
                }
              });
    }
    return ordered(node.fieldOrder(), kept);
  }

  /** Walks a field the definitions describe, or returns empty where the walk drops it. */
  @Nonnull
  private Optional<StructField> describedField(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final StructField field,
      @Nonnull final String path) {
    final DataType given = field.dataType();
    final DataType type;
    if (entry.isElement()) {
      if (entry.isRepeating() != given instanceof ArrayType) {
        throw contradiction(path, arrayOf(entry, typeName(entry)), given);
      }
      type = mapElements(given, value -> elementType(node, entry, value, path));
    } else if (entry.isMetadataGroup()) {
      if (!MetadataGroups.isGroupShape(entry.isRepeating(), given)) {
        throw contradiction(
            path, entry.isRepeating() ? "an array of metadata groups" : "a metadata group", given);
      }
      final MetadataGroupStructure group = node.metadataGroup(entry.getName()).orElseThrow();
      type = mapElements(given, value -> metadataGroup(group, (StructType) value, path));
    } else if (entry.isResourceType()) {
      if (!DataTypes.StringType.equals(given)) {
        throw contradiction(path, text(), given);
      }
      type = given;
    } else if (inferredJson) {
      // An annotation, which the inferred-JSON rule does not expect, and so drops.
      return Optional.empty();
    } else {
      type = annotation(entry, given, node.field(entry.getName()).orElse(null), path);
    }
    return Optional.of(withType(field, type));
  }

  /** Checks one value of an element against its definition, walking it where it is complex. */
  @Nonnull
  private DataType elementType(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final DataType value,
      @Nonnull final String path) {
    final DataType found = entry.isRepeating() ? DataTypes.createArrayType(value) : value;
    final Optional<FHIRDefinedType> primitive = entry.primitiveType();
    if (primitive.isPresent()) {
      final DataType stored =
          PrimitiveConverters.forType(primitive.get())
              .orElseThrow(
                  () ->
                      new IllegalStateException(
                          "No converter for primitive type: " + primitive.get()))
              .getStored();
      if (!accepts(primitive.get(), stored, value)) {
        throw contradiction(
            path, arrayOf(entry, typeName(entry) + accepted(primitive.get(), stored)), found);
      }
      return value;
    }
    if (value instanceof final StructType structure) {
      return described(node.elementStructure(entry).orElseThrow(), structure, path);
    }
    throw contradiction(path, arrayOf(entry, typeName(entry)), found);
  }

  /**
   * Returns whether a primitive may have a type: exactly the type the layout stores it at, or under
   * the inferred-JSON rule, a type Spark's JSON inference gives a correctly encoded value.
   */
  private boolean accepts(
      @Nonnull final FHIRDefinedType primitive,
      @Nonnull final DataType stored,
      @Nonnull final DataType value) {
    if (!inferredJson) {
      return stored.equals(value)
          || (checkAnnotations && DataTypes.LongType.equals(value) && isUnsigned(primitive));
    }
    if (FHIRDefinedType.DECIMAL.equals(primitive)) {
      return DataTypes.DoubleType.equals(value)
          || DataTypes.LongType.equals(value)
          || value instanceof DecimalType;
    }
    // An integer beyond the range of bigint is inferred as a decimal type of scale 0. It is
    // correctly encoded, and out of range for its type, so it is read and is absent once cast.
    if (DataTypes.IntegerType.equals(stored)
        && value instanceof final DecimalType decimal
        && decimal.scale() == 0) {
      return true;
    }
    return inferredType(stored).equals(value);
  }

  /**
   * Returns whether a primitive is one the unsigned logical type {@code INT(32, false)} may hold.
   */
  private static boolean isUnsigned(@Nonnull final FHIRDefinedType primitive) {
    return FHIRDefinedType.UNSIGNEDINT.equals(primitive)
        || FHIRDefinedType.POSITIVEINT.equals(primitive);
  }

  /**
   * Describes the text a resource type or a metadata group's id is held as, in the same form as a
   * primitive's under the inferred-JSON rule.
   */
  @Nonnull
  private String text() {
    final String string = DataTypes.StringType.simpleString();
    return inferredJson ? string + " (inferred as " + string + ")" : string;
  }

  /** Describes the types a primitive may have, as {@link #accepts} decides them. */
  @Nonnull
  private String accepted(
      @Nonnull final FHIRDefinedType primitive, @Nonnull final DataType stored) {
    if (!inferredJson) {
      return " (stored as " + stored.simpleString() + ")";
    }
    final String inferred;
    if (FHIRDefinedType.DECIMAL.equals(primitive)) {
      inferred = INFERRED_DECIMAL;
    } else if (DataTypes.IntegerType.equals(stored)) {
      inferred = INFERRED_INTEGER;
    } else {
      inferred = inferredType(stored).simpleString();
    }
    return " (inferred as " + inferred + ")";
  }

  /**
   * Returns the type Spark's JSON inference gives a correctly encoded primitive other than a
   * decimal: a number for an integer, a boolean for a boolean, and text for any other, as FHIR JSON
   * carries every other primitive as a string.
   */
  @Nonnull
  private static DataType inferredType(@Nonnull final DataType stored) {
    if (DataTypes.IntegerType.equals(stored)) {
      return DataTypes.LongType;
    }
    return DataTypes.BooleanType.equals(stored) ? DataTypes.BooleanType : DataTypes.StringType;
  }

  /**
   * Walks one metadata group: its id is text, its extensions are an array of extensions, and its
   * annotations are those of the primitive it accompanies.
   */
  @Nonnull
  private StructType metadataGroup(
      @Nonnull final MetadataGroupStructure group,
      @Nonnull final StructType schema,
      @Nonnull final String parentPath) {
    final Map<String, StructField> kept = new HashMap<>();
    for (final StructField field : byName(schema, parentPath).values()) {
      final String path = path(parentPath, field.name());
      final DataType given = field.dataType();
      final Optional<LayoutEntry> annotation =
          group.annotationEntries().stream()
              .filter(entry -> entry.getName().equals(field.name()))
              .findFirst();
      if (LayoutFields.METADATA_GROUP_ID.equals(field.name())) {
        if (!DataTypes.StringType.equals(given)) {
          throw contradiction(path, text(), given);
        }
        kept.put(field.name(), field);
      } else if (LayoutFields.METADATA_GROUP_EXTENSION.equals(field.name())) {
        kept.put(field.name(), groupExtensions(group, field, path));
      } else if (annotation.isPresent()) {
        // The inferred-JSON rule does not expect an annotation, and so drops it.
        if (!inferredJson) {
          kept.put(field.name(), withType(field, annotation(annotation.get(), given, null, path)));
        }
      } else {
        undescribed(field, path);
      }
    }
    return ordered(group.fieldOrder(), kept);
  }

  /** Walks the extensions of a metadata group, which are an array of extensions. */
  @Nonnull
  private StructField groupExtensions(
      @Nonnull final MetadataGroupStructure group,
      @Nonnull final StructField field,
      @Nonnull final String path) {
    final DataType given = field.dataType();
    if (!(given instanceof final ArrayType array && array.elementType() instanceof StructType)) {
      throw contradiction(path, AN_ARRAY_OF + EXTENSION_TYPE, given);
    }
    final Optional<DefinitionCanonicalStructure> extension = group.extensionStructure(field.name());
    return withType(
        field,
        mapElements(
            given,
            value ->
                extension
                    .<DataType>map(structure -> described(structure, (StructType) value, path))
                    .orElse(value)));
  }

  /**
   * Checks an annotation at a type its kind accepts, where this walk checks annotations, and orders
   * the fields of one that is a structure, or of each structure in an array of them, in the order
   * of its type, where a structure is given.
   */
  @Nonnull
  private DataType annotation(
      @Nonnull final LayoutEntry entry,
      @Nonnull final DataType given,
      @Nullable final CanonicalStructure structure,
      @Nonnull final String path) {
    if (checkAnnotations) {
      final Optional<List<DataType>> accepted =
          annotations
              .kindFor(entry)
              .map(
                  kind ->
                      earlierTypesAccepted
                          ? kind.getAcceptedStoredTypes(entry.getName())
                          : List.of(kind.getStoredType(entry.getName())));
      if (accepted.isPresent()
          && accepted.get().stream().noneMatch(stored -> sameFields(stored, given, path))) {
        throw new NonConformantSchemaException(
            message(
                path,
                accepted.get().stream()
                    .map(DataType::simpleString)
                    .collect(Collectors.joining(" or ")),
                given.simpleString()));
      }
    }
    if (structure == null) {
      return given;
    }
    return mapElements(
        given,
        value ->
            value instanceof final StructType fields
                ? ordered(structure.fieldOrder(), byName(fields, path))
                : value);
  }

  /**
   * Returns whether an annotation has the type it is stored at, taking the fields of a structure in
   * any order, as canonicalisation orders them, and each at exactly its stored type.
   */
  private boolean sameFields(
      @Nonnull final DataType stored, @Nonnull final DataType given, @Nonnull final String path) {
    if (!(stored instanceof final StructType storedFields
        && given instanceof final StructType givenFields)) {
      return Projection.sameExactly(stored, given);
    }
    final Map<String, StructField> byName = byName(givenFields, path);
    return storedFields.length() == byName.size()
        && Stream.of(storedFields.fields())
            .allMatch(
                field ->
                    byName.containsKey(field.name())
                        && Projection.sameExactly(
                            field.dataType(), byName.get(field.name()).dataType()));
  }

  /**
   * Deals with a field the definitions do not describe: a field whose name starts with {@code __}
   * is dropped; otherwise it fails where this walk fails such fields, is dropped and its path
   * recorded under the inferred-JSON rule, and is dropped when canonicalising. The exception is a
   * key named as the layout column in a document, which is recorded under the inferred-JSON rule as
   * any other key the definitions do not describe, so that the documents cannot supply the column
   * (FR-065).
   */
  private void undescribed(@Nonnull final StructField field, @Nonnull final String path) {
    if (field.name().startsWith(LayoutFields.ANNOTATION_PREFIX)
        && !(inferredJson && isLayoutColumnKey(field.name()))) {
      return;
    }
    if (failUndescribed) {
      throw contradiction(path, NO_FIELD, field.dataType());
    }
    if (inferredJson) {
      dropped.add(path);
    }
  }

  /** Returns whether a key of a document is named as the layout column. */
  private static boolean isLayoutColumnKey(@Nonnull final String name) {
    return LayoutFields.LAYOUT_COLUMN.name().equals(name);
  }

  /**
   * Walks a structure as Spark's XML reader infers it, for structure only, dropping an element or
   * an attribute the definitions do not describe and recording its path.
   */
  private void xmlStructure(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nullable final FHIRDefinedType nodeType,
      final boolean isResource,
      @Nonnull final StructType schema,
      @Nonnull final String parentPath) {
    for (final StructField field : schema.fields()) {
      xmlField(node, nodeType, isResource, field, parentPath);
    }
  }

  /**
   * Walks a field of a structure as Spark's XML reader infers it, dropping an element or an
   * attribute the definitions do not describe and recording its path.
   */
  private void xmlField(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nullable final FHIRDefinedType nodeType,
      final boolean isResource,
      @Nonnull final StructField field,
      @Nonnull final String parentPath) {
    final String name = field.name();
    if (isLayoutColumnKey(name)) {
      // An element named as the layout column cannot supply it, and is reported as any other
      // element the definitions do not describe (FR-065).
      dropped.add(path(parentPath, name));
      return;
    }
    if (name.startsWith(LayoutFields.ANNOTATION_PREFIX)) {
      return;
    }
    if (name.startsWith(XmlIngestShape.ATTRIBUTE)) {
      final String attribute = name.substring(XmlIngestShape.ATTRIBUTE.length());
      if (!isXmlLevel(attribute) && !XmlIngestShape.isAttribute(nodeType, isResource, attribute)) {
        dropped.add(path(parentPath, attribute));
      }
      return;
    }
    final String path = path(parentPath, name);
    final Optional<LayoutEntry> element =
        node.entry(name)
            .filter(LayoutEntry::isElement)
            .filter(entry -> !XmlIngestShape.isAttribute(nodeType, isResource, name));
    if (element.isPresent()) {
      xmlElement(node, element.get(), field.dataType(), path);
    } else if (!node.omits(name)) {
      dropped.add(path);
    }
  }

  /**
   * Walks an element as Spark's XML reader infers it. A repeating element may be a single value.
   * Text is refused where the definitions give a complex type; a primitive holding only text
   * carries nothing the definitions describe, and is left to be dropped. Within a primitive, an
   * element or an attribute other than its extensions, value and id is dropped and its path
   * recorded.
   */
  private void xmlElement(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final DataType given,
      @Nonnull final String path) {
    if (!entry.isRepeating() && given instanceof ArrayType) {
      throw xmlContradiction(path, typeName(entry), given);
    }
    final boolean primitive = entry.primitiveType().isPresent();
    if (!(elementTypeOf(given) instanceof final StructType structure)) {
      if (!primitive) {
        throw xmlContradiction(path, typeName(entry), given);
      }
      return;
    }
    if (!primitive) {
      xmlStructure(
          node.elementStructure(entry).orElseThrow(),
          XmlIngestShape.fhirType(entry),
          false,
          structure,
          path);
      return;
    }
    // A primitive holds its value and id as attributes, and its extensions, which take the shape of
    // its group's extensions, as elements.
    final DefinitionCanonicalStructure extension =
        MetadataGroups.extensionStructure(node, entry).orElse(null);
    for (final StructField field : structure.fields()) {
      xmlPrimitiveField(extension, field, path);
    }
  }

  /**
   * Walks a field of a primitive as Spark's XML reader infers it. Its extensions are walked against
   * the shape of its group's extensions, and an element or an attribute other than its extensions,
   * value and id is dropped and its path recorded.
   */
  private void xmlPrimitiveField(
      @Nullable final DefinitionCanonicalStructure extension,
      @Nonnull final StructField field,
      @Nonnull final String path) {
    final String name = field.name();
    if (name.startsWith(LayoutFields.ANNOTATION_PREFIX)
        || XmlIngestShape.isPrimitiveAttribute(name)) {
      return;
    }
    if (!LayoutFields.METADATA_GROUP_EXTENSION.equals(name)) {
      if (!name.startsWith(XmlIngestShape.ATTRIBUTE)) {
        dropped.add(path(path, name));
      } else if (!isXmlLevel(name.substring(XmlIngestShape.ATTRIBUTE.length()))) {
        dropped.add(path(path, name.substring(XmlIngestShape.ATTRIBUTE.length())));
      }
      return;
    }
    final String extensionPath = path(path, name);
    if (!(elementTypeOf(field.dataType()) instanceof final StructType content)) {
      throw xmlContradiction(extensionPath, EXTENSION_TYPE, field.dataType());
    }
    if (extension != null) {
      xmlStructure(extension, FHIRDefinedType.EXTENSION, false, content, extensionPath);
    }
  }

  /**
   * Returns whether an attribute, by its name as Spark's XML reader reads it, is XML-level content:
   * a namespace declaration, or an attribute in a namespace, whose name is prefixed. FHIR's own
   * attributes are never prefixed.
   */
  private static boolean isXmlLevel(@Nonnull final String attribute) {
    return XMLNS.equals(attribute) || attribute.contains(":");
  }

  /** Returns the name of the FHIR type the definitions give an element. */
  @Nonnull
  private static String typeName(@Nonnull final LayoutEntry entry) {
    return entry
        .getElement()
        .flatMap(ElementDefinition::getFhirType)
        .map(FHIRDefinedType::toCode)
        .orElse(entry.getName());
  }

  /** Describes what is expected of an element, as an array of it where it repeats. */
  @Nonnull
  private static String arrayOf(@Nonnull final LayoutEntry entry, @Nonnull final String item) {
    return entry.isRepeating() ? AN_ARRAY_OF + item : item;
  }

  @Nonnull
  private NonConformantSchemaException contradiction(
      @Nonnull final String path, @Nonnull final String expected, @Nonnull final DataType found) {
    return new NonConformantSchemaException(message(path, expected, describe(found, false)));
  }

  @Nonnull
  private NonConformantSchemaException xmlContradiction(
      @Nonnull final String path, @Nonnull final String expected, @Nonnull final DataType found) {
    return new NonConformantSchemaException(message(path, expected, describe(found, true)));
  }

  @Nonnull
  private String message(
      @Nonnull final String path, @Nonnull final String expected, @Nonnull final String found) {
    return resource.getResourceCode() + ": " + path + ": expected " + expected + ", found " + found;
  }

  /**
   * Describes a type that was found: an array by what it holds, a structure as one, and any other
   * type by its name, or as text where it was read from XML, which holds every value as text.
   */
  @Nonnull
  private static String describe(@Nonnull final DataType type, final boolean xml) {
    if (type instanceof final ArrayType array) {
      final DataType element = array.elementType();
      final String items;
      if (element instanceof ArrayType) {
        items = "arrays";
      } else if (element instanceof StructType) {
        items = "structures";
      } else {
        items = describe(element, xml);
      }
      return AN_ARRAY_OF + items;
    }
    if (type instanceof StructType) {
      return "a structure";
    }
    return xml ? "text" : type.simpleString();
  }

  /** Returns the fields kept, in the canonical order given. */
  @Nonnull
  private static StructType ordered(
      @Nonnull final List<String> order, @Nonnull final Map<String, StructField> kept) {
    return DataTypes.createStructType(
        order.stream().filter(kept::containsKey).map(kept::get).toList());
  }

  /** Returns a field with another type, keeping its name, nullability and metadata. */
  @Nonnull
  private static StructField withType(
      @Nonnull final StructField field, @Nonnull final DataType type) {
    return new StructField(field.name(), type, field.nullable(), field.metadata());
  }

  @Nonnull
  private static String path(@Nonnull final String parent, @Nonnull final String name) {
    return parent.isEmpty() ? name : parent + "." + name;
  }

  /** Applies a function to a type, or to the elements of an array, keeping the array's nulls. */
  @Nonnull
  private static DataType mapElements(
      @Nonnull final DataType type, @Nonnull final UnaryOperator<DataType> function) {
    return type instanceof final ArrayType array
        ? DataTypes.createArrayType(function.apply(array.elementType()), array.containsNull())
        : function.apply(type);
  }

  /**
   * Returns the fields of a structure by name, in the order the structure gives them, refusing a
   * structure that names a field more than once, because there is then no telling which of them is
   * meant.
   */
  @Nonnull
  private Map<String, StructField> byName(
      @Nonnull final StructType structure, @Nonnull final String path) {
    return Stream.of(structure.fields())
        .collect(
            Collectors.toMap(
                StructField::name,
                Function.identity(),
                (first, second) -> {
                  throw new NonConformantSchemaException(
                      message(
                          path(path, first.name()),
                          "one field named " + first.name(),
                          "more than one"));
                },
                LinkedHashMap::new));
  }
}
