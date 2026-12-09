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
import static au.csiro.pathling.utilities.SparkTypes.fieldOf;

import au.csiro.pathling.definition.ElementDefinition;
import au.csiro.pathling.definition.ResourceDefinition;
import au.csiro.pathling.schema.DefinitionCanonicalStructure;
import au.csiro.pathling.schema.LayoutEntry;
import au.csiro.pathling.schema.LayoutFields;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;

/**
 * Shapes FHIR XML, as Spark's XML reader parses it, into the JSON data model, so that it reaches
 * this layout through the same transform as JSON (ticket 32, FR-060, decision 134).
 *
 * <p>The shape is planned from two things: the definitions, which give every element its type,
 * cardinality and place, and the schema Spark's XML reader inferred from the documents, every value
 * read as text, which says which elements are present. Spark reads XML into its own shape: a
 * primitive's value, an {@code Element.id} and an {@code Extension.url} are attributes, read as
 * fields prefixed with an underscore; a repeating element that occurs once in every document is a
 * single value; and a primitive's id and extensions are inside it rather than in a group beside it.
 * The plan undoes each of these.
 *
 * <p>A value is typed from the definitions alone. A boolean is a boolean where its text is {@code
 * true} or {@code false}, and an integer is read as a long. A decimal is stored as the text it is,
 * so XML keeps a decimal's lexical form where JSON passes it through a double (owner, 2026-10-22).
 *
 * <p>An element or an attribute the definitions do not describe is left out, and the structural
 * check warns of it once for the read, naming its path (FR-006, R40), a name that matches a defined
 * one only when case is ignored included, as FHIR names are case-sensitive. XML-level content is
 * left out without a finding (FR-018): a namespace declaration, an attribute in a namespace such as
 * {@code xsi:schemaLocation}, comments and whitespace. So is {@code contained}, which is valid FHIR
 * that the layout does not store (FR-002).
 */
final class XmlIngestShape {

  /** The prefix that marks a field as an attribute, to Spark's XML reader and writer alike. */
  @Nonnull static final String ATTRIBUTE = "_";

  /** The field a primitive's value is read into, from its {@code value} attribute. */
  @Nonnull private static final String VALUE = "_value";

  /** The field a primitive's id is read into, from its {@code id} attribute. */
  @Nonnull private static final String ID = "_id";

  @Nonnull private static final String EXTENSION = "extension";

  @Nonnull private final DefinitionCanonicalStructure resource;

  @Nonnull private final String resourceType;

  @Nonnull private final StructType parseSchema;

  private XmlIngestShape(
      @Nonnull final DefinitionCanonicalStructure resource,
      @Nonnull final String resourceType,
      @Nonnull final StructType parseSchema) {
    this.resource = resource;
    this.resourceType = resourceType;
    this.parseSchema = parseSchema;
  }

  /**
   * Plans the shape of the resources of one type, from the schema Spark's XML reader inferred from
   * them, once that schema has passed the structural check (FR-005, R33).
   *
   * @param definition the definition of the type, which a caller obtains through {@link
   *     StorableResourceType#require}, because the check accepts any resource type
   * @param resourceType the type
   * @param inferred the schema inferred from the documents
   * @return the plan
   * @throws NonConformantSchemaException if a singular element occurs more than once, or if text is
   *     found where the definitions give a complex type
   */
  @Nonnull
  static XmlIngestShape of(
      @Nonnull final ResourceDefinition definition,
      @Nonnull final String resourceType,
      @Nonnull final StructType inferred) {
    SchemaCheck.inferredXml(definition, inferred);
    final DefinitionCanonicalStructure resource = DefinitionCanonicalStructure.of(definition, true);
    return new XmlIngestShape(
        resource, resourceType, parseStructure(resource, null, true, inferred));
  }

  /**
   * Plans the shape of the resources of one type from the shape a schema defined up front gives
   * them, in the JSON data model, so that the documents are parsed without inferring anything. A
   * repeating element is parsed as an array, whether a document holds it once or several times.
   *
   * @param resource the canonical structure of the type
   * @param resourceType the type
   * @param observed the shape of the resources in the JSON data model, as {@link
   *     ResourceTransformer#observedShape(String, StructType)} derives it from a schema
   * @return the plan
   */
  @Nonnull
  static XmlIngestShape ofObserved(
      @Nonnull final DefinitionCanonicalStructure resource,
      @Nonnull final String resourceType,
      @Nonnull final StructType observed) {
    return new XmlIngestShape(
        resource, resourceType, observedStructure(resource, null, true, observed));
  }

  /**
   * Returns the schema the documents are parsed with: what the definitions describe, every value as
   * text.
   *
   * @return the schema
   */
  @Nonnull
  StructType parseSchema() {
    return parseSchema;
  }

  /**
   * Returns one resource in the JSON data model.
   *
   * @param parsed the document, parsed with {@link #parseSchema()}, or null where the schema has no
   *     fields and nothing was parsed
   * @param document the document, which is null only where the row holds no resource
   * @return the resource, as a structure
   */
  @Nonnull
  Column shape(@Nullable final Column parsed, @Nonnull final Column document) {
    final List<Column> columns = new ArrayList<>();
    // Nullable, as the JSON reader's column is, so that the stored schemas are equal.
    columns.add(
        functions
            .when(document.isNotNull(), functions.lit(resourceType))
            .alias(LayoutFields.RESOURCE_TYPE));
    if (parsed != null) {
      columns.addAll(fields(resource, null, true, parseSchema, parsed::getField));
    }
    return functions.struct(columns.toArray(Column[]::new));
  }

  /** Plans the parse schema of one structure, keeping only what the definitions describe. */
  @Nonnull
  private static StructType parseStructure(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nullable final FHIRDefinedType nodeType,
      final boolean isResource,
      @Nonnull final StructType observed) {
    final List<StructField> kept = new ArrayList<>();
    for (final StructField field : observed.fields()) {
      final String name = field.name();
      if (name.startsWith(ATTRIBUTE)) {
        if (isAttribute(nodeType, isResource, name.substring(ATTRIBUTE.length()))) {
          kept.add(text(name));
        }
      } else {
        element(node, nodeType, isResource, name)
            .flatMap(entry -> parseElement(node, entry, field.dataType()))
            .ifPresent(type -> kept.add(DataTypes.createStructField(name, type, true)));
      }
    }
    return DataTypes.createStructType(kept);
  }

  /**
   * Plans the parse type of an element the definitions describe, or returns empty where it carries
   * nothing they describe, such as text alone.
   */
  @Nonnull
  private static Optional<DataType> parseElement(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final DataType observed) {
    if (!(elementTypeOf(observed) instanceof final StructType structure)) {
      return Optional.empty();
    }
    final StructType parsed =
        entry.primitiveType().isPresent()
            ? parsePrimitive(node, entry, structure)
            : parseStructure(
                node.elementStructure(entry).orElseThrow(), fhirType(entry), false, structure);
    return parsed.fields().length == 0 ? Optional.empty() : Optional.of(rewrap(observed, parsed));
  }

  /**
   * Plans the parse type of a primitive: its value and id as text, and its extensions as the
   * Extension type is parsed wherever it occurs, so that what they hold is typed from the
   * definitions as any other extension's content is.
   */
  @Nonnull
  private static StructType parsePrimitive(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final StructType observed) {
    final List<StructField> kept = new ArrayList<>();
    for (final StructField field : observed.fields()) {
      final String name = field.name();
      if (name.equals(VALUE) || name.equals(ID)) {
        kept.add(text(name));
      } else if (name.equals(EXTENSION)
          && elementTypeOf(field.dataType()) instanceof final StructType extension) {
        MetadataGroups.extensionStructure(node, entry)
            .map(
                structure -> parseStructure(structure, FHIRDefinedType.EXTENSION, false, extension))
            .filter(type -> type.fields().length > 0)
            .ifPresent(
                type ->
                    kept.add(
                        DataTypes.createStructField(name, rewrap(field.dataType(), type), true)));
      }
    }
    return DataTypes.createStructType(kept);
  }

  /**
   * Plans the parse schema of one structure from its shape in the JSON data model, every value as
   * text.
   */
  @Nonnull
  private static StructType observedStructure(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nullable final FHIRDefinedType nodeType,
      final boolean isResource,
      @Nonnull final StructType observed) {
    return DataTypes.createStructType(
        node.entries().stream()
            .filter(LayoutEntry::isElement)
            .map(entry -> observedField(node, nodeType, isResource, entry, observed))
            .flatMap(Optional::stream)
            .toList());
  }

  /**
   * Plans the parse field of one element of a structure from its shape in the JSON data model: an
   * attribute when the element is held as one in XML, otherwise an element. There is none when the
   * data holds nothing of the element.
   */
  @Nonnull
  private static Optional<StructField> observedField(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nullable final FHIRDefinedType nodeType,
      final boolean isResource,
      @Nonnull final LayoutEntry entry,
      @Nonnull final StructType observed) {
    final String name = entry.getName();
    if (isAttribute(nodeType, isResource, name)) {
      return fieldOf(observed, name).map(field -> text(ATTRIBUTE + name));
    }
    final StructType element = observedElement(node, entry, observed);
    if (element.fields().length == 0) {
      return Optional.empty();
    }
    return Optional.of(
        DataTypes.createStructField(
            name, entry.isRepeating() ? DataTypes.createArrayType(element, true) : element, true));
  }

  /**
   * Plans the parse type of one occurrence of an element from the shape of its structure in the
   * JSON data model: a primitive from its value and its metadata group, and a complex element from
   * its own structure.
   */
  @Nonnull
  private static StructType observedElement(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final StructType observed) {
    final String name = entry.getName();
    if (entry.primitiveType().isEmpty()) {
      return fieldOf(observed, name)
          .map(field -> elementTypeOf(field.dataType()))
          .filter(StructType.class::isInstance)
          .map(
              type ->
                  observedStructure(
                      node.elementStructure(entry).orElseThrow(),
                      fhirType(entry),
                      false,
                      (StructType) type))
          .orElseGet(StructType::new);
    }
    final List<StructField> kept = new ArrayList<>();
    if (fieldOf(observed, name).isPresent()) {
      kept.add(text(VALUE));
    }
    fieldOf(observed, LayoutFields.metadataGroupName(name))
        .map(field -> elementTypeOf(field.dataType()))
        .filter(StructType.class::isInstance)
        .map(StructType.class::cast)
        .ifPresent(
            group -> {
              if (fieldOf(group, LayoutFields.METADATA_GROUP_ID).isPresent()) {
                kept.add(text(ID));
              }
              fieldOf(group, LayoutFields.METADATA_GROUP_EXTENSION)
                  .map(field -> elementTypeOf(field.dataType()))
                  .filter(StructType.class::isInstance)
                  .flatMap(
                      extension ->
                          MetadataGroups.extensionStructure(node, entry)
                              .map(
                                  structure ->
                                      observedStructure(
                                          structure,
                                          FHIRDefinedType.EXTENSION,
                                          false,
                                          (StructType) extension)))
                  .filter(type -> type.fields().length > 0)
                  .ifPresent(
                      type ->
                          kept.add(
                              DataTypes.createStructField(
                                  EXTENSION, DataTypes.createArrayType(type, true), true)));
            });
    return DataTypes.createStructType(kept);
  }

  /**
   * Returns the fields of one structure in the JSON data model, in the order of the definitions.
   */
  @Nonnull
  private List<Column> fields(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nullable final FHIRDefinedType nodeType,
      final boolean isResource,
      @Nonnull final StructType parsed,
      @Nonnull final Function<String, Column> source) {
    final List<Column> columns = new ArrayList<>();
    for (final LayoutEntry entry : node.entries()) {
      if (entry.isElement()) {
        columns.addAll(elementColumns(node, nodeType, isResource, parsed, source, entry));
      }
    }
    return columns;
  }

  /**
   * Returns the columns one element of a structure is stored as in the JSON data model, or none
   * where the document does not hold it.
   */
  @Nonnull
  private List<Column> elementColumns(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nullable final FHIRDefinedType nodeType,
      final boolean isResource,
      @Nonnull final StructType parsed,
      @Nonnull final Function<String, Column> source,
      @Nonnull final LayoutEntry entry) {
    final String name = entry.getName();
    if (isAttribute(nodeType, isResource, name)) {
      return fieldOf(parsed, ATTRIBUTE + name).isPresent()
          ? List.of(source.apply(ATTRIBUTE + name).alias(name))
          : List.of();
    }
    final Optional<StructField> field = fieldOf(parsed, name);
    if (field.isEmpty()) {
      return List.of();
    }
    final DataType parsedType = field.get().dataType();
    final Column column = source.apply(name);
    if (entry.primitiveType().isPresent()) {
      return primitive(node, entry, parsedType, column);
    }
    return List.of(
        structure(
                node.elementStructure(entry).orElseThrow(),
                fhirType(entry),
                parsedType,
                entry.isRepeating(),
                column)
            .alias(name));
  }

  /**
   * Returns a complex element in the JSON data model, built from its parsed form, each occurrence
   * where it repeats.
   */
  @Nonnull
  private Column structure(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nullable final FHIRDefinedType type,
      @Nonnull final DataType parsedType,
      final boolean repeating,
      @Nonnull final Column column) {
    final StructType inner = (StructType) elementTypeOf(parsedType);
    return wrap(
        parsedType,
        repeating,
        column,
        value ->
            functions.when(
                value.isNotNull(),
                functions.struct(
                    fields(node, type, false, inner, value::getField).toArray(Column[]::new))));
  }

  /**
   * Returns the value of a primitive, and the group holding its id and extensions where any are
   * present, in the JSON data model.
   */
  @Nonnull
  private List<Column> primitive(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final DataType parsedType,
      @Nonnull final Column column) {
    final StructType parsed = (StructType) elementTypeOf(parsedType);
    final List<Column> columns = new ArrayList<>();
    final boolean repeating = entry.isRepeating();
    if (fieldOf(parsed, VALUE).isPresent()) {
      final FHIRDefinedType type = entry.primitiveType().orElseThrow();
      columns.add(
          wrap(parsedType, repeating, column, value -> typed(type, value.getField(VALUE)))
              .alias(entry.getName()));
    }
    final List<String> metadata =
        Stream.of(ID, EXTENSION).filter(name -> fieldOf(parsed, name).isPresent()).toList();
    if (!metadata.isEmpty()) {
      final UnaryOperator<Column> group =
          value -> {
            final Column[] fields =
                metadata.stream()
                    .map(
                        name ->
                            name.equals(ID)
                                ? value.getField(ID).alias(LayoutFields.METADATA_GROUP_ID)
                                : extensions(
                                        node, entry, fieldOf(parsed, name).orElseThrow(), value)
                                    .alias(LayoutFields.METADATA_GROUP_EXTENSION))
                    .toArray(Column[]::new);
            final Column present =
                metadata.stream()
                    .map(name -> value.getField(name).isNotNull())
                    .reduce(Column::or)
                    .orElseThrow();
            return functions.when(present, functions.struct(fields));
          };
      columns.add(
          wrap(parsedType, repeating, column, group)
              .alias(LayoutFields.metadataGroupName(entry.getName())));
    }
    return columns;
  }

  /**
   * Returns the extensions of a primitive in the JSON data model, as an array whether the primitive
   * carries one or several, each in the shape any extension takes.
   */
  @Nonnull
  private Column extensions(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final StructField parsed,
      @Nonnull final Column value) {
    return structure(
        MetadataGroups.extensionStructure(node, entry).orElseThrow(),
        FHIRDefinedType.EXTENSION,
        parsed.dataType(),
        true,
        value.getField(EXTENSION));
  }

  /**
   * Returns a primitive's value typed from the definitions: a boolean where its text is {@code
   * true} or {@code false}, an integer as a long, and anything else, a decimal included, as its
   * text.
   */
  @Nonnull
  private static Column typed(@Nonnull final FHIRDefinedType type, @Nonnull final Column text) {
    return switch (type) {
      case BOOLEAN ->
          functions
              .when(text.equalTo("true"), functions.lit(true))
              .when(text.equalTo("false"), functions.lit(false));
      case INTEGER, UNSIGNEDINT, POSITIVEINT -> text.try_cast(DataTypes.LongType);
      default -> text;
    };
  }

  /**
   * Applies a plan to each occurrence of an element, and makes a single occurrence of a repeating
   * one an array.
   */
  @Nonnull
  private static Column wrap(
      @Nonnull final DataType parsed,
      final boolean repeating,
      @Nonnull final Column column,
      @Nonnull final UnaryOperator<Column> single) {
    if (parsed instanceof ArrayType) {
      return functions.transform(column, single::apply);
    }
    return repeating
        ? functions.when(column.isNotNull(), functions.array(single.apply(column)))
        : single.apply(column);
  }

  /**
   * Returns the entry of an element the definitions describe at a node, other than one carried as
   * an attribute.
   */
  @Nonnull
  private static Optional<LayoutEntry> element(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nullable final FHIRDefinedType nodeType,
      final boolean isResource,
      @Nonnull final String name) {
    return node.entry(name)
        .filter(LayoutEntry::isElement)
        .filter(entry -> !isAttribute(nodeType, isResource, name));
  }

  /**
   * Returns whether a field of a primitive, as Spark's XML reader reads it, is one of the
   * attributes a primitive carries: its value or its id.
   *
   * @param name the name of the field
   * @return whether the field is the primitive's value or id
   */
  static boolean isPrimitiveAttribute(@Nonnull final String name) {
    return VALUE.equals(name) || ID.equals(name);
  }

  /**
   * Returns whether FHIR XML carries an element as an attribute: the id of anything but a resource,
   * and the url of an extension. Writing follows the same rule, so that what is written is read
   * back.
   *
   * @param nodeType the FHIR type of the element's parent, where it has one
   * @param isResource whether the parent is a resource
   * @param name the name of the element
   * @return whether the element is an attribute
   */
  static boolean isAttribute(
      @Nullable final FHIRDefinedType nodeType,
      final boolean isResource,
      @Nonnull final String name) {
    return ("id".equals(name) && !isResource)
        || ("url".equals(name) && FHIRDefinedType.EXTENSION.equals(nodeType));
  }

  /** Returns the FHIR type the definitions give an entry, or null where they give none. */
  @Nullable
  static FHIRDefinedType fhirType(@Nonnull final LayoutEntry entry) {
    return entry.getElement().flatMap(ElementDefinition::getFhirType).orElse(null);
  }

  @Nonnull
  private static StructField text(@Nonnull final String name) {
    return DataTypes.createStructField(name, DataTypes.StringType, true);
  }

  @Nonnull
  private static DataType rewrap(@Nonnull final DataType observed, @Nonnull final DataType inner) {
    return observed instanceof ArrayType ? DataTypes.createArrayType(inner, true) : inner;
  }
}
