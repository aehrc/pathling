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

import au.csiro.pathling.definition.DefinitionContext;
import au.csiro.pathling.definition.ElementDefinition;
import au.csiro.pathling.definition.NodeDefinition;
import au.csiro.pathling.definition.ResourceDefinition;
import au.csiro.pathling.schema.DefinitionCanonicalStructure;
import au.csiro.pathling.schema.LayoutEntry;
import au.csiro.pathling.schema.LayoutFields;
import au.csiro.pathling.schema.annotation.kinds.DecimalNumericKind;
import au.csiro.pathling.utilities.AnnotationNames;
import jakarta.annotation.Nonnull;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;

/**
 * Transforms FHIR JSON that has already been parsed into a dataset into this layout, and this
 * layout back into a dataset that serialises as FHIR JSON (R-008, decision 70).
 *
 * <p>Both directions are structured in and structured out: no text is read or written here, which
 * is what {@link FhirJsonReader} and {@link FhirJsonWriter} add. This class is not public, because
 * its input is the intermediate a JSON read infers, which a later reader may not produce (decision
 * 84). Types, cardinality, conventions and field order all come from the definitions, and the
 * schema of the input decides nothing but which elements the data populates (FR-008, FR-012). The
 * schema is fitted to the data because presence can only be known after seeing it.
 *
 * <p>The input to {@link #toLayout} is in the JSON data model: every element under its FHIR JSON
 * name, a structure as a structure, a repeating element as an array, and each primitive in the type
 * Spark's JSON reader infers for it or a lossless widening of that type (see {@link
 * PrimitiveConverters}). The reader has checked that schema against the definitions before it
 * reaches {@link #toLayout} (FR-003), so each declared element has a type and a shape the
 * definitions allow, and nothing here checks it again. Each primitive is converted with a safe
 * cast, so a value its stored type cannot hold becomes null, and a value of a parsed-text type is
 * stored as received, valid or not (FR-010, FR-012). Content the definitions do not describe has no
 * column in the layout, and is left out.
 *
 * <p>A primitive's id and extensions are stored in the metadata group beside it only where the
 * transformer is asked to store them (FR-003, ticket 17), and are otherwise left out, silently
 * (FR-016's exception 3). A group is stored in its own shape: an {@code id} and an {@code
 * extension} of the Extension type, either left out where the source carries none, and nothing else
 * the source's group holds. Beside a repeating primitive the groups are aligned with the values by
 * position, so a value that is null beside a group is kept as a null, and a primitive the source
 * carried only as its groups is stored as a value array of nulls, one for each group (decision 72).
 * Egress writes the group back out, as its id and extensions, wherever the stored data carries one,
 * whatever stored it.
 *
 * <p>Neither direction removes what is empty, and neither checks for it (decision 71), but for a
 * repeating primitive's null position that no metadata group with content backs, which FHIR JSON
 * forbids and egress therefore leaves out (FR-010b). Conformant input still leaves two kinds of
 * emptiness, both kept on purpose: a structure whose only content was a primitive's id and
 * extensions, which is an element that exists and is written as an empty object where the metadata
 * is not stored (decision 72), and a repeating primitive's positional null, which aligns with its
 * metadata group (decision 71's addendum). Anything else that holds nothing is assumed absent, such
 * as a structure whose every field is null in layout data from another producer. Where that is
 * broken the document written from the result is not conformant FHIR, because such an element is
 * written as an empty object rather than left out.
 *
 * <p>The whole transform is dataset operations over public Spark API. No FHIR object appears in a
 * per-row plan and no expression tree is authored by hand (FR-050, FR-051).
 */
final class ResourceTransformer {

  /** The name of the field a decimal is marked with, which no FHIR name can be. */
  @Nonnull private static final String DECIMAL_MARKER = "$decimal$";

  /** A marked decimal as the JSON writer writes it, capturing the number's text. */
  @Nonnull
  private static final String MARKED_DECIMAL = "\\{\"\\$decimal\\$\":\"(-?[0-9][0-9.eE+-]*)\"\\}";

  /**
   * A JSON number, which a decimal's text is written as where it is one. It is anchored at the very
   * start and end of the text, as {@code $} would also match before a final line terminator.
   */
  @Nonnull
  private static final String JSON_NUMBER = "\\A-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?\\z";

  /** The element of a Reference that holds the reference itself. */
  @Nonnull private static final String REFERENCE = "reference";

  @Nonnull private final DefinitionContext definitions;

  /** Whether ingest stores the ids and extensions of primitives, in their metadata groups. */
  private final boolean storePrimitiveMetadata;

  private ResourceTransformer(
      @Nonnull final DefinitionContext definitions, final boolean storePrimitiveMetadata) {
    this.definitions = definitions;
    this.storePrimitiveMetadata = storePrimitiveMetadata;
  }

  /**
   * Returns a transformer over a set of definitions, which leaves the ids and extensions of
   * primitives out of what it stores.
   *
   * @param definitions the definitions that types, cardinality and field order are taken from
   * @return the transformer
   */
  @Nonnull
  public static ResourceTransformer of(@Nonnull final DefinitionContext definitions) {
    return of(definitions, false);
  }

  /**
   * Returns a transformer over a set of definitions.
   *
   * @param definitions the definitions that types, cardinality and field order are taken from
   * @param storePrimitiveMetadata whether the ids and extensions of primitives are stored, in their
   *     metadata groups
   * @return the transformer
   */
  @Nonnull
  public static ResourceTransformer of(
      @Nonnull final DefinitionContext definitions, final boolean storePrimitiveMetadata) {
    return new ResourceTransformer(definitions, storePrimitiveMetadata);
  }

  /**
   * Transforms FHIR JSON parsed into a dataset into this layout.
   *
   * <p>One walk over the definitions builds every column, and the stored schema is whatever those
   * columns produce: it is never constructed, so it cannot disagree with what is written (decision
   * 68). The schema of the source is threaded through the walk and decides presence alone. An
   * element appears where the source carried it, and a structure appears only where some element
   * beneath it does (FR-011). What the source carries and this layout does not store is left out.
   *
   * @param resourceType the type of the resources the source carries
   * @param source the resources, in the JSON data model
   * @return the resources, in this layout
   * @throws IllegalArgumentException if the type is {@code Bundle} or is not a resource type
   */
  @Nonnull
  public Dataset<Row> toLayout(
      @Nonnull final String resourceType, @Nonnull final Dataset<Row> source) {
    return source.select(
        layoutFields(resourceType, source.schema(), functions::col, UnaryOperator.identity()));
  }

  /**
   * Transforms resources held as a structure in the JSON data model into this layout, as {@link
   * #toLayout(String, Dataset)} does for a dataset of them, returning the columns that method would
   * select. It serves the routes that build the JSON data model themselves, from another format or
   * from the resources of a bundle (ticket 32). The structure is best a column of its own, computed
   * in a projection before these columns are selected, so that it is planned once rather than
   * within every column.
   *
   * <p>Every stored {@code Reference.reference} is passed through a function, which is how a bundle
   * route resolves the references between the bundle's entries on the columns the definitions type
   * as references, and nowhere else (decision 83, FR-062). An element of another type that happens
   * to be named {@code reference} is not passed through it.
   *
   * @param resourceType the type of the resources
   * @param observed the type of the structure, which decides presence alone
   * @param source the structure
   * @param references the function every stored reference is passed through
   * @return the columns of the resources, in this layout
   * @throws IllegalArgumentException if the type is {@code Bundle} or is not a resource type
   */
  @Nonnull
  Column[] toLayout(
      @Nonnull final String resourceType,
      @Nonnull final StructType observed,
      @Nonnull final Column source,
      @Nonnull final UnaryOperator<Column> references) {
    return layoutFields(resourceType, observed, source::getField, references);
  }

  /** Returns the stored columns of a resource whose fields are reached through a function. */
  @Nonnull
  private Column[] layoutFields(
      @Nonnull final String resourceType,
      @Nonnull final StructType observed,
      @Nonnull final Function<String, Column> fields,
      @Nonnull final UnaryOperator<Column> references) {
    requireStorable(resourceType);
    final DefinitionCanonicalStructure canonical =
        DefinitionCanonicalStructure.forResource(definitions, resourceType);
    return canonical.entries().stream()
        .map(entry -> resourceField(canonical, entry, observed, resourceType, fields, references))
        .flatMap(Optional::stream)
        .toArray(Column[]::new);
  }

  /**
   * Refuses a resource type that may not be stored, which every read asks before it infers a schema
   * and {@link #toLayout} asks again (FR-007).
   *
   * @param resourceType the resource type to check
   * @return the definition of the resource type, which the schema a read infers is checked against
   * @throws IllegalArgumentException if the type is {@code Bundle} or is not a resource type
   */
  @Nonnull
  ResourceDefinition requireStorable(@Nonnull final String resourceType) {
    return StorableResourceType.require(definitions, resourceType);
  }

  /**
   * Returns the shape in the JSON data model that a schema in this layout gives the resources of
   * one type, which is what a read with that schema parses them with (research R2). The schema's
   * field order is kept. Each primitive takes the type it is stored as, but for a base64Binary,
   * which JSON carries as text. An annotation is left out, as is a metadata group that holds
   * nothing else, and so is a field the definitions do not describe.
   *
   * @param resourceType the type of the resources the schema describes
   * @param schema the schema, in this layout
   * @return the shape
   * @throws IllegalArgumentException if the type is {@code Bundle} or is not a resource type
   */
  @Nonnull
  StructType observedShape(@Nonnull final String resourceType, @Nonnull final StructType schema) {
    requireStorable(resourceType);
    return observedStructure(
        DefinitionCanonicalStructure.forResource(definitions, resourceType), schema);
  }

  /** Returns the shape of one structure of a schema in the JSON data model. */
  @Nonnull
  private static StructType observedStructure(
      @Nonnull final DefinitionCanonicalStructure node, @Nonnull final StructType schema) {
    return DataTypes.createStructType(
        Stream.of(schema.fields())
            .filter(field -> !AnnotationNames.isAnnotation(field.name()))
            .flatMap(
                field ->
                    node
                        .entry(field.name())
                        .flatMap(entry -> observedType(node, entry, field.dataType()))
                        .map(type -> DataTypes.createStructField(field.name(), type, true))
                        .stream())
            .toList());
  }

  /**
   * Returns the shape of one field of a schema in the JSON data model, as an array where the schema
   * gives it as one, or empty where nothing of it is parsed.
   */
  @Nonnull
  private static Optional<DataType> observedType(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final DataType given) {
    if (entry.isResourceType()) {
      return Optional.of(DataTypes.StringType);
    }
    final DataType value = elementTypeOf(given);
    final Optional<DataType> single;
    if (entry.isMetadataGroup()) {
      single =
          Optional.of(value)
              .filter(StructType.class::isInstance)
              .flatMap(group -> observedGroup(node, (StructType) group));
    } else if (entry.isElement()) {
      single =
          entry
              .primitiveType()
              .<DataType>map(
                  type -> {
                    final DataType stored = converter(type).getStored();
                    return DataTypes.BinaryType.equals(stored) ? DataTypes.StringType : stored;
                  })
              .or(
                  () ->
                      Optional.of(value)
                          .filter(StructType.class::isInstance)
                          .flatMap(
                              structure ->
                                  node.elementStructure(entry)
                                      .map(
                                          child ->
                                              observedStructure(child, (StructType) structure))));
    } else {
      single = Optional.empty();
    }
    return single.map(
        type -> given instanceof ArrayType ? DataTypes.createArrayType(type, true) : type);
  }

  /**
   * Returns the shape of a metadata group in the JSON data model, its id and its extensions, or
   * empty where it holds neither.
   */
  @Nonnull
  private static Optional<DataType> observedGroup(
      @Nonnull final DefinitionCanonicalStructure node, @Nonnull final StructType group) {
    final List<StructField> fields =
        Stream.of(group.fields())
            .flatMap(
                field ->
                    (switch (field.name()) {
                          case LayoutFields.METADATA_GROUP_ID ->
                              Optional.<DataType>of(DataTypes.StringType);
                          case LayoutFields.METADATA_GROUP_EXTENSION ->
                              MetadataGroups.extensionEntry(node)
                                  .flatMap(entry -> observedType(node, entry, field.dataType()));
                          default -> Optional.<DataType>empty();
                        })
                            .map(type -> DataTypes.createStructField(field.name(), type, true))
                            .stream())
            .toList();
    return fields.isEmpty() ? Optional.empty() : Optional.of(DataTypes.createStructType(fields));
  }

  /**
   * Transforms resources in this layout into the dataset the JSON writer serialises as FHIR JSON,
   * one top-level column per field of the document (FR-016, FR-019).
   *
   * <p>The definitions are consulted rather than the schema alone, because the schema cannot say
   * what a column means: a decimal and a code are both text in the layout, and only one of them is
   * a number in the document. A structure that is null in the layout is returned as a null, so that
   * an absent element is not rebuilt as a present one; nothing else is examined, and what is empty
   * is written as it stands (decision 71). Leaving out the fields that are null is the writer's
   * part.
   *
   * <p>The result is for serialising and not for storing. A decimal is returned marked, for {@link
   * #unmarkDecimals} to write it by FR-010a's rule, so a copy written to Parquet would hold the
   * marker.
   *
   * <p>Annotations are left out, because they are this layout's own material and no part of FHIR. A
   * metadata group is written as the id and extensions it holds, without its annotations, and is
   * left out where it holds neither, as a group the annotation step added for its annotations alone
   * does. A repeating primitive's value array keeps a null position only where a group with content
   * is written beside it (FR-010b), and is left out where it holds nothing but nulls, as the source
   * of a primitive carried only as its groups had no value array (decision 72).
   *
   * @param resourceType the type of the resources the dataset carries
   * @param stored the resources, in this layout
   * @return the resources, in the JSON data model
   */
  @Nonnull
  public Dataset<Row> toJsonShape(
      @Nonnull final String resourceType, @Nonnull final Dataset<Row> stored) {
    final DefinitionCanonicalStructure canonical =
        DefinitionCanonicalStructure.forResource(definitions, resourceType);
    return stored.select(egressFields(canonical, stored.schema(), functions::col, false));
  }

  /**
   * Transforms the values of one element, in this layout, into what the JSON writer serialises as
   * FHIR JSON, as {@link #toJsonShape} does for a resource (T100j).
   *
   * <p>The values are a structure, or an array of them, of the type the definition describes. A
   * field the definition does not describe is left out rather than refused, because a value
   * computed by a query can carry fields of its own beside the elements: the scale and canonical
   * form of a quantity the engine builds, or a field identifier of the previous layout. Which
   * fields are written is decided by the definition, never by a field's name. A decimal is marked,
   * as a resource's is, for {@link #unmarkDecimals} to write it.
   *
   * @param element the definition of the element
   * @param stored the values
   * @param type the type of the values, a structure or an array of them
   * @return the values, in the JSON data model
   * @throws IllegalArgumentException if the type is neither a structure nor an array of them
   */
  @Nonnull
  static Column elementToJsonShape(
      @Nonnull final NodeDefinition element,
      @Nonnull final Column stored,
      @Nonnull final DataType type) {
    final DefinitionCanonicalStructure node = DefinitionCanonicalStructure.of(element, false);
    return elementValue(node, stored, type);
  }

  @Nonnull
  private static Column elementValue(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final Column stored,
      @Nonnull final DataType type) {
    if (type instanceof final ArrayType array) {
      return functions.transform(stored, value -> elementValue(node, value, array.elementType()));
    }
    if (type instanceof final StructType structure) {
      return functions.when(
          stored.isNotNull(),
          functions.struct(egressFields(node, structure, stored::getField, true)));
    }
    throw new IllegalArgumentException(
        "Expected a structure, or an array of structures, but the values are: "
            + type.simpleString());
  }

  /**
   * Returns the column for one field of a resource, or empty where nothing is stored for it. The
   * field naming the resource type has no element behind it, so it is the one field taken from the
   * source without consulting a definition, and it falls back to the type the caller named where a
   * source omits it.
   */
  @Nonnull
  private Optional<Column> resourceField(
      @Nonnull final DefinitionCanonicalStructure canonical,
      @Nonnull final LayoutEntry entry,
      @Nonnull final StructType observed,
      @Nonnull final String resourceType,
      @Nonnull final Function<String, Column> fields,
      @Nonnull final UnaryOperator<Column> references) {
    if (entry.isResourceType()) {
      final Column column =
          fieldOf(observed, entry.getName())
              .map(unused -> fields.apply(entry.getName()).cast(DataTypes.StringType))
              .orElseGet(() -> functions.lit(resourceType));
      return Optional.of(column.alias(entry.getName()));
    }
    return field(canonical, entry, observed, references, false).map(stored -> stored.apply(fields));
  }

  /**
   * Plans the column for one field of a structure, or returns empty where nothing is stored for it.
   * What is planned is a function from the way a node's fields are reached in the source to the
   * column, so that the same plan serves a field of the resource, of a structure and of each value
   * of an array.
   *
   * <p>The plan depends on the schema alone, so it is made once for every row. Annotations are
   * never stored here, and a metadata group only where the transformer stores primitive metadata.
   * An element the source did not carry does not appear. A primitive the source carried only as its
   * metadata group is stored as a null of its declared type, so that the element holding it stays
   * present.
   *
   * @param node the canonical structure of the node carrying the field
   * @param entry the field
   * @param observed the structure the source was read with at this node
   */
  @Nonnull
  private Optional<Function<Function<String, Column>, Column>> field(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final StructType observed,
      @Nonnull final UnaryOperator<Column> references,
      final boolean inReference) {
    if (entry.isMetadataGroup()) {
      return storePrimitiveMetadata
          ? metadataGroup(node, entry, observed, references)
          : Optional.empty();
    }
    if (!entry.isElement()) {
      return Optional.empty();
    }
    final String name = entry.getName();
    // The reference of a Reference is the one field a bundle's resolution applies to.
    final UnaryOperator<Column> resolution =
        inReference && REFERENCE.equals(name) ? references : UnaryOperator.identity();
    final Optional<Function<Function<String, Column>, Column>> placeholders =
        placeholders(node, entry, observed, references);
    return fieldOf(observed, name)
        .flatMap(
            from ->
                value(node, entry, from.dataType(), references)
                    .<Function<Function<String, Column>, Column>>map(
                        stored -> fields -> resolution.apply(stored.apply(fields.apply(name)))))
        .map(
            stored ->
                placeholders
                    .<Function<Function<String, Column>, Column>>map(
                        nulls ->
                            fields -> functions.coalesce(stored.apply(fields), nulls.apply(fields)))
                    .orElse(stored))
        .or(() -> placeholders.or(() -> metadataOnly(entry, observed)))
        .map(stored -> fields -> stored.apply(fields).alias(name));
  }

  /**
   * Plans the value array of positional nulls that a repeating primitive takes in a row whose
   * source carried it only as its groups, or returns empty where the groups are not stored, which
   * includes where the source carried none that {@link #metadataGroup} stores (decision 72).
   *
   * <p>The array holds one null for each group, so that the values and the groups stay aligned by
   * position. It stands in for the value array wherever the source carried none, row by row, which
   * is why it is planned whether or not the source carried the value array in another row.
   */
  @Nonnull
  private Optional<Function<Function<String, Column>, Column>> placeholders(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final StructType observed,
      @Nonnull final UnaryOperator<Column> references) {
    if (!storePrimitiveMetadata || !entry.isRepeating()) {
      return Optional.empty();
    }
    final String group = LayoutFields.metadataGroupName(entry.getName());
    // The nulls are planned exactly where the groups are, so that neither is stored without the
    // other.
    return entry
        .primitiveType()
        .filter(
            type ->
                node.entry(group)
                    .flatMap(stored -> metadataGroup(node, stored, observed, references))
                    .isPresent())
        .map(type -> functions.lit(null).cast(converter(type).getStored()))
        .map(typedNull -> fields -> functions.transform(fields.apply(group), unused -> typedNull));
  }

  /**
   * Plans the stored metadata group of a primitive, or returns empty where the source carried none
   * in the shape FHIR gives it, or carried one holding neither an id nor extensions.
   *
   * <p>What the group holds is checked against its own shape, and nothing is reported (FR-018): an
   * {@code id}, stored as text, and an {@code extension}, stored as the Extension type is wherever
   * it occurs, references within it resolved as any other's are. Anything else the source's group
   * holds is not stored. The annotations of the group are the annotation step's, which adds them
   * after these fields (decision 135, part 4).
   */
  @Nonnull
  private Optional<Function<Function<String, Column>, Column>> metadataGroup(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final StructType observed,
      @Nonnull final UnaryOperator<Column> references) {
    final String name = entry.getName();
    return fieldOf(observed, name)
        .filter(field -> MetadataGroups.isGroupShape(entry.isRepeating(), field.dataType()))
        .flatMap(
            field ->
                groupValue(node, (StructType) elementTypeOf(field.dataType()), references)
                    .map(
                        single ->
                            entry.isRepeating()
                                ? (Function<Column, Column>)
                                    source -> functions.transform(source, single::apply)
                                : single))
        .map(stored -> fields -> stored.apply(fields.apply(name)).alias(name));
  }

  /** Plans the stored value of one metadata group, or returns empty where it holds nothing. */
  @Nonnull
  private Optional<Function<Column, Column>> groupValue(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final StructType group,
      @Nonnull final UnaryOperator<Column> references) {
    final List<Function<Column, Column>> fields = new ArrayList<>();
    if (fieldOf(group, LayoutFields.METADATA_GROUP_ID).isPresent()) {
      fields.add(
          value ->
              value
                  .getField(LayoutFields.METADATA_GROUP_ID)
                  .cast(DataTypes.StringType)
                  .alias(LayoutFields.METADATA_GROUP_ID));
    }
    fieldOf(group, LayoutFields.METADATA_GROUP_EXTENSION)
        .flatMap(
            field ->
                MetadataGroups.extensionEntry(node)
                    .flatMap(entry -> value(node, entry, field.dataType(), references)))
        .ifPresent(
            stored ->
                fields.add(
                    value ->
                        stored
                            .apply(value.getField(LayoutFields.METADATA_GROUP_EXTENSION))
                            .alias(LayoutFields.METADATA_GROUP_EXTENSION)));
    if (fields.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(
        value ->
            functions.when(
                value.isNotNull(),
                functions.struct(
                    fields.stream().map(stored -> stored.apply(value)).toArray(Column[]::new))));
  }

  /**
   * Plans a null of the type the definitions give a primitive the source carried only as its id and
   * extensions, or returns empty where the source carried no metadata group for it.
   *
   * <p>Whether or not the metadata group is stored, the element it belongs to exists, and a
   * structure holding nothing else is an element that exists too. Storing the primitive as a null
   * keeps that structure present whatever other conformant documents the input holds (decision 72).
   * For a singular primitive this is what the released encoder stores. For a repeating one it is
   * not, because the parser the released encoder reads through discards an {@code _x} array with no
   * {@code x} array beside it; the layout keeps the element, as FHIR does. Where the groups are
   * stored, a repeating primitive takes the positional nulls of {@link #placeholders} instead, and
   * this null array is what it takes where they are not.
   */
  @Nonnull
  private static Optional<Function<Function<String, Column>, Column>> metadataOnly(
      @Nonnull final LayoutEntry entry, @Nonnull final StructType observed) {
    return entry
        .primitiveType()
        .filter(
            type -> fieldOf(observed, LayoutFields.metadataGroupName(entry.getName())).isPresent())
        .map(type -> absent(entry, type))
        .map(column -> fields -> column);
  }

  /**
   * Plans the stored value of an element the source carried in the shape the definitions declare,
   * descending through an array where the element repeats.
   */
  @Nonnull
  private Optional<Function<Column, Column>> value(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final DataType observed,
      @Nonnull final UnaryOperator<Column> references) {
    final DataType observedValue = elementTypeOf(observed);
    final boolean reference =
        entry
            .getElement()
            .flatMap(ElementDefinition::getFhirType)
            .filter(FHIRDefinedType.REFERENCE::equals)
            .isPresent();
    final Optional<Function<Column, Column>> single =
        entry
            .primitiveType()
            .<Function<Column, Column>>map(type -> value -> converter(type).ingest(value))
            .or(
                () ->
                    structure(
                        node.elementStructure(entry).orElseThrow(),
                        (StructType) observedValue,
                        references,
                        reference));
    return entry.isRepeating()
        ? single.map(stored -> source -> functions.transform(source, stored::apply))
        : single;
  }

  /**
   * Plans the stored value of one value of a complex element, or returns empty where no element
   * beneath it is stored, in which case the element does not appear either (FR-011).
   *
   * <p>A structure the source did not carry in a given row stays absent rather than becoming a
   * structure of nulls, which is what the round trip needs of it.
   */
  @Nonnull
  private Optional<Function<Column, Column>> structure(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final StructType observed,
      @Nonnull final UnaryOperator<Column> references,
      final boolean inReference) {
    final List<Function<Function<String, Column>, Column>> fields =
        node.entries().stream()
            .map(entry -> field(node, entry, observed, references, inReference))
            .flatMap(Optional::stream)
            .toList();
    if (fields.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(
        value ->
            functions.when(
                value.isNotNull(),
                functions.struct(
                    fields.stream()
                        .map(stored -> stored.apply(value::getField))
                        .toArray(Column[]::new))));
  }

  /**
   * Returns a null of the type the definitions give a primitive, as an array of it where the
   * primitive repeats.
   */
  @Nonnull
  private static Column absent(
      @Nonnull final LayoutEntry entry, @Nonnull final FHIRDefinedType type) {
    final Column value = functions.lit(null).cast(converter(type).getStored());
    return functions.when(
        functions.lit(false), entry.isRepeating() ? functions.array(value) : value);
  }

  @Nonnull
  private static PrimitiveConverter converter(@Nonnull final FHIRDefinedType type) {
    return PrimitiveConverters.forType(type)
        .orElseThrow(() -> new IllegalStateException("No converter for primitive type: " + type));
  }

  /**
   * Returns the fields of one structure of the document, in the order the layout stores them. An
   * annotation is left out, one Pathling does not define included, because annotations belong to
   * this layout and not to FHIR (decision 135). Any other field the definitions do not describe is
   * refused, or, for an element, left out.
   */
  @Nonnull
  private static Column[] egressFields(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final StructType schema,
      @Nonnull final Function<String, Column> source,
      final boolean forElement) {
    return Stream.of(schema.fields())
        .filter(field -> !AnnotationNames.isAnnotation(field.name()))
        .filter(field -> !forElement || node.entry(field.name()).isPresent())
        .flatMap(field -> egressField(node, schema, field, source, forElement).stream())
        .toArray(Column[]::new);
  }

  /** Returns the value of one field of the document, or empty where it is not written at all. */
  @Nonnull
  private static Optional<Column> egressField(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final StructType schema,
      @Nonnull final StructField field,
      @Nonnull final Function<String, Column> source,
      final boolean forElement) {
    final LayoutEntry entry = storedEntry(node, field);
    final Column stored = source.apply(field.name());
    if (entry.isResourceType()) {
      return Optional.of(stored.alias(field.name()));
    }
    if (entry.isMetadataGroup()) {
      final String primitive = field.name().substring(LayoutFields.METADATA_GROUP_PREFIX.length());
      return egressGroup(node, stored, field.dataType(), forElement)
          .map(group -> writtenPrimitivePositions(node, schema, primitive, source, group))
          .map(group -> group.alias(field.name()));
    }
    if (!entry.isElement()) {
      return Optional.empty();
    }
    final Column value =
        writtenPrimitivePositions(
            node,
            schema,
            field.name(),
            source,
            egressValue(node, entry, stored, field.dataType(), forElement));
    // A value array beside groups that hold metadata is left out where it holds only nulls, which
    // is what a source carrying the primitive only as its groups had (decision 72).
    final boolean besideGroups =
        entry.primitiveType().isPresent()
            && field.dataType() instanceof ArrayType
            && fieldOf(schema, LayoutFields.metadataGroupName(field.name()))
                .filter(group -> MetadataGroups.holdsMetadata(group.dataType()))
                .isPresent();
    return Optional.of(
        (besideGroups ? functions.when(functions.exists(value, Column::isNotNull), value) : value)
            .alias(field.name()));
  }

  /**
   * Leaves out of the value array of a repeating primitive, and out of the array of its metadata
   * groups, each position where no value is written and no group with content is written beside it.
   * FHIR JSON allows a null in a primitive's array only where its {@code _} array has content at
   * that position, and the two arrays lose the position together, so that they stay aligned. Such a
   * null is a stored one, such as an invalid integer that ingest stored as null, or a decimal that
   * is not written (FR-010a, FR-010b). An array the rule empties is left out. The array of any
   * other field is returned as it is.
   */
  @Nonnull
  private static Column writtenPrimitivePositions(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final StructType schema,
      @Nonnull final String name,
      @Nonnull final Function<String, Column> source,
      @Nonnull final Column array) {
    final Optional<FHIRDefinedType> repeatingPrimitive =
        node.entry(name)
            .filter(LayoutEntry::isRepeating)
            .flatMap(LayoutEntry::primitiveType)
            .filter(type -> fieldOf(schema, name).isPresent());
    if (repeatingPrimitive.isEmpty()) {
      return array;
    }
    final Optional<StructType> group =
        fieldOf(schema, LayoutFields.metadataGroupName(name))
            .map(StructField::dataType)
            .filter(type -> type instanceof ArrayType && MetadataGroups.holdsMetadata(type))
            .map(type -> (StructType) elementTypeOf(type));
    final Column kept =
        functions.filter(
            array,
            (unused, index) -> {
              final Column written =
                  writtenPrimitive(
                          repeatingPrimitive.orElseThrow(),
                          functions.get(source.apply(name), index))
                      .isNotNull();
              return group
                  .map(
                      type ->
                          written.or(
                              MetadataGroups.hasContent(
                                  type,
                                  functions.get(
                                      source.apply(LayoutFields.metadataGroupName(name)), index))))
                  .orElse(written);
            });
    return functions.when(functions.size(kept).gt(0).or(functions.size(array).equalTo(0)), kept);
  }

  /**
   * Returns the value of a metadata group in the document, as the id and extensions it holds, or
   * empty where the stored group holds neither. A group holding neither in a given row, its
   * extensions empty or only nulls where it has them, is a null, and so is an array of groups
   * holding nothing but nulls, so that neither is written.
   */
  @Nonnull
  private static Optional<Column> egressGroup(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final Column stored,
      @Nonnull final DataType type,
      final boolean forElement) {
    if (!(elementTypeOf(type) instanceof final StructType group)
        || !MetadataGroups.holdsMetadata(type)) {
      return Optional.empty();
    }
    final List<Function<Column, Column>> fields = new ArrayList<>();
    if (fieldOf(group, LayoutFields.METADATA_GROUP_ID).isPresent()) {
      fields.add(
          value ->
              value.getField(LayoutFields.METADATA_GROUP_ID).alias(LayoutFields.METADATA_GROUP_ID));
    }
    fieldOf(group, LayoutFields.METADATA_GROUP_EXTENSION)
        .flatMap(
            extension ->
                MetadataGroups.extensionEntry(node)
                    .map(
                        entry ->
                            (Function<Column, Column>)
                                value ->
                                    egressValue(
                                            node,
                                            entry,
                                            value.getField(LayoutFields.METADATA_GROUP_EXTENSION),
                                            extension.dataType(),
                                            forElement)
                                        .alias(LayoutFields.METADATA_GROUP_EXTENSION)))
        .ifPresent(fields::add);
    final UnaryOperator<Column> single =
        value ->
            functions.when(
                MetadataGroups.hasContent(group, value),
                functions.struct(
                    fields.stream().map(build -> build.apply(value)).toArray(Column[]::new)));
    if (type instanceof ArrayType) {
      final Column groups = functions.transform(stored, single::apply);
      return Optional.of(functions.when(functions.exists(groups, Column::isNotNull), groups));
    }
    return Optional.of(single.apply(stored));
  }

  /**
   * Returns the value of one element of the document, descending through an array where the element
   * repeats.
   *
   * <p>A stored structure that is null is returned as a null, because rebuilding it from its fields
   * would otherwise make it present: a structure of nulls is what Spark builds from a null, and the
   * writer would render it as an empty object. Nothing beyond that is examined. A stored structure
   * whose every field is null, and a stored array holding a null or holding nothing, pass through
   * as they are (decision 71). A repeating primitive's positional nulls are among them on purpose,
   * because they align with its metadata group, until {@link #writtenPrimitivePositions} leaves out
   * those no group backs, and so is a structure whose only content was primitive metadata the
   * transformer did not store (decision 71's addendum).
   */
  @Nonnull
  private static Column egressValue(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final Column stored,
      @Nonnull final DataType type,
      final boolean forElement) {
    if (type instanceof final ArrayType array) {
      return functions.transform(
          stored, element -> egressValue(node, entry, element, array.elementType(), forElement));
    }
    final Optional<FHIRDefinedType> primitive = entry.primitiveType();
    if (primitive.isPresent()) {
      return writtenPrimitive(primitive.orElseThrow(), stored);
    }
    final DefinitionCanonicalStructure child = node.elementStructure(entry).orElseThrow();
    return functions.when(
        stored.isNotNull(),
        functions.struct(egressFields(child, (StructType) type, stored::getField, forElement)));
  }

  /** Returns what the JSON writer is given for one stored value of a primitive. */
  @Nonnull
  private static Column writtenPrimitive(
      @Nonnull final FHIRDefinedType type, @Nonnull final Column stored) {
    if (FHIRDefinedType.DECIMAL.equals(type)) {
      // A decimal leaves marked, so that it is written by one rule for resources and elements
      // alike (FR-010a).
      return markedDecimal(stored);
    }
    // The converter that stored the value says what the JSON writer is given for it, such as
    // base64Binary encoded again.
    return converter(type).egress(stored);
  }

  /**
   * Marks a decimal for {@link #unmarkDecimals} by FR-010a's rule, as a structure whose one field
   * has a name no FHIR element or extension can have. Text that is a JSON number is marked as
   * stored. Other text the safe decimal cast reads, the one that computes the numeric annotation,
   * is marked as the number it reads, without trailing zeros. Any other decimal is null, which the
   * JSON writer leaves out, so that the decimal's id and extensions are written without a value. In
   * an array it is a null position only where a group with content is written beside it, and is
   * otherwise left out by {@link #writtenPrimitivePositions}, its group with it.
   */
  @Nonnull
  private static Column markedDecimal(@Nonnull final Column stored) {
    final Column text = stored.cast(DataTypes.StringType);
    final Column read =
        functions.regexp_replace(
            DecimalNumericKind.annotate(text).cast(DataTypes.StringType),
            "(\\.[0-9]*[1-9])0+\\z|\\.0+\\z",
            "$1");
    final Column number = functions.when(text.rlike(JSON_NUMBER), text).otherwise(read);
    return functions.when(number.isNotNull(), functions.struct(number.alias(DECIMAL_MARKER)));
  }

  /**
   * Replaces each marked decimal in JSON text with the bare number of its marked text (FR-010a).
   * The match needs the quotes and braces the JSON writer puts around the marker's structure, which
   * the text of a string value cannot contain unescaped, so no other content of the document can
   * match it.
   *
   * @param json the JSON text, as the JSON writer wrote it
   * @return the JSON text, with every marked decimal a bare number
   */
  @Nonnull
  static Column unmarkDecimals(@Nonnull final Column json) {
    return functions.regexp_replace(json, MARKED_DECIMAL, "$1");
  }

  @Nonnull
  private static LayoutEntry storedEntry(
      @Nonnull final DefinitionCanonicalStructure node, @Nonnull final StructField field) {
    return node.entry(field.name())
        .orElseThrow(
            () ->
                new IllegalStateException(
                    "Stored field is not in the canonical structure: " + field.name()));
  }
}
