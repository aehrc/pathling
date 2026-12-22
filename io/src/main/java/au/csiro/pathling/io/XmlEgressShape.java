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

import au.csiro.pathling.schema.DefinitionCanonicalStructure;
import au.csiro.pathling.schema.LayoutEntry;
import au.csiro.pathling.schema.LayoutFields;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.BinaryOperator;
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
 * Shapes resources stored in this layout into the structure Spark's XML writer writes as FHIR XML.
 *
 * <p>A primitive's value is written as its {@code value} attribute, and the id of an element and
 * the url of an extension as attributes too, by naming each with the underscore that marks an
 * attribute. Fields are written in the order they are stored, which is the order of the
 * definitions. A primitive's metadata group is written into the primitive's own element, as XML
 * carries it: its id as the {@code id} attribute beside {@code value}, and its extensions as {@code
 * extension} elements within. Beside a repeating primitive the values and the groups are paired by
 * position, so a value that is null beside a group holding metadata is written as an element
 * carrying the metadata alone, and the order of the elements keeps the alignment. The annotations
 * of the layout are not written, as they are not written to JSON.
 *
 * <p>What is written matches the previous writer, which converted the JSON writer's output with the
 * FHIR parser, but for a decimal, which is written as the text it is stored as, so that XML keeps
 * its lexical form from end to end. A position of a repeating element holding neither a value nor
 * metadata is left out, because XML has no way to write it and none is needed: XML pairs a value
 * with its metadata by element, not by a parallel array. base64Binary is encoded without line
 * breaks, and a structure that holds nothing is left out, which the writer leaves to {@link
 * XmlDocuments#finish}. A narrative is written as the text of its {@code div}, which {@link
 * XmlDocuments#finish} replaces with the markup the text holds.
 */
final class XmlEgressShape {

  private XmlEgressShape() {}

  /**
   * Returns the structure the XML writer writes a stored resource as.
   *
   * @param resource the canonical structure of the resource's type
   * @param stored the schema of the stored resources
   * @return the structure, with the FHIR namespace as an attribute of the root
   */
  @Nonnull
  static Column shape(
      @Nonnull final DefinitionCanonicalStructure resource, @Nonnull final StructType stored) {
    final List<Column> fields = new ArrayList<>();
    fields.add(
        functions.lit(XmlDocuments.FHIR_NAMESPACE).alias(XmlIngestShape.ATTRIBUTE + "xmlns"));
    fields.addAll(fields(resource, null, true, stored, functions::col));
    return functions.struct(fields.toArray(Column[]::new));
  }

  @Nonnull
  private static List<Column> fields(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nullable final FHIRDefinedType nodeType,
      final boolean isResource,
      @Nonnull final StructType stored,
      @Nonnull final Function<String, Column> source) {
    final List<Column> columns = new ArrayList<>();
    for (final StructField field : stored.fields()) {
      final Optional<LayoutEntry> found = node.entry(field.name());
      if (found.isEmpty() || !found.get().isElement()) {
        continue;
      }
      final LayoutEntry entry = found.get();
      final String name = entry.getName();
      final Column column = source.apply(name);
      final Optional<FHIRDefinedType> primitive = entry.primitiveType();
      if (XmlIngestShape.isAttribute(nodeType, isResource, name)) {
        // FHIR XML forbids an empty attribute value (https://hl7.org/fhir/R4/xml.html).
        columns.add(
            nonEmpty(column.cast(DataTypes.StringType)).alias(XmlIngestShape.ATTRIBUTE + name));
      } else if (primitive.filter(FHIRDefinedType.XHTML::equals).isPresent()) {
        // The narrative is written as the text of its div, which XmlDocuments.finish replaces with
        // the markup it holds. An empty one is left out, as it is from JSON.
        columns.add(nonEmpty(column).alias(name));
      } else if (primitive.isPresent()) {
        columns.add(
            primitive(node, entry, primitive.get(), stored, field.dataType(), column, source)
                .alias(name));
      } else {
        final DefinitionCanonicalStructure child = node.elementStructure(entry).orElseThrow();
        if (hasElements(child, (StructType) elementTypeOf(field.dataType()))) {
          columns.add(
              structure(child, XmlIngestShape.fhirType(entry), field.dataType(), column)
                  .alias(name));
        }
      }
    }
    return columns;
  }

  /**
   * Returns a primitive as the elements XML writes it as, its value paired with the id and
   * extensions of its metadata group where the stored data carries a group holding either.
   */
  @Nonnull
  private static Column primitive(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final FHIRDefinedType type,
      @Nonnull final StructType stored,
      @Nonnull final DataType valueType,
      @Nonnull final Column values,
      @Nonnull final Function<String, Column> source) {
    final String groupName = LayoutFields.metadataGroupName(entry.getName());
    final Optional<StructField> groupField =
        fieldOf(stored, groupName).filter(field -> MetadataGroups.holdsMetadata(field.dataType()));
    if (groupField.isEmpty()) {
      return each(
          valueType,
          values,
          received -> {
            final Column value = present(type, received);
            return functions.when(
                value.isNotNull(),
                functions.struct(text(type, value).alias(XmlIngestShape.ATTRIBUTE + "value")));
          });
    }
    final StructType group = (StructType) elementTypeOf(groupField.get().dataType());
    final Column groups = source.apply(groupName);
    final Optional<StructField> extension = fieldOf(group, LayoutFields.METADATA_GROUP_EXTENSION);
    final Optional<DefinitionCanonicalStructure> extensionStructure =
        MetadataGroups.extensionStructure(node, entry);
    // The extensions are written, and so count as content, only where their structure is known.
    final StructType written =
        extensionStructure.isPresent()
            ? group
            : new StructType(
                Stream.of(group.fields())
                    .filter(field -> !LayoutFields.METADATA_GROUP_EXTENSION.equals(field.name()))
                    .toArray(StructField[]::new));
    final BinaryOperator<Column> pair =
        (received, metadata) -> {
          final Column value = present(type, received);
          final List<Column> fields = new ArrayList<>();
          if (fieldOf(group, LayoutFields.METADATA_GROUP_ID).isPresent()) {
            fields.add(
                metadata
                    .getField(LayoutFields.METADATA_GROUP_ID)
                    .alias(XmlIngestShape.ATTRIBUTE + LayoutFields.METADATA_GROUP_ID));
          }
          fields.add(text(type, value).alias(XmlIngestShape.ATTRIBUTE + "value"));
          if (extension.isPresent() && extensionStructure.isPresent()) {
            fields.add(
                structure(
                        extensionStructure.get(),
                        FHIRDefinedType.EXTENSION,
                        extension.get().dataType(),
                        metadata.getField(LayoutFields.METADATA_GROUP_EXTENSION))
                    .alias(LayoutFields.METADATA_GROUP_EXTENSION));
          }
          return functions.when(
              value.isNotNull().or(MetadataGroups.hasContent(written, metadata)),
              functions.struct(fields.toArray(Column[]::new)));
        };
    if (!(valueType instanceof ArrayType)) {
      return pair.apply(values, groups);
    }
    // The values and the groups are paired by position. Where the values are missing, each group
    // is paired with a null, and a position past the end of the groups has none.
    final Column paired =
        functions.transform(
            functions.coalesce(
                values,
                functions.transform(
                    groups, unused -> functions.lit(null).cast(elementTypeOf(valueType)))),
            (value, index) -> pair.apply(value, functions.try_element_at(groups, index.plus(1))));
    return functions.filter(paired, Column::isNotNull);
  }

  /**
   * Returns a complex element as XML writes it, built from its stored form, each occurrence where
   * it repeats.
   */
  @Nonnull
  private static Column structure(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final FHIRDefinedType type,
      @Nonnull final DataType stored,
      @Nonnull final Column column) {
    final StructType inner = (StructType) elementTypeOf(stored);
    return each(
        stored,
        column,
        value ->
            functions.when(
                value.isNotNull(),
                functions.struct(
                    fields(node, type, false, inner, value::getField).toArray(Column[]::new))));
  }

  /** Returns whether a stored structure has any field that is written. */
  private static boolean hasElements(
      @Nonnull final DefinitionCanonicalStructure node, @Nonnull final StructType stored) {
    return Stream.of(stored.fields())
        .anyMatch(field -> node.entry(field.name()).filter(LayoutEntry::isElement).isPresent());
  }

  /** Applies a plan to a value, or to each value of an array, leaving the nulls of an array out. */
  @Nonnull
  private static Column each(
      @Nonnull final DataType stored,
      @Nonnull final Column column,
      @Nonnull final UnaryOperator<Column> single) {
    if (stored instanceof ArrayType) {
      return functions.filter(functions.transform(column, single::apply), Column::isNotNull);
    }
    return single.apply(column);
  }

  /**
   * Returns a stored value of a primitive, or null where it is an empty string, or a base64Binary
   * value of no bytes, which is written as one, since FHIR XML forbids an empty attribute value.
   *
   * @see <a href="https://hl7.org/fhir/R4/xml.html">XML Representation of Resources</a>
   */
  @Nonnull
  private static Column present(@Nonnull final FHIRDefinedType type, @Nonnull final Column value) {
    final boolean storedAsTextOrBytes =
        PrimitiveConverters.forType(type)
            .map(PrimitiveConverter::getStored)
            .filter(
                stored ->
                    stored.equals(DataTypes.StringType) || stored.equals(DataTypes.BinaryType))
            .isPresent();
    return storedAsTextOrBytes ? nonEmpty(value) : value;
  }

  /** Returns text or bytes, or null where there are none. */
  @Nonnull
  private static Column nonEmpty(@Nonnull final Column value) {
    return functions.when(functions.length(value).notEqual(functions.lit(0)), value);
  }

  /** Returns a primitive's value as the text of its {@code value} attribute. */
  @Nonnull
  private static Column text(@Nonnull final FHIRDefinedType type, @Nonnull final Column value) {
    // A base64Binary value is written as JSON writes it, and a boolean casts to its FHIR text.
    return type == FHIRDefinedType.BASE64BINARY
        ? PrimitiveConverters.forType(type).orElseThrow().egress(value)
        : value.cast(DataTypes.StringType);
  }
}
