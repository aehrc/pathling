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

import au.csiro.pathling.definition.DefinitionContext;
import jakarta.annotation.Nonnull;
import java.util.List;
import java.util.stream.Stream;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/**
 * Derives from a schema defined up front what a defined-schema read needs: the observed shape that
 * the ingest walk is given, and the layout schema the read returns (data-model.md).
 */
final class DefinedSchemaLogic {

  /** The type a batch parses an integer with, which holds any integer of at most 38 digits. */
  @Nonnull private static final DataType INTEGER_PARSE_TYPE = DataTypes.createDecimalType(38, 0);

  @Nonnull private final SparkSession spark;

  @Nonnull private final DefinitionContext definitions;

  @Nonnull private final ResourceTransformer transformer;

  private DefinedSchemaLogic(
      @Nonnull final SparkSession spark,
      @Nonnull final DefinitionContext definitions,
      @Nonnull final ResourceTransformer transformer) {
    this.spark = spark;
    this.definitions = definitions;
    this.transformer = transformer;
  }

  /**
   * Returns the logic over a session and a set of definitions.
   *
   * @param spark the session, over which the layout schema is computed without reading any data
   * @param definitions the definitions the layout is taken from
   * @return the logic
   */
  @Nonnull
  static DefinedSchemaLogic of(
      @Nonnull final SparkSession spark, @Nonnull final DefinitionContext definitions) {
    // A metadata group is stored where the observed shape has one, which is where the schema does.
    return new DefinedSchemaLogic(spark, definitions, ResourceTransformer.of(definitions, true));
  }

  /**
   * Returns the transformer a read with a schema stores resources with, which keeps a metadata
   * group where the schema has one and drops it where the schema has none, whatever the reader's
   * configuration says.
   *
   * @return the transformer
   */
  @Nonnull
  ResourceTransformer transformer() {
    return transformer;
  }

  /**
   * Returns the JSON-model shape that the ingest walk is given for a schema: its annotation fields
   * dropped, and each leaf typed as the ingest converters read it. The schema is first checked by
   * the layout rule, so that a schema that does not comply fails every defined read before anything
   * is read (FR-007).
   *
   * @param resourceType the type of the resources the schema describes
   * @param schema the schema, in this layout
   * @return the observed shape
   * @throws IllegalArgumentException if the type is {@code Bundle} or is not a resource type
   * @throws NonConformantSchemaException if the schema does not comply with the layout
   */
  @Nonnull
  StructType observedShape(@Nonnull final String resourceType, @Nonnull final StructType schema) {
    // A defined schema's annotation fields are all ignored, since annotations follow the
    // configuration (FR-007).
    SchemaCheck.layout(StorableResourceType.require(definitions, resourceType), schema, false);
    return transformer.observedShape(resourceType, schema);
  }

  /**
   * Returns the shape a batch is parsed with, once its input has passed the check a read without a
   * schema makes: the observed shape with each integer parsed as a decimal of scale 0. The check
   * has shown that every such value is a JSON integer of at most 38 digits, so the decimal holds it
   * exactly, and a value its stored type cannot hold is then absent, as in a read without a schema,
   * rather than failing the parse. A stream is parsed with the observed shape itself, since a
   * fraction would be rounded to fit the decimal (ADR-0010).
   *
   * @param observed the observed shape
   * @return the shape to parse a batch with
   */
  @Nonnull
  static StructType batchShape(@Nonnull final StructType observed) {
    return (StructType) widened(observed);
  }

  /** Returns a type with each integer in it replaced by a decimal of scale 0. */
  @Nonnull
  private static DataType widened(@Nonnull final DataType type) {
    if (type instanceof final StructType struct) {
      return DataTypes.createStructType(
          Stream.of(struct.fields())
              .map(
                  field ->
                      DataTypes.createStructField(
                          field.name(), widened(field.dataType()), field.nullable()))
              .toList());
    }
    if (type instanceof final ArrayType array) {
      return DataTypes.createArrayType(widened(array.elementType()), array.containsNull());
    }
    return DataTypes.IntegerType.equals(type) ? INTEGER_PARSE_TYPE : type;
  }

  /**
   * Returns the schema that a read with a schema returns before annotation: the output of the
   * ingest walk for the observed shape, in the schema's field order at every depth. It equals the
   * schema's base schema, with every field nullable and no field metadata (FR-008).
   *
   * @param resourceType the type of the resources the schema describes
   * @param schema the schema, in this layout
   * @return the layout schema
   * @throws NonConformantSchemaException if the schema does not comply with the layout
   */
  @Nonnull
  StructType layoutSchema(@Nonnull final String resourceType, @Nonnull final StructType schema) {
    final StructType observed = observedShape(resourceType, schema);
    // The walk over a frame with no rows gives its output schema without running a job, and the
    // observed shape holds the schema's fields in the schema's order.
    return Projection.project(
            transformer.toLayout(resourceType, spark.createDataFrame(List.<Row>of(), observed)),
            observed)
        .schema();
  }

  /**
   * Returns a schema in canonical field order at every depth, without reading any data (FR-027).
   *
   * @param resourceType the type of the resources the schema describes
   * @param schema the schema, in this layout
   * @return the schema in canonical order
   */
  @Nonnull
  StructType canonicalSchema(@Nonnull final String resourceType, @Nonnull final StructType schema) {
    return SchemaCanonicalisation.canonicalSchema(
        StorableResourceType.require(definitions, resourceType), schema);
  }
}
