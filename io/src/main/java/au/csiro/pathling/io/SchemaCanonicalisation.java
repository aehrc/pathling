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

import au.csiro.pathling.definition.ResourceDefinition;
import au.csiro.pathling.schema.DefinitionCanonicalStructure;
import jakarta.annotation.Nonnull;
import org.apache.spark.sql.types.StructType;

/**
 * Puts a schema in this layout into canonical field order at every depth, the order an inferred
 * load gives (FR-027). It works on the schema alone, so no data is read and no job is run.
 *
 * <p>The order is the order of {@link DefinitionCanonicalStructure}: the resource type first, the
 * types of a choice in place, each metadata group after its primitive, and each annotation in the
 * place the annotation step puts it. A field keeps its nullability and its metadata, and an array
 * keeps whether it holds nulls. A field the definitions do not describe is dropped (#2881's
 * FR-027). A field whose type or cardinality contradicts the definitions is refused, as the layout
 * rule of {@link SchemaCheck} refuses it and with the same message, through the walk the two share,
 * and so is a structure that names a field more than once. Annotations are kept in their places,
 * whatever their types.
 */
final class SchemaCanonicalisation {

  private SchemaCanonicalisation() {}

  /**
   * Returns a schema in canonical field order at every depth.
   *
   * @param resource the definition of the resource type the schema describes, which the canonical
   *     order is taken from
   * @param schema the schema, in this layout
   * @return the schema in canonical order
   * @throws NonConformantSchemaException if a field contradicts the definitions in its type or
   *     cardinality, naming the type, the path of the field, what was expected and what was found,
   *     or if a structure names a field more than once
   */
  @Nonnull
  static StructType canonicalSchema(
      @Nonnull final ResourceDefinition resource, @Nonnull final StructType schema) {
    return SchemaWalk.canonicalising(resource).walk(schema);
  }
}
