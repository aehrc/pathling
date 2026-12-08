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
import jakarta.annotation.Nonnull;
import org.apache.spark.sql.types.StructType;

/**
 * Checks the schema a resource type is read with against the schema the definitions derive, from
 * the two schemas alone, so that no Spark job is run (FR-003). A schema that does not comply fails
 * with a {@link NonConformantSchemaException} naming the resource type, the path, what was expected
 * and what was found.
 *
 * <p>There are three rules, one for each kind of schema (data-model.md):
 *
 * <ul>
 *   <li>the layout rule, for stored and defined schemas: each primitive exactly at the type the
 *       layout stores it at, each element with the layout's cardinality and structure (FR-007);
 *   <li>the inferred-JSON rule: each primitive at a type Spark's JSON inference gives correctly
 *       encoded FHIR, each element with the definitions' cardinality and structure (FR-004);
 *   <li>the inferred-XML rule: structure only, every value being text (FR-005).
 * </ul>
 *
 * <p>Under every rule a field the definitions do not describe fails (FR-006, R40), apart from a
 * field whose name starts with {@code __}. An inferred schema drops {@code contained} and an inline
 * resource beneath an element declared as the abstract {@code Resource}, which are exceptions the
 * layout does not store (FR-002), and an XML schema drops namespace declarations.
 *
 * <p>Any schema may hold any subset of the fields it may hold. Nullability and field metadata are
 * not checked. The rules share one walk over the definitions with {@link SchemaCanonicalisation},
 * so that both raise the same messages.
 */
public final class SchemaCheck {

  private SchemaCheck() {}

  /**
   * Checks a stored or a defined schema by the layout rule (FR-007).
   *
   * <p>A structure that names a field more than once fails wherever it is found, inside an
   * annotation whose kind stores a structure too, even when {@code checkAnnotations} is false. Two
   * things are not looked inside: a field that is ignored, one whose name starts with {@code __}
   * but that no annotation defines; and, when {@code checkAnnotations} is false, an annotation
   * given as a structure where its kind stores a single value.
   *
   * @param resource the definition of the resource type the schema describes
   * @param schema the schema
   * @param checkAnnotations true for a stored schema, where a known annotation of the wrong type
   *     fails and a field whose name starts with {@code __} but that no annotation defines is
   *     ignored; false for a defined schema, whose annotation fields are all ignored
   * @throws NonConformantSchemaException if the schema does not comply
   */
  public static void layout(
      @Nonnull final ResourceDefinition resource,
      @Nonnull final StructType schema,
      final boolean checkAnnotations) {
    SchemaWalk.layout(resource, checkAnnotations).walk(schema);
  }

  /**
   * Checks a schema Spark inferred from FHIR JSON by the inferred-JSON rule (FR-004).
   *
   * @param resource the definition of the resource type the schema describes
   * @param inferred the inferred schema
   * @throws NonConformantSchemaException if the schema does not comply
   */
  public static void inferredJson(
      @Nonnull final ResourceDefinition resource, @Nonnull final StructType inferred) {
    SchemaWalk.inferredJson(resource).walk(inferred);
  }

  /**
   * Checks a schema Spark's XML reader inferred from FHIR XML by the inferred-XML rule, for
   * structure only: a singular element that occurs more than once fails, as do text where the
   * definitions give a complex type and an element or an attribute the definitions do not describe,
   * while a repeating element that occurs once passes (FR-005, R33, R40).
   *
   * @param resource the definition of the resource type the schema describes
   * @param inferred the inferred schema, in the shape of Spark's XML reader
   * @throws NonConformantSchemaException if the schema does not comply
   */
  public static void inferredXml(
      @Nonnull final ResourceDefinition resource, @Nonnull final StructType inferred) {
    SchemaWalk.walkXml(resource, inferred);
  }
}
