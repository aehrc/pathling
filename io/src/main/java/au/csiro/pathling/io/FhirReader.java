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
import au.csiro.pathling.schema.LayoutFields;
import au.csiro.pathling.schema.SchemaConfiguration;
import jakarta.annotation.Nonnull;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructType;

/**
 * Reads FHIR resources into this layout, as JSON or XML, as resources or as the bundles that carry
 * them (decision 84).
 *
 * <p>This is where every read begins. A reader for one format is obtained by name, {@link #json()}
 * or {@link #xml()}, or by media type, {@link #format(String)}:
 *
 * <pre>{@code
 * FhirReader reader = FhirReader.of(spark, definitions);
 * reader.json().read("Patient", "/data/Patient.ndjson");
 * reader.xml().read("Patient", documents);
 * reader.json().readBundles("Observation", bundles);
 * }</pre>
 *
 * <p>Every read gives its resources the layout column, {@code __pof_v1}, as the last field at their
 * root: a nullable boolean whose every value is null, which identifies the layout (ADR-0006,
 * FR-065). It is added whatever the schema is inferred from or defined as, and whatever the
 * annotation switches say, and a key of the same name in a document is content the definitions do
 * not describe.
 *
 * <p>How each format is parsed is not part of this API, and is free to change.
 */
public final class FhirReader {

  @Nonnull private final FhirJsonReader json;

  @Nonnull private final FhirXmlReader xml;

  @Nonnull private final DefinedSchemaLogic defined;

  private FhirReader(
      @Nonnull final FhirJsonReader json,
      @Nonnull final FhirXmlReader xml,
      @Nonnull final DefinedSchemaLogic defined) {
    this.json = json;
    this.xml = xml;
    this.defined = defined;
  }

  /**
   * Returns a reader that stores what it reads as the definitions describe, leaving the ids and
   * extensions of primitives out.
   *
   * @param spark the Spark session to read files with
   * @param definitions the definitions that types, cardinality and field order are taken from
   * @return the reader
   */
  @Nonnull
  public static FhirReader of(
      @Nonnull final SparkSession spark, @Nonnull final DefinitionContext definitions) {
    return of(spark, definitions, SchemaConfiguration.builder().build());
  }

  /**
   * Returns a reader that stores what it reads as the definitions describe, and stores the ids and
   * extensions of primitives where a configuration asks for them (FR-003). Only that one option of
   * the configuration concerns reading; its annotation options are the annotation step's.
   *
   * @param spark the Spark session to read files with
   * @param definitions the definitions that types, cardinality and field order are taken from
   * @param configuration the configuration of the stored schema
   * @return the reader
   */
  @Nonnull
  public static FhirReader of(
      @Nonnull final SparkSession spark,
      @Nonnull final DefinitionContext definitions,
      @Nonnull final SchemaConfiguration configuration) {
    final ResourceTransformer transformer =
        ResourceTransformer.of(definitions, configuration.isStorePrimitiveMetadata());
    final DefinedSchemaLogic defined = DefinedSchemaLogic.of(spark, definitions);
    return new FhirReader(
        new FhirJsonReader(spark, transformer, defined),
        new FhirXmlReader(spark, transformer, definitions, defined),
        defined);
  }

  /**
   * Returns the reader of FHIR JSON.
   *
   * @return the reader
   */
  @Nonnull
  public FhirJsonReader json() {
    return json;
  }

  /**
   * Returns the reader of FHIR XML.
   *
   * @return the reader
   */
  @Nonnull
  public FhirXmlReader xml() {
    return xml;
  }

  /**
   * Returns the schema a read with a schema defined up front gives, before annotation, computed
   * from the schema alone, so that no data is read and no Spark job runs: its base schema, every
   * field nullable and without metadata, in the defined field order, followed by the layout column.
   *
   * @param resourceType the type of the resources the schema describes
   * @param schema the schema, in this layout
   * @return the schema a read with it gives
   * @throws IllegalArgumentException if the type is {@code Bundle} or is not a resource type
   * @throws NonConformantSchemaException if the schema does not comply with the layout
   */
  @Nonnull
  public StructType layoutSchema(
      @Nonnull final String resourceType, @Nonnull final StructType schema) {
    return defined.layoutSchema(resourceType, schema);
  }

  /**
   * Returns the reader of the format a media type names, which is {@code application/fhir+json} or
   * {@code application/fhir+xml}.
   *
   * @param mediaType the media type
   * @return the reader
   * @throws IllegalArgumentException if the media type names neither format
   */
  @Nonnull
  public FhirFormatReader format(@Nonnull final String mediaType) {
    return FhirMediaType.select(mediaType, json, xml);
  }

  /**
   * Adds the layout column to resources read without a schema, as the last step of the read, after
   * the inferred schema has left out every field the documents do not populate, so that the column
   * is kept although it holds no value (FR-065). A read with a schema has the column from its
   * layout schema instead.
   *
   * @param resources the resources, in this layout
   * @return the resources, with the layout column last
   */
  @Nonnull
  static Dataset<Row> marked(@Nonnull final Dataset<Row> resources) {
    return resources.withColumn(
        LayoutFields.LAYOUT_COLUMN.name(),
        functions.lit(null).cast(LayoutFields.LAYOUT_COLUMN.dataType()));
  }
}
