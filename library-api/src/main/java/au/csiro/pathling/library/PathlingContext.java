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

package au.csiro.pathling.library;

import static au.csiro.pathling.io.TimestampStorage.OUTPUT_TIMESTAMP_TYPE;
import static au.csiro.pathling.io.TimestampStorage.TIMESTAMP_MICROS;
import static java.util.Objects.nonNull;

import au.csiro.pathling.PathlingVersion;
import au.csiro.pathling.config.EncodingConfiguration;
import au.csiro.pathling.config.FhirpathConfiguration;
import au.csiro.pathling.config.QueryConfiguration;
import au.csiro.pathling.config.TerminologyConfiguration;
import au.csiro.pathling.config.TerminologyMode;
import au.csiro.pathling.definition.fhir.FhirDefinitionContext;
import au.csiro.pathling.encoders.FhirEncoderBuilder;
import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.encoders.ResourceTypes;
import au.csiro.pathling.encoders.UnsupportedResourceError;
import au.csiro.pathling.fhirpath.evaluation.SingleInstanceEvaluationResult;
import au.csiro.pathling.fhirpath.evaluation.SingleInstanceEvaluator;
import au.csiro.pathling.io.Annotator;
import au.csiro.pathling.io.FhirReader;
import au.csiro.pathling.io.FhirWriter;
import au.csiro.pathling.io.SchemaSet;
import au.csiro.pathling.io.TimestampStorage;
import au.csiro.pathling.library.io.source.DataSourceBuilder;
import au.csiro.pathling.library.terminology.FhirImportOptions;
import au.csiro.pathling.library.terminology.TerminologyImportOptions;
import au.csiro.pathling.library.terminology.TerminologyRelationException;
import au.csiro.pathling.library.terminology.TerminologyRelations;
import au.csiro.pathling.schema.SchemaConfiguration;
import au.csiro.pathling.search.SearchColumnBuilder;
import au.csiro.pathling.sql.PathlingUdfConfigurer;
import au.csiro.pathling.sql.udf.TerminologyUdfRegistrar;
import au.csiro.pathling.terminology.DefaultTerminologyServiceFactory;
import au.csiro.pathling.terminology.TerminologyServiceFactory;
import au.csiro.pathling.terminology.local.LocalTerminologyServiceFactory;
import au.csiro.pathling.terminology.store.DenseIdOrder;
import au.csiro.pathling.terminology.store.FhirTerminologyImporter;
import au.csiro.pathling.terminology.store.SnomedRf2Importer;
import au.csiro.pathling.terminology.store.TerminologyStoreException;
import au.csiro.pathling.terminology.store.TerminologyStoreMigrator;
import au.csiro.pathling.terminology.store.TerminologyStoreReader;
import au.csiro.pathling.validation.ValidationUtils;
import au.csiro.pathling.views.ConstantDeclarationTypeAdapterFactory;
import au.csiro.pathling.views.StrictStringTypeAdapterFactory;
import ca.uhn.fhir.context.FhirContext;
import ca.uhn.fhir.context.FhirVersionEnum;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.instance.model.api.IBaseResource;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;
import scala.jdk.javaapi.OptionConverters;

/**
 * A class designed to provide access to selected Pathling functionality from a language library
 * context.
 *
 * @author Piotr Szul
 * @author John Grimes
 */
@Slf4j
public class PathlingContext {

  /**
   * The MIME type for FHIR JSON resources.
   *
   * @see <a href="https://www.hl7.org/fhir/json.html">FHIR JSON</a>
   */
  public static final String FHIR_JSON = "application/fhir+json";

  /**
   * The MIME type for FHIR XML resources.
   *
   * @see <a href="https://www.hl7.org/fhir/xml.html">FHIR XML</a>
   */
  public static final String FHIR_XML = "application/fhir+xml";

  /** The resource type that carries other resources, which is never stored as a type (FR-007). */
  @Nonnull private static final String BUNDLE = "Bundle";

  @Nonnull @Getter private final SparkSession spark;

  @Nonnull @Getter private final FhirEncoders fhirEncoders;

  @Nonnull @Getter private final TerminologyServiceFactory terminologyServiceFactory;

  @Nonnull @Getter private final QueryConfiguration queryConfiguration;

  /** Which annotations encoding stores, and what it does with those already present. */
  @Nonnull @Getter private final SchemaConfiguration schemaConfiguration;

  @Nonnull @Getter private final Gson gson;

  /** Reads resources given as text into the Parquet on FHIR layout. */
  @Nonnull private final FhirReader fhirReader;

  /** Writes resources stored in the Parquet on FHIR layout as text. */
  @Nonnull private final FhirWriter fhirWriter;

  /** Stores the annotations of resources in the Parquet on FHIR layout. */
  @Nonnull private final Annotator annotator;

  /**
   * Creates a new PathlingContext with the specified configuration.
   *
   * @param spark the Spark session to use
   * @param fhirEncoders the FHIR encoders to use
   * @param terminologyServiceFactory the terminology service factory to use
   * @param queryConfiguration the query configuration to use
   * @param schemaConfiguration the schema configuration to use
   */
  private PathlingContext(
      @Nonnull final SparkSession spark,
      @Nonnull final FhirEncoders fhirEncoders,
      @Nonnull final TerminologyServiceFactory terminologyServiceFactory,
      @Nonnull final QueryConfiguration queryConfiguration,
      @Nonnull final SchemaConfiguration schemaConfiguration) {
    requireLegacySizeOfNullDisabled(spark);
    warnUnlessTimestampsInMicros(spark, schemaConfiguration);
    this.spark = spark;
    this.fhirEncoders = fhirEncoders;
    this.terminologyServiceFactory = terminologyServiceFactory;
    this.queryConfiguration = queryConfiguration;
    this.schemaConfiguration = schemaConfiguration;
    TerminologyUdfRegistrar.registerUdfs(spark, terminologyServiceFactory);
    PathlingUdfConfigurer.registerUdfs(spark);
    gson = buildGson();
    final FhirDefinitionContext definitions = FhirDefinitionContext.of(fhirEncoders.getContext());
    fhirReader = FhirReader.of(spark, definitions, schemaConfiguration);
    fhirWriter = FhirWriter.of(definitions);
    annotator = Annotator.of(definitions, schemaConfiguration);
  }

  /**
   * Verifies that {@code spark.sql.legacy.sizeOfNull} is disabled. Several FHIRPath cardinality
   * helpers — notably {@code count()}, {@code isEmpty()}, and {@code toBoolean()} on array operands
   * — depend on Spark's 3.0+ default of {@code size(null) = null}, which {@code coalesce} then maps
   * to the appropriate empty-collection answer. Toggling the legacy flag back on returns {@code
   * size(null) = -1}, silently breaking those helpers; we fail fast at context creation rather than
   * producing wrong counts later.
   *
   * @param spark the Spark session to validate
   * @throws IllegalStateException if the legacy flag is enabled
   */
  private static void requireLegacySizeOfNullDisabled(@Nonnull final SparkSession spark) {
    final String value = spark.conf().get("spark.sql.legacy.sizeOfNull", "false");
    if (Boolean.parseBoolean(value)) {
      throw new IllegalStateException(
          "Pathling requires `spark.sql.legacy.sizeOfNull` to be `false` (the Spark 3.0+ default). "
              + "FHIRPath count() and isEmpty() rely on Spark's null-array semantics; with the "
              + "legacy flag enabled, these helpers return incorrect results on null inputs. "
              + "Either remove the override, or set "
              + "`spark.conf.set(\"spark.sql.legacy.sizeOfNull\", \"false\")` before constructing "
              + "the PathlingContext.");
    }
  }

  /**
   * Warns where a session writes timestamps to Parquet other than as {@code INT64} microseconds
   * adjusted to UTC, which is how Pathling stores the range annotations of a date (decision 138).
   * Pathling sets this on the sessions it builds, and never changes the setting of a session it is
   * given. A session that is not set so can query, but Pathling's Parquet, Delta and catalog sinks
   * refuse to write data that carries the range annotations from it. A context that does not add
   * the range annotations is not warned, as what it encodes carries none.
   *
   * @param spark the Spark session to check
   * @param schemaConfiguration the schema configuration, which says whether the range annotations
   *     are added
   */
  private static void warnUnlessTimestampsInMicros(
      @Nonnull final SparkSession spark, @Nonnull final SchemaConfiguration schemaConfiguration) {
    if (!schemaConfiguration.isEnableRangeAnnotation() || TimestampStorage.writesMicros(spark)) {
      return;
    }
    log.warn(
        "The Spark session {}, rather than as INT64 TIMESTAMP(MICROS), as Pathling stores the"
            + " range annotations of dates. Writing data that carries them to Parquet, Delta or a"
            + " catalog table will fail. To write it, set {} on the session.",
        TimestampStorage.describe(spark),
        TimestampStorage.REQUIRED_SETTING);
  }

  @Nonnull
  private static Gson buildGson() {
    final GsonBuilder builder = new GsonBuilder();
    builder.registerTypeAdapterFactory(new ConstantDeclarationTypeAdapterFactory());
    builder.registerTypeAdapterFactory(new StrictStringTypeAdapterFactory());
    return builder.create();
  }

  /**
   * Creates a {@link PathlingContext} with advanced configuration for testing purposes. This method
   * is internal and should not be used by library consumers but it needs to be public to be
   * accessible from other packages in the module.
   *
   * @param spark the Spark session to use
   * @param fhirEncoders the FHIR encoders to use
   * @param terminologyServiceFactory the terminology service factory to use
   * @return a new {@link PathlingContext} instance with default query and schema configuration
   */
  @Nonnull
  public static PathlingContext createInternal(
      @Nonnull final SparkSession spark,
      @Nonnull final FhirEncoders fhirEncoders,
      @Nonnull final TerminologyServiceFactory terminologyServiceFactory) {
    return new PathlingContext(
        spark,
        fhirEncoders,
        terminologyServiceFactory,
        QueryConfiguration.builder().build(),
        SchemaConfiguration.builder().build());
  }

  /** Builder for creating {@link PathlingContext} instances with configurable options. */
  public static class Builder {

    @Nullable private SparkSession spark;
    @Nullable private EncodingConfiguration encodingConfiguration;
    @Nullable private TerminologyConfiguration terminologyConfiguration;
    @Nullable private QueryConfiguration queryConfiguration;
    @Nullable private SchemaConfiguration schemaConfiguration;

    Builder() {}

    Builder(@Nullable final SparkSession spark) {
      this.spark = spark;
    }

    /**
     * Sets the Spark session for the context.
     *
     * @param spark the Spark session to use, or null to use a default Spark session
     * @return this builder
     */
    @Nonnull
    public Builder spark(@Nullable final SparkSession spark) {
      this.spark = spark;
      return this;
    }

    /**
     * Sets the encoding configuration for the context.
     *
     * @param encodingConfiguration the encoding configuration to use
     * @return this builder
     */
    @Nonnull
    public Builder encodingConfiguration(
        @Nonnull final EncodingConfiguration encodingConfiguration) {
      this.encodingConfiguration = encodingConfiguration;
      return this;
    }

    /**
     * Sets the terminology configuration for the context.
     *
     * @param terminologyConfiguration the terminology configuration to use
     * @return this builder
     */
    @Nonnull
    public Builder terminologyConfiguration(
        @Nonnull final TerminologyConfiguration terminologyConfiguration) {
      this.terminologyConfiguration = terminologyConfiguration;
      return this;
    }

    /**
     * Sets the query configuration for the context.
     *
     * @param queryConfiguration the query configuration to use
     * @return this builder
     */
    @Nonnull
    public Builder queryConfiguration(@Nonnull final QueryConfiguration queryConfiguration) {
      this.queryConfiguration = queryConfiguration;
      return this;
    }

    /**
     * Sets the schema configuration for the context: which annotations encoding stores, and what it
     * does with those already present.
     *
     * @param schemaConfiguration the schema configuration to use
     * @return this builder
     */
    @Nonnull
    public Builder schemaConfiguration(@Nonnull final SchemaConfiguration schemaConfiguration) {
      this.schemaConfiguration = schemaConfiguration;
      return this;
    }

    /**
     * Builds a new {@link PathlingContext} instance with the configured options.
     *
     * @return a new {@link PathlingContext} instance
     */
    @Nonnull
    public PathlingContext build() {
      final SparkSession finalSpark = getOrDefault(spark, PathlingContext::defaultSpark);
      final EncodingConfiguration finalEncodingConfig =
          getOrDefault(encodingConfiguration, EncodingConfiguration.builder()::build);
      final TerminologyConfiguration finalTerminologyConfig =
          getOrDefault(terminologyConfiguration, TerminologyConfiguration.builder()::build);
      final QueryConfiguration finalQueryConfig =
          getOrDefault(queryConfiguration, QueryConfiguration.builder()::build);
      final SchemaConfiguration finalSchemaConfig =
          getOrDefault(schemaConfiguration, SchemaConfiguration.builder()::build);

      validateConfigurations(finalEncodingConfig, finalTerminologyConfig, finalQueryConfig);

      return createContext(
          finalSpark,
          finalEncodingConfig,
          finalTerminologyConfig,
          finalQueryConfig,
          finalSchemaConfig);
    }

    @Nonnull
    private static <T> T getOrDefault(
        @Nullable final T value, @Nonnull final java.util.function.Supplier<T> defaultSupplier) {
      return value != null ? value : defaultSupplier.get();
    }

    private static void validateConfigurations(
        @Nonnull final EncodingConfiguration encodingConfig,
        @Nonnull final TerminologyConfiguration terminologyConfig,
        @Nonnull final QueryConfiguration queryConfig) {
      ValidationUtils.ensureValid(terminologyConfig, "Invalid terminology configuration");
      ValidationUtils.ensureValid(encodingConfig, "Invalid encoding configuration");
      ValidationUtils.ensureValid(queryConfig, "Invalid query configuration");
    }

    @Nonnull
    private static PathlingContext createContext(
        @Nonnull final SparkSession spark,
        @Nonnull final EncodingConfiguration encodingConfig,
        @Nonnull final TerminologyConfiguration terminologyConfig,
        @Nonnull final QueryConfiguration queryConfig,
        @Nonnull final SchemaConfiguration schemaConfig) {
      final FhirEncoderBuilder encoderBuilder = getEncoderBuilder(encodingConfig);
      final TerminologyServiceFactory terminologyServiceFactory =
          getTerminologyServiceFactory(spark, terminologyConfig);

      return new PathlingContext(
          spark,
          encoderBuilder.getOrCreate(),
          terminologyServiceFactory,
          queryConfig,
          schemaConfig);
    }
  }

  /**
   * Creates a new {@link Builder} for building a {@link PathlingContext}.
   *
   * @return a new builder instance
   */
  @Nonnull
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Creates a new {@link Builder} for building a {@link PathlingContext} with a pre-configured
   * Spark session.
   *
   * @param spark the Spark session to use, or null to use a default Spark session
   * @return a new builder instance
   */
  @Nonnull
  public static Builder builder(@Nullable final SparkSession spark) {
    return new Builder(spark);
  }

  /**
   * Gets the FhirContext for this instance.
   *
   * @return the FhirContext.
   */
  @Nonnull
  public FhirContext getFhirContext() {
    return fhirEncoders.getContext();
  }

  /**
   * Returns the encoding configuration used by this PathlingContext.
   *
   * <p>The configuration is constructed on-demand from the current state of the FhirEncoders
   * instance.
   *
   * @return the encoding configuration, never null
   */
  @Nonnull
  public EncodingConfiguration getEncodingConfiguration() {
    return fhirEncoders.getConfiguration();
  }

  /**
   * Returns the terminology configuration used by this PathlingContext.
   *
   * <p>The configuration is retrieved from the terminology service factory. Factories that do not
   * support configuration access will throw {@link IllegalStateException}.
   *
   * @return the terminology configuration, never null
   * @throws IllegalStateException if the terminology service factory does not support configuration
   *     access
   */
  @Nonnull
  public TerminologyConfiguration getTerminologyConfiguration() {
    return terminologyServiceFactory.getConfiguration();
  }

  /**
   * Creates a new {@link PathlingContext} with a default setup for Spark, FHIR encoders, and
   * terminology services.
   *
   * <p>The Spark session is the active one, or the default one, used as it is, as {@link
   * #create(SparkSession)} uses a session it is given. Where there is neither, a new local session
   * is built with {@code spark.sql.parquet.outputTimestampType}={@code TIMESTAMP_MICROS}, so that
   * the range annotations of a date are written as {@code INT64} microseconds adjusted to UTC.
   *
   * @return a new {@link PathlingContext} instance
   */
  @Nonnull
  public static PathlingContext create() {
    return builder().build();
  }

  /**
   * Creates a new {@link PathlingContext} using a pre-configured {@link SparkSession}.
   *
   * <p>The session's settings are used as they are. Where it does not set {@code
   * spark.sql.parquet.outputTimestampType} to {@code TIMESTAMP_MICROS}, as the session Pathling
   * builds does, a warning is logged, and writing data that carries the range annotations of dates
   * to Parquet, Delta or a catalog table fails, because Pathling stores them as {@code INT64}
   * microseconds adjusted to UTC.
   *
   * @param sparkSession the Spark session to use
   * @return a new {@link PathlingContext} instance
   */
  @Nonnull
  public static PathlingContext create(@Nonnull final SparkSession sparkSession) {
    return builder(sparkSession).build();
  }

  /**
   * Creates a new {@link PathlingContext} using supplied encoding configuration and a
   * pre-configured {@link SparkSession}.
   *
   * <p>This is a convenience method for case when only encoding functionality of Pathling is
   * needed.
   *
   * @param sparkSession the Spark session to use
   * @param encodingConfig the encoding configuration to use
   * @return a new {@link PathlingContext} instance
   */
  @Nonnull
  public static PathlingContext createForEncoding(
      @Nonnull final SparkSession sparkSession,
      @Nonnull final EncodingConfiguration encodingConfig) {
    return builder(sparkSession).encodingConfiguration(encodingConfig).build();
  }

  /**
   * Creates a new {@link PathlingContext} using supplied configuration terminology and a
   * pre-configured {@link SparkSession}.
   *
   * <p>This is a convenience method for case when only terminology functionality (terminology UDFs)
   * of Pathling is needed.
   *
   * @param sparkSession the Spark session to use
   * @param terminologyConfig the terminology configuration to use
   * @return a new {@link PathlingContext} instance
   */
  @Nonnull
  public static PathlingContext createForTerminology(
      @Nonnull final SparkSession sparkSession,
      @Nonnull final TerminologyConfiguration terminologyConfig) {
    return builder(sparkSession).terminologyConfiguration(terminologyConfig).build();
  }

  /**
   * Takes a dataframe with string representations of FHIR resources and encodes the resources of
   * the given type as a Spark dataframe, in the Parquet on FHIR layout.
   *
   * <p>Documents of other resource types are left out. The schema is inferred from the data, so a
   * streaming dataframe is refused with {@link UnsupportedOperationException}: encode a stream with
   * {@link #encodeWithSchema}, or encode each batch within {@code foreachBatch}. The resources are
   * annotated as the schema configuration says (see {@link #annotate}).
   *
   * @param stringResourcesDf the dataframe with the string representation of the resources.
   * @param resourceName the name of the resources to encode.
   * @param inputMimeType the mime type of the encoding for the input strings.
   * @param maybeColumnName the name of the column in the input dataframe that contains the resource
   *     strings. If null the input dataframe must have a single column of type string.
   * @return the dataframe with Spark encoded resources.
   */
  @Nonnull
  public Dataset<Row> encode(
      @Nonnull final Dataset<Row> stringResourcesDf,
      @Nonnull final String resourceName,
      @Nonnull final String inputMimeType,
      @Nullable final String maybeColumnName) {

    final Dataset<String> stringResources = documents(stringResourcesDf, maybeColumnName);
    requireEncodable(stringResources, resourceName, null);
    return annotator.annotate(
        resourceName,
        fhirReader
            .format(inputMimeType)
            .read(resourceName, selectForJson(stringResources, resourceName, inputMimeType)));
  }

  /**
   * Takes a dataframe with string representations of FHIR resources and encodes the resources of
   * the given type as a Spark dataframe.
   *
   * @param stringResourcesDf the dataframe with the string representation of the resources. The
   *     dataframe must have a single column of type string.
   * @param resourceName the name of the resources to encode.
   * @param inputMimeType the mime type of the encoding for the input strings.
   * @return the dataframe with Spark encoded resources.
   */
  @Nonnull
  public Dataset<Row> encode(
      @Nonnull final Dataset<Row> stringResourcesDf,
      @Nonnull final String resourceName,
      @Nonnull final String inputMimeType) {

    return encode(stringResourcesDf, resourceName, inputMimeType, null);
  }

  /**
   * Takes a dataframe with JSON representations of FHIR resources and encodes the resources of the
   * given type as a Spark dataframe.
   *
   * @param stringResourcesDf the dataframe with the JSON representation of the resources. The
   *     dataframe must have a single column of type string.
   * @param resourceName the name of the resources to encode.
   * @return the dataframe with Spark encoded resources.
   */
  @Nonnull
  public Dataset<Row> encode(
      @Nonnull final Dataset<Row> stringResourcesDf, @Nonnull final String resourceName) {
    return encode(stringResourcesDf, resourceName, FHIR_JSON);
  }

  /**
   * Takes a dataframe with string representations of FHIR resources and encodes the resources of
   * the given type with a schema defined up front, which gives the shape they are stored in
   * (FR-002, FR-005). A batch is still inferred and checked against the definitions before any
   * resource is encoded, as it is without a schema; a stream cannot be, so only its schema is
   * checked. Without a schema, this is {@link #encode(Dataset, String, String)}.
   *
   * <p>It has a name of its own, rather than overloading {@code encode}, because the overload
   * taking a column name also takes a null as its fourth argument (research R22).
   *
   * <p>With a schema, a streaming dataframe is encoded as a streaming dataframe, since nothing has
   * to be read from the data to give its schema (FR-012). Without one, a stream is refused as
   * {@code encode} refuses it.
   *
   * <p>Blank and null JSON documents are handled as Spark's JSON reader handles them in fail-fast
   * mode, with or without a schema: a blank document, one that is empty or holds only JSON
   * whitespace, gives no resource, and a null document fails the encode. With a schema, a null
   * document fails with Spark's {@code USER_RAISED_EXCEPTION} and a message naming it, where
   * without one it fails with {@code MALFORMED_RECORD_IN_PARSING}.
   *
   * @param stringResourcesDf the dataframe with the string representation of the resources. The
   *     dataframe must have a single column of type string.
   * @param resourceName the name of the resources to encode
   * @param inputMimeType the MIME type of the input strings
   * @param schema the schema of the resources, in the Parquet on FHIR layout, or null to fit the
   *     schema to the data
   * @return the dataframe with Spark encoded resources
   */
  @Nonnull
  public Dataset<Row> encodeWithSchema(
      @Nonnull final Dataset<Row> stringResourcesDf,
      @Nonnull final String resourceName,
      @Nonnull final String inputMimeType,
      @Nullable final StructType schema) {
    if (schema == null) {
      return encode(stringResourcesDf, resourceName, inputMimeType);
    }
    final Dataset<String> stringResources = documents(stringResourcesDf, null);
    requireEncodable(stringResources, resourceName, schema);
    return annotator.annotate(
        resourceName,
        fhirReader
            .format(inputMimeType)
            .read(
                resourceName, selectForJson(stringResources, resourceName, inputMimeType), schema));
  }

  /**
   * Takes a dataframe of encoded resources of the specified type and decodes them into a dataset of
   * string representations, based on the requested output MIME type.
   *
   * <p>The resources are expected in the Parquet on FHIR layout, which {@link #encode(Dataset,
   * String, String, String)} stores.
   *
   * @param resources the dataframe of encoded resources
   * @param resourceName the name of the resources to decode
   * @param outputMimeType the MIME type of the output strings
   * @param <T> the type of the resource, which is not used and is kept for compatibility
   * @return a dataset of string representations of the resources
   */
  @Nonnull
  public <T extends IBaseResource> Dataset<String> decode(
      @Nonnull final Dataset<Row> resources,
      @Nonnull final String resourceName,
      @Nonnull final String outputMimeType) {
    return fhirWriter.format(outputMimeType).write(resourceName, resources);
  }

  /**
   * Annotates resources stored in the Parquet on FHIR layout, as the schema configuration says.
   *
   * <p>An annotation is a value derived from an element and stored with it, which a query reads
   * rather than computing again. Encoding annotates what it encodes, so this is for resources
   * stored without annotations, such as Parquet or Delta written by another producer or with a
   * different configuration. Writing resources does not add annotations, and neither does reading
   * them for a query, which computes whatever annotation the data does not carry.
   *
   * <p>With the default configuration, every kind of annotation is stored, an annotation already
   * present is kept, one of a kind that is off is left out, and one Pathling does not compute is
   * kept. The numeric annotation of a decimal, the range annotations of a date, dateTime or
   * instant, and the canonical annotation of a quantity are defined in this release, so with the
   * default configuration resources without any of those are returned unchanged, and with unknown
   * annotations dropped the only other effect is that fields marked as annotations, whose names
   * begin with {@code __}, are left out.
   *
   * @param resources the dataframe of resources, in the Parquet on FHIR layout
   * @param resourceName the name of the type of the resources
   * @return the resources, annotated
   */
  @Nonnull
  public Dataset<Row> annotate(
      @Nonnull final Dataset<Row> resources, @Nonnull final String resourceName) {
    return annotator.annotate(resourceName, resources);
  }

  /**
   * Takes a dataframe with string representations of FHIR bundles and encodes the resources of the
   * given type as a Spark dataframe, in the Parquet on FHIR layout.
   *
   * <p>The schema is inferred from the data, so a streaming dataframe is refused with {@link
   * UnsupportedOperationException}: encode a stream with {@link #encodeBundleWithSchema}, or encode
   * each batch within {@code foreachBatch}. The resources are annotated as the schema configuration
   * says (see {@link #annotate}).
   *
   * @param stringBundlesDf the dataframe with the string representation of the resources
   * @param resourceName the name of the resources to encode
   * @param inputMimeType the MIME type of the input strings
   * @param maybeColumnName the name of the column in the input dataframe that contains the bundle
   *     strings. If null, the input dataframe must have a single column of type string.
   * @return a Spark dataframe containing the encoded resources
   */
  @Nonnull
  public Dataset<Row> encodeBundle(
      @Nonnull final Dataset<Row> stringBundlesDf,
      @Nonnull final String resourceName,
      @Nonnull final String inputMimeType,
      @Nullable final String maybeColumnName) {

    final Dataset<String> stringBundles = documents(stringBundlesDf, maybeColumnName);
    requireEncodable(stringBundles, resourceName, null);
    return annotator.annotate(
        resourceName, fhirReader.format(inputMimeType).readBundles(resourceName, stringBundles));
  }

  /**
   * Takes a dataframe with string representations of FHIR bundles and encodes the resources of the
   * given type as a Spark dataframe.
   *
   * @param stringBundlesDf the dataframe with the string representation of the bundles. The
   *     dataframe must have a single column of type string.
   * @param resourceName the name of the resources to encode
   * @param inputMimeType the MIME type of the input strings
   * @return a Spark dataframe containing the encoded resources
   */
  @Nonnull
  public Dataset<Row> encodeBundle(
      @Nonnull final Dataset<Row> stringBundlesDf,
      @Nonnull final String resourceName,
      @Nonnull final String inputMimeType) {
    return encodeBundle(stringBundlesDf, resourceName, inputMimeType, null);
  }

  /**
   * Takes a dataframe with JSON representations of FHIR bundles and encodes the resources of the
   * given type as a Spark dataframe.
   *
   * @param stringBundlesDf the dataframe with the JSON representation of the resources. The
   *     dataframe must have a single column of type string.
   * @param resourceName the name of the resources to encode
   * @return a Spark dataframe containing the encoded resources
   */
  @Nonnull
  public Dataset<Row> encodeBundle(
      @Nonnull final Dataset<Row> stringBundlesDf, @Nonnull final String resourceName) {
    return encodeBundle(stringBundlesDf, resourceName, FHIR_JSON);
  }

  /**
   * Takes a dataframe with string representations of FHIR bundles and encodes the resources of the
   * given type with a schema defined up front, which gives the shape they are stored in (FR-002,
   * FR-005). The resources of a batch are still inferred and checked against the definitions before
   * any is encoded, as they are without a schema; a stream cannot be, so only its schema is
   * checked. Without a schema, this is {@link #encodeBundle(Dataset, String, String)}.
   *
   * <p>It has a name of its own, rather than overloading {@code encodeBundle}, because the overload
   * taking a column name also takes a null as its fourth argument (research R22).
   *
   * <p>With a schema, a streaming dataframe is encoded as a streaming dataframe, since nothing has
   * to be read from the data to give its schema (FR-012). Without one, a stream is refused as
   * {@code encodeBundle} refuses it.
   *
   * @param stringBundlesDf the dataframe with the string representation of the bundles. The
   *     dataframe must have a single column of type string.
   * @param resourceName the name of the resources to encode
   * @param inputMimeType the MIME type of the input strings
   * @param schema the schema of the resources, in the Parquet on FHIR layout, or null to fit the
   *     schema to the data
   * @return a Spark dataframe containing the encoded resources
   */
  @Nonnull
  public Dataset<Row> encodeBundleWithSchema(
      @Nonnull final Dataset<Row> stringBundlesDf,
      @Nonnull final String resourceName,
      @Nonnull final String inputMimeType,
      @Nullable final StructType schema) {
    if (schema == null) {
      return encodeBundle(stringBundlesDf, resourceName, inputMimeType);
    }
    final Dataset<String> stringBundles = documents(stringBundlesDf, null);
    requireEncodable(stringBundles, resourceName, schema);
    return annotator.annotate(
        resourceName,
        fhirReader.format(inputMimeType).readBundles(resourceName, stringBundles, schema));
  }

  /**
   * Takes the column of documents from a dataframe, which is its only column unless one is named.
   */
  @Nonnull
  private static Dataset<String> documents(
      @Nonnull final Dataset<Row> dataframe, @Nullable final String maybeColumnName) {
    return (nonNull(maybeColumnName) ? dataframe.select(maybeColumnName) : dataframe)
        .as(Encoders.STRING());
  }

  /**
   * Selects the JSON documents of one resource type, as encoding has always done (decision 70). A
   * document whose type cannot be read is kept, so that text which is not JSON still fails the read
   * rather than being left out. XML documents are selected by the XML reader itself (decision 84).
   */
  @Nonnull
  private static Dataset<String> selectForJson(
      @Nonnull final Dataset<String> documents,
      @Nonnull final String resourceType,
      @Nonnull final String mimeType) {
    if (!FHIR_JSON.equals(mimeType)) {
      return documents;
    }
    final Column type =
        functions.get_json_object(documents.col(documents.columns()[0]), "$.resourceType");
    return documents.filter(type.isNull().or(type.equalTo(resourceType)));
  }

  /**
   * Refuses what encoding cannot store: {@code Bundle} as a resource type, with the error the
   * previous encoder raised (FR-007), and a streaming dataset without a schema, whose schema would
   * have to be inferred from data a stream cannot provide (FR-013, research R12). A stream with a
   * schema is encoded, since the schema is known before any data arrives (FR-012).
   */
  private static void requireEncodable(
      @Nonnull final Dataset<String> documents,
      @Nonnull final String resourceName,
      @Nullable final StructType schema) {
    if (BUNDLE.equals(resourceName)) {
      throw new UnsupportedResourceError("Encoding is not supported for resource: " + BUNDLE);
    }
    if (schema == null && documents.isStreaming()) {
      throw new UnsupportedOperationException(
          "Encoding a streaming dataset needs a schema: resources are otherwise stored with a"
              + " schema inferred from the data, which a stream cannot provide. Pass a schema, for"
              + " example one taken from an existing table's schemas(), or encode each batch"
              + " within foreachBatch instead.");
    }
  }

  /**
   * Returns a schema set with each schema in canonical field order at every depth, without reading
   * any data (FR-027).
   *
   * @param schemas the schema set, keyed by resource type code
   * @return the schema set in canonical order
   */
  @Nonnull
  public Map<String, StructType> canonicalSchemas(@Nonnull final Map<String, StructType> schemas) {
    return SchemaSet.of(schemas).canonical(FhirDefinitionContext.of(getFhirContext())).schemas();
  }

  /**
   * Creates a new DataSourceBuilder for reading FHIR data from various sources.
   *
   * @return a new {@link DataSourceBuilder} that can be used to read from a variety of different
   *     data sources
   */
  @Nonnull
  public DataSourceBuilder read() {
    return new DataSourceBuilder(this);
  }

  /**
   * Imports a SNOMED CT RF2 snapshot release into a local terminology store. The release is read
   * through the Hadoop FileSystem API and written as Delta tables under the store path, replacing
   * any previous content for the same code system version atomically. Progress is logged per stage
   * and the import runs as Spark jobs visible in the Spark UI.
   *
   * @param source the path to an RF2 release archive or extracted directory, on any filesystem
   *     accessible through the Hadoop FileSystem API
   * @param storagePath the terminology store location, created if absent
   * @param options optional overrides, or null for the defaults
   * @return this context, for chaining
   * @throws au.csiro.pathling.terminology.store.TerminologyImportException if the source is not a
   *     valid RF2 snapshot release; the store is left unmodified
   */
  @Nonnull
  public PathlingContext importSnomed(
      @Nonnull final String source,
      @Nonnull final String storagePath,
      @Nullable final TerminologyImportOptions options) {
    final String editionUri = options == null ? null : options.getEditionUri();
    final DenseIdOrder denseIdOrder =
        options == null || options.getDenseIdOrder() == null
            ? DenseIdOrder.CODE_ORDER
            : options.getDenseIdOrder();
    final String defaultDialect = options == null ? null : options.getDefaultDialect();
    new SnomedRf2Importer(spark, storagePath)
        .importFrom(source, editionUri, denseIdOrder, defaultDialect);
    return this;
  }

  /**
   * Imports a SNOMED CT RF2 snapshot release into a local terminology store using the default
   * options.
   *
   * @param source the path to an RF2 release archive or extracted directory
   * @param storagePath the terminology store location, created if absent
   * @return this context, for chaining
   * @throws au.csiro.pathling.terminology.store.TerminologyImportException if the source is not a
   *     valid RF2 snapshot release; the store is left unmodified
   */
  @Nonnull
  public PathlingContext importSnomed(
      @Nonnull final String source, @Nonnull final String storagePath) {
    return importSnomed(source, storagePath, null);
  }

  /**
   * Imports FHIR R4 CodeSystem, ValueSet, and ConceptMap resources into a local terminology store.
   * The source may be a single JSON file, a directory of JSON files, or a FHIR NPM package ({@code
   * .tgz}), on any filesystem accessible through the Hadoop FileSystem API. Bundles are unwrapped.
   * The source is validated before any table is written, so an invalid source leaves the store
   * unmodified.
   *
   * @param source the path to a JSON file, a directory of JSON files, or a FHIR NPM package
   * @param storagePath the terminology store location, created if absent
   * @return this context, for chaining
   * @throws au.csiro.pathling.terminology.store.TerminologyImportException if the source contains
   *     no importable resources or an invalid resource; the store is left unmodified
   */
  @Nonnull
  public PathlingContext importFhirTerminology(
      @Nonnull final String source, @Nonnull final String storagePath) {
    return importFhirTerminology(source, storagePath, null);
  }

  /**
   * Imports FHIR R4 CodeSystem, ValueSet, and ConceptMap resources into a local terminology store,
   * with control over the package checksum check. The source may be a single JSON file, a directory
   * of JSON files, or a FHIR NPM package ({@code .tgz}), on any filesystem accessible through the
   * Hadoop FileSystem API. Bundles are unwrapped.
   *
   * <p>When the source is a package, its checksum is compared with the one its registry publishes
   * before anything is written, and the import fails if the two differ. Turn {@code verifyPackage}
   * off to import without consulting a registry, which is also how an import runs offline; the
   * store then records the verification as skipped.
   *
   * @param source the path to a JSON file, a directory of JSON files, or a FHIR NPM package
   * @param storagePath the terminology store location, created if absent
   * @param options the verification overrides, or null for the defaults
   * @return this context, for chaining
   * @throws au.csiro.pathling.terminology.store.TerminologyImportException if the source contains
   *     no importable resources or an invalid resource, or if a package does not match the checksum
   *     its registry publishes; the store is left unmodified
   */
  @Nonnull
  public PathlingContext importFhirTerminology(
      @Nonnull final String source,
      @Nonnull final String storagePath,
      @Nullable final FhirImportOptions options) {
    final boolean verifyPackage = options == null || options.isVerifyPackage();
    final String packageRegistry = options == null ? null : options.getPackageRegistry();
    new FhirTerminologyImporter(spark, storagePath)
        .importFrom(source, verifyPackage, packageRegistry);
    return this;
  }

  /**
   * Resolves a value set to its membership and returns it as a relation that Spark SQL can join to,
   * as described in the SQL on FHIR <a
   * href="https://build.fhir.org/ig/HL7/sql-on-fhir/en/terminology-in-sql.html">Terminology in
   * SQL</a> page. The relation has one row per member and the columns {@code system}, {@code
   * version}, {@code code}, {@code display} and {@code inactive}; {@code system} and {@code code}
   * are never null.
   *
   * <p>The membership is obtained from the configured terminology layer (a terminology server or
   * the local terminology store) when this method is called, and held in the returned relation, so
   * every use of the relation sees the same membership. At most {@value
   * TerminologyRelations#DEFAULT_MAX_MEMBERS} members are accepted.
   *
   * <pre>{@code
   * pc.valueSet("http://example.org/ValueSet/cardiovascular-disease|2026")
   *     .createOrReplaceTempView("cvd_codes");
   * spark.sql("SELECT * FROM conditions WHERE EXISTS (SELECT 1 FROM cvd_codes"
   *     + " WHERE cvd_codes.system = conditions.system AND cvd_codes.code = conditions.code)");
   * }</pre>
   *
   * @param canonical the canonical URL of the value set, optionally with a {@code |version} suffix
   * @return the value set relation
   * @throws IllegalArgumentException if the canonical has no URL
   * @throws TerminologyRelationException if the value set cannot be resolved or its membership
   *     cannot be determined or exceeds the cap
   */
  @Nonnull
  public Dataset<Row> valueSet(@Nonnull final String canonical) {
    return valueSet(canonical, TerminologyRelations.DEFAULT_MAX_MEMBERS);
  }

  /**
   * Resolves a value set to its membership and returns it as a relation, accepting at most the
   * given number of members. See {@link #valueSet(String)}.
   *
   * @param canonical the canonical URL of the value set, optionally with a {@code |version} suffix
   * @param maxMembers the largest membership accepted, which must be positive
   * @return the value set relation
   * @throws IllegalArgumentException if the canonical has no URL or the cap is not positive
   * @throws TerminologyRelationException if the value set cannot be resolved or its membership
   *     cannot be determined or exceeds the cap
   */
  @Nonnull
  public Dataset<Row> valueSet(@Nonnull final String canonical, final int maxMembers) {
    return terminologyRelations().valueSet(canonical, maxMembers);
  }

  /**
   * Returns the membership of a ValueSet supplied as FHIR R4 JSON as a relation with the columns of
   * {@link #valueSet(String)}. The resource must carry a {@code url}, and content that is not valid
   * FHIR R4 is rejected. Where the resource carries an {@code expansion}, that expansion is the
   * membership and the terminology layer is not consulted; an incomplete expansion is rejected.
   * Where it carries only a {@code compose}, the configured terminology layer expands it. At most
   * {@value TerminologyRelations#DEFAULT_MAX_MEMBERS} members are accepted.
   *
   * @param json the ValueSet resource as FHIR R4 JSON
   * @return the value set relation
   * @throws TerminologyRelationException if the JSON is not a ValueSet, or its membership cannot be
   *     determined or exceeds the cap
   */
  @Nonnull
  public Dataset<Row> valueSetFromJson(@Nonnull final String json) {
    return valueSetFromJson(json, TerminologyRelations.DEFAULT_MAX_MEMBERS);
  }

  /**
   * Returns the membership of a ValueSet supplied as FHIR R4 JSON as a relation, accepting at most
   * the given number of members. See {@link #valueSetFromJson(String)}.
   *
   * @param json the ValueSet resource as FHIR R4 JSON
   * @param maxMembers the largest membership accepted, which must be positive
   * @return the value set relation
   * @throws IllegalArgumentException if the cap is not positive
   * @throws TerminologyRelationException if the JSON is not a ValueSet, or its membership cannot be
   *     determined or exceeds the cap
   */
  @Nonnull
  public Dataset<Row> valueSetFromJson(@Nonnull final String json, final int maxMembers) {
    return terminologyRelations().valueSetFromJson(json, maxMembers);
  }

  /**
   * Resolves a concept map to its mappings and returns them as a relation that Spark SQL can join
   * to, as described in the SQL on FHIR <a
   * href="https://build.fhir.org/ig/HL7/sql-on-fhir/en/terminology-in-sql.html">Terminology in
   * SQL</a> page. The relation has one row per mapping, plus one row with a null {@code
   * target_code} for each source code the map states has no mapping, and the columns {@code
   * source_system}, {@code source_version}, {@code source_code}, {@code source_display}, {@code
   * target_system}, {@code target_version}, {@code target_code}, {@code target_display} and {@code
   * relationship}; {@code source_system} and {@code source_code} are never null. {@code
   * relationship} is an R5 ConceptMapRelationship code, converted from the R4 equivalence.
   *
   * <p>The mappings are read from the configured terminology layer when this method is called and
   * held in the returned relation. At most {@value TerminologyRelations#DEFAULT_MAX_MAPPINGS}
   * mappings are accepted.
   *
   * <pre>{@code
   * pc.conceptMap("http://example.org/ConceptMap/sct-to-icd10|2026")
   *     .createOrReplaceTempView("sct_to_icd10");
   * }</pre>
   *
   * @param canonical the canonical URL of the concept map, optionally with a {@code |version}
   *     suffix
   * @return the concept map relation
   * @throws IllegalArgumentException if the canonical has no URL
   * @throws TerminologyRelationException if the concept map cannot be resolved, carries content the
   *     relation cannot represent, or exceeds the cap
   */
  @Nonnull
  public Dataset<Row> conceptMap(@Nonnull final String canonical) {
    return conceptMap(canonical, TerminologyRelations.DEFAULT_MAX_MAPPINGS);
  }

  /**
   * Resolves a concept map to its mappings and returns them as a relation, accepting at most the
   * given number of mappings. See {@link #conceptMap(String)}.
   *
   * @param canonical the canonical URL of the concept map, optionally with a {@code |version}
   *     suffix
   * @param maxMappings the largest number of mappings accepted, which must be positive
   * @return the concept map relation
   * @throws IllegalArgumentException if the canonical has no URL or the cap is not positive
   * @throws TerminologyRelationException if the concept map cannot be resolved, carries content the
   *     relation cannot represent, or exceeds the cap
   */
  @Nonnull
  public Dataset<Row> conceptMap(@Nonnull final String canonical, final int maxMappings) {
    return terminologyRelations().conceptMap(canonical, maxMappings);
  }

  /**
   * Returns the mappings of a ConceptMap supplied as FHIR R4 JSON as a relation with the columns of
   * {@link #conceptMap(String)}, without consulting the terminology layer. The resource must carry
   * a {@code url}, and content that is not valid FHIR R4, such as the R5 {@code noMap} and {@code
   * relationship} elements, is rejected. At most {@value TerminologyRelations#DEFAULT_MAX_MAPPINGS}
   * mappings are accepted.
   *
   * @param json the ConceptMap resource as FHIR R4 JSON
   * @return the concept map relation
   * @throws TerminologyRelationException if the JSON is not a ConceptMap, carries content the
   *     relation cannot represent, or exceeds the cap
   */
  @Nonnull
  public Dataset<Row> conceptMapFromJson(@Nonnull final String json) {
    return conceptMapFromJson(json, TerminologyRelations.DEFAULT_MAX_MAPPINGS);
  }

  /**
   * Returns the mappings of a ConceptMap supplied as FHIR R4 JSON as a relation, accepting at most
   * the given number of mappings. See {@link #conceptMapFromJson(String)}.
   *
   * @param json the ConceptMap resource as FHIR R4 JSON
   * @param maxMappings the largest number of mappings accepted, which must be positive
   * @return the concept map relation
   * @throws IllegalArgumentException if the cap is not positive
   * @throws TerminologyRelationException if the JSON is not a ConceptMap, carries content the
   *     relation cannot represent, or exceeds the cap
   */
  @Nonnull
  public Dataset<Row> conceptMapFromJson(@Nonnull final String json, final int maxMappings) {
    return terminologyRelations().conceptMapFromJson(json, maxMappings);
  }

  @Nonnull
  private TerminologyRelations terminologyRelations() {
    return new TerminologyRelations(spark, getFhirContext(), terminologyServiceFactory);
  }

  /**
   * Gets the version of the Pathling library.
   *
   * @return the version of the Pathling library
   */
  @Nonnull
  public String getVersion() {
    return new PathlingVersion().getDescriptiveVersion().orElse("UNKNOWN");
  }

  /**
   * Checks if the given resource type is supported by the Pathling context.
   *
   * @param resourceType the resource type to check
   * @return true if the resource type is supported, false otherwise
   */
  public boolean isResourceTypeSupported(@Nonnull final String resourceType) {
    return ResourceTypes.isSupported(resourceType);
  }

  /**
   * Matches the given string against supported resource types in a case-insensitive fashion.
   *
   * @param resourceTypeString the string to match against resource types
   * @return an Optional containing the resource type code if the string matches a supported
   *     resource type, empty otherwise
   */
  @Nonnull
  public Optional<String> matchSupportedResourceType(@Nonnull final String resourceTypeString) {
    return ResourceTypes.matchSupportedResourceType(resourceTypeString);
  }

  /**
   * Converts a FHIR search expression to a boolean filter column.
   *
   * <p>This method takes a FHIR search query string and returns a Spark Column that can be used to
   * filter a DataFrame of FHIR resources. The resulting Column evaluates to true for resources that
   * match the search criteria.
   *
   * <p>Example usage:
   *
   * <pre>{@code
   * PathlingContext pc = PathlingContext.create(spark);
   *
   * // Single parameter
   * Column genderFilter = pc.searchToColumn("Patient", "gender=male");
   *
   * // Multiple parameters (AND)
   * Column combinedFilter = pc.searchToColumn("Patient", "gender=male&birthdate=ge1990-01-01");
   *
   * // Apply to DataFrame
   * Dataset<Row> patients = dataSource.read("Patient");
   * Dataset<Row> filtered = patients.filter(combinedFilter);
   * }</pre>
   *
   * @param resourceType the FHIR resource type (e.g., "Patient", "Observation")
   * @param searchExpression URL query string format (e.g., "gender=male&amp;birthdate=ge1990")
   * @return a Spark Column representing the boolean filter condition
   * @throws IllegalArgumentException if the search expression contains unknown parameters
   */
  @Nonnull
  public Column searchToColumn(
      @Nonnull final String resourceType, @Nonnull final String searchExpression) {
    final SearchColumnBuilder builder = SearchColumnBuilder.withDefaultRegistry(getFhirContext());
    return builder.fromQueryString(ResourceType.fromCode(resourceType), searchExpression);
  }

  /**
   * Converts a FHIRPath expression to a Spark Column.
   *
   * <p>This method takes a FHIRPath expression and returns a Spark Column that can be used in
   * DataFrame operations such as {@code filter()} and {@code select()}. The expression is evaluated
   * against the specified resource type using the existing FHIRPath engine.
   *
   * <p>The expression should evaluate to a single value per resource row. Boolean expressions can
   * be used for filtering, while other expressions can be used for value extraction.
   *
   * <p>Example usage:
   *
   * <pre>{@code
   * PathlingContext pc = PathlingContext.create(spark);
   *
   * // Boolean expression for filtering
   * Column genderFilter = pc.fhirPathToColumn("Patient", "gender = 'male'");
   * Dataset<Row> filtered = patients.filter(genderFilter);
   *
   * // Value expression for selection
   * Column nameColumn = pc.fhirPathToColumn("Patient", "name.given.first()");
   * Dataset<Row> names = patients.select(nameColumn);
   * }</pre>
   *
   * @param resourceType the FHIR resource type (e.g., "Patient", "Observation")
   * @param fhirPathExpression the FHIRPath expression to evaluate
   * @return a Spark Column representing the evaluated expression
   * @throws IllegalArgumentException if the resource type is invalid
   */
  @Nonnull
  public Column fhirPathToColumn(
      @Nonnull final String resourceType, @Nonnull final String fhirPathExpression) {
    final SearchColumnBuilder builder = SearchColumnBuilder.withDefaultRegistry(getFhirContext());
    return builder.fromExpression(ResourceType.fromCode(resourceType), fhirPathExpression);
  }

  /**
   * Evaluates a FHIRPath expression against a single FHIR resource and returns materialised typed
   * results.
   *
   * <p>The resource is encoded into a one-row Spark Dataset internally, and the existing FHIRPath
   * engine is used to evaluate the expression. Results are collected and returned as typed values.
   *
   * <p>Example usage:
   *
   * <pre>{@code
   * PathlingContext pc = PathlingContext.create(spark);
   * SingleInstanceEvaluationResult result = pc.evaluateFhirPath("Patient", patientJson, "name.family");
   * for (SingleInstanceEvaluationResult.TypedValue value : result.getResults()) {
   *     System.out.println(value.getType() + ": " + value.getValue());
   * }
   * }</pre>
   *
   * @param resourceType the FHIR resource type (e.g., "Patient", "Observation")
   * @param resourceJson the FHIR resource as a JSON string
   * @param fhirPathExpression the FHIRPath expression to evaluate
   * @return a {@link SingleInstanceEvaluationResult} containing typed result values and type
   *     metadata
   * @throws IllegalArgumentException if the resource type is invalid
   */
  @Nonnull
  public SingleInstanceEvaluationResult evaluateFhirPath(
      @Nonnull final String resourceType,
      @Nonnull final String resourceJson,
      @Nonnull final String fhirPathExpression) {
    return evaluateFhirPath(resourceType, resourceJson, fhirPathExpression, null, null);
  }

  /**
   * Evaluates a FHIRPath expression against a single FHIR resource with an optional context
   * expression and variables.
   *
   * <p>When a context expression is provided, the context expression is evaluated first. The main
   * expression is then evaluated once for each item in the context result, with each context item
   * used as the input. Results are returned as a flat list of typed values.
   *
   * @param resourceType the FHIR resource type (e.g., "Patient", "Observation")
   * @param resourceJson the FHIR resource as a JSON string
   * @param fhirPathExpression the FHIRPath expression to evaluate
   * @param contextExpression an optional context expression; if non-null, the main expression is
   *     evaluated once per context item
   * @param variables optional named variables available via %variable syntax, or null
   * @return a {@link SingleInstanceEvaluationResult} containing typed result values and type
   *     metadata
   * @throws IllegalArgumentException if the resource type is invalid
   */
  @Nonnull
  public SingleInstanceEvaluationResult evaluateFhirPath(
      @Nonnull final String resourceType,
      @Nonnull final String resourceJson,
      @Nonnull final String fhirPathExpression,
      @Nullable final String contextExpression,
      @Nullable final Map<String, Object> variables) {

    // Encode the resource JSON into a one-row Spark Dataset.
    final Dataset<Row> resourceDf = encodeResourceJson(resourceType, resourceJson);

    final FhirpathConfiguration fhirpathConfig =
        FhirpathConfiguration.builder()
            .maxUnboundTraversalDepth(queryConfiguration.getMaxUnboundTraversalDepth())
            .build();

    return SingleInstanceEvaluator.evaluate(
        resourceDf,
        resourceType,
        getFhirContext(),
        fhirPathExpression,
        contextExpression,
        variables,
        fhirpathConfig,
        // A complex result is rendered as FHIR JSON by the layout-to-JSON transform of io.
        fhirWriter.json()::writeElement);
  }

  /**
   * Encodes a single FHIR resource JSON string into a one-row Spark Dataset.
   *
   * @param resourceType the FHIR resource type
   * @param resourceJson the JSON string
   * @return a single-row Dataset representing the encoded resource
   */
  @Nonnull
  private Dataset<Row> encodeResourceJson(
      @Nonnull final String resourceType, @Nonnull final String resourceJson) {
    final Dataset<Row> jsonDf =
        spark.createDataset(Collections.singletonList(resourceJson), Encoders.STRING()).toDF();
    return encode(jsonDf, resourceType, FHIR_JSON);
  }

  /**
   * Returns the session a context uses where it is given none: the active session, or else the
   * default one, as Spark's builder would find it, used as it is, as Python's and R's contexts use
   * one. Only where there is neither is a session built, and it writes timestamps to Parquet as
   * {@code INT64} microseconds adjusted to UTC, as the range annotations of a date are stored
   * (decision 138). Spark would apply a runtime SQL setting given to the builder to a session that
   * already exists too, so the builder is not used where one does.
   */
  @Nonnull
  private static SparkSession defaultSpark() {
    return OptionConverters.toJava(SparkSession.getActiveSession())
        .or(() -> OptionConverters.toJava(SparkSession.getDefaultSession()))
        .orElseGet(
            () ->
                SparkSession.builder()
                    .appName("Pathling")
                    .master("local[*]")
                    .config(OUTPUT_TIMESTAMP_TYPE, TIMESTAMP_MICROS)
                    .getOrCreate());
  }

  @Nonnull
  private static FhirEncoderBuilder getEncoderBuilder(@Nonnull final EncodingConfiguration config) {
    return FhirEncoders.forR4()
        .withMaxNestingLevel(config.getMaxNestingLevel())
        .withExtensionsEnabled(config.isEnableExtensions())
        .withOpenTypes(config.getOpenTypes());
  }

  @Nonnull
  private static TerminologyServiceFactory getTerminologyServiceFactory(
      @Nonnull final SparkSession spark, @Nonnull final TerminologyConfiguration configuration) {
    if (TerminologyMode.LOCAL.equals(configuration.getMode())) {
      return getLocalTerminologyServiceFactory(spark, configuration);
    }
    // Pathling only supports FHIR R4, so we use the version enum directly to avoid creating another
    // FhirContext.
    return new DefaultTerminologyServiceFactory(FhirVersionEnum.R4, configuration);
  }

  /**
   * Builds the local-mode terminology service factory. The store is migrated to the current format
   * version if it was written by an earlier version of Pathling, then opened eagerly here on the
   * driver so that a missing path, an unreadable manifest, an incompatible store format, or a
   * failed migration fails at context creation rather than at first query. The driver's Hadoop
   * configuration is snapshotted into a serialisable map so the store is reachable on executors,
   * where a Hadoop configuration is neither supplied nor serialisable.
   */
  @Nonnull
  private static TerminologyServiceFactory getLocalTerminologyServiceFactory(
      @Nonnull final SparkSession spark, @Nonnull final TerminologyConfiguration configuration) {
    warnAboutIgnoredServerSettings(configuration);

    // The local block and storage path are guaranteed present by configuration validation.
    final String storagePath = configuration.getLocal().getStoragePath();
    final Map<String, String> hadoopConfiguration =
        snapshotHadoopConfiguration(spark.sessionState().newHadoopConf());

    // Fail fast at context creation if the store cannot be migrated or opened.
    try {
      TerminologyStoreMigrator.migrate(spark, storagePath, hadoopConfiguration);
    } catch (final TerminologyStoreException e) {
      throw new IllegalStateException(e.getMessage(), e);
    }
    try {
      TerminologyStoreReader.open(storagePath, hadoopConfiguration);
    } catch (final TerminologyStoreException e) {
      throw new IllegalStateException(
          "Unable to open the local terminology store at '" + storagePath + "': " + e.getMessage(),
          e);
    }

    return new LocalTerminologyServiceFactory(configuration, hadoopConfiguration);
  }

  @Nonnull
  private static Map<String, String> snapshotHadoopConfiguration(
      @Nonnull final Configuration configuration) {
    final Map<String, String> snapshot = new HashMap<>();
    for (final Map.Entry<String, String> entry : configuration) {
      snapshot.put(entry.getKey(), entry.getValue());
    }
    return snapshot;
  }

  private static void warnAboutIgnoredServerSettings(
      @Nonnull final TerminologyConfiguration configuration) {
    final TerminologyConfiguration defaults = TerminologyConfiguration.builder().build();
    if (!defaults.getServerUrl().equals(configuration.getServerUrl())) {
      log.warn(
          "Terminology mode is local; the configured server URL is ignored: {}",
          configuration.getServerUrl());
    }
    if (!defaults.getClient().equals(configuration.getClient())) {
      log.warn("Terminology mode is local; the configured HTTP client settings are ignored.");
    }
    if (!defaults.getCache().equals(configuration.getCache())) {
      log.warn("Terminology mode is local; the configured cache settings are ignored.");
    }
    if (!defaults.getAuthentication().equals(configuration.getAuthentication())) {
      log.warn("Terminology mode is local; the configured authentication settings are ignored.");
    }
  }
}
