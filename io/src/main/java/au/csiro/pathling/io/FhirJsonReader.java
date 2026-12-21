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
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.DataFrameReader;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/**
 * Reads FHIR JSON into this layout, from files of newline-delimited JSON, from a dataset of
 * documents, or from a dataset of bundles (decisions 70 and 84). It is obtained from {@link
 * FhirReader#json()}.
 *
 * <p>Types, cardinality and field order come from the definitions, and what the text carries
 * decides only which elements are present (FR-008, FR-012). Text that is not JSON at all fails the
 * read, as does text that Spark's JSON reader accepts only leniently by default: a single-quoted
 * name or string, and a {@code NaN} or {@code Infinity} number. A read without a schema checks the
 * schema Spark infers against the definitions before any row is stored, and fails where it does not
 * comply (FR-004); a field that holds only {@code null}, {@code []}, {@code {}} or {@code ""} in
 * every row is left out of it, and so is absent (R18, R36). A read with a defined schema checks
 * that schema, and in a batch also infers and checks its input as a read without one does; a stream
 * cannot be inferred (ADR-0010). No value fails a read. The data is parsed in Spark's permissive
 * mode, so a value of the wrong JSON type or shape for a field that is not stored as text, or a
 * number its field cannot hold, is absent and the rest of its resource kept, while a field stored
 * as text keeps any JSON value as its JSON text (FR-008). Each value is then converted with a safe
 * cast, a value its stored type cannot hold is absent, and an invalid value of a parsed-text type
 * is stored as received (FR-009, FR-010, FR-012). Nothing is reported about the content (FR-018),
 * with one exception: a read without a schema drops a field the definitions do not describe, and
 * logs one warning naming every path it dropped (FR-006, R40). FHIR names are case-sensitive, so a
 * key that matches a defined name only when case is ignored, such as {@code Gender}, is such a
 * field. The schema is inferred with case-sensitive names, in a session of its own, so that such a
 * key is not merged with the element, and the resources are then read in the caller's session with
 * the schema the check keeps, which Spark's JSON parser matches to keys by their exact names. A
 * batch read with a defined schema warns of such a field as a read without one does; a stream drops
 * it without a warning.
 *
 * <p>Every resource read in one call is of that one type. This is not checked: a document of
 * another type is read as though it were of the named type, so its schema is checked, and its
 * values read, as that type's. A caller holding documents of several types selects those of one
 * type first. Bundles are the exception, because the resources of the type asked for are selected
 * from them before anything is inferred.
 *
 * <p>A primitive's id and extensions are stored in its metadata group where the reader was asked to
 * store them (FR-003), and are otherwise left out without a report (FR-016's exception 3).
 *
 * <p>Nothing read here is pruned (decision 71). A structure whose only content was a primitive's id
 * and extensions is conformant and kept on purpose: the primitive is stored as a null of its
 * declared type, so the structure is stored, and where the metadata is not stored it is later
 * written as an empty object whatever other conformant documents are read with it (decision 72). A
 * repeating primitive keeps its positional nulls, which align with its metadata group.
 */
public final class FhirJsonReader implements FhirFormatReader {

  /** The reader option that decides what happens to a document that is not valid JSON. */
  @Nonnull private static final String READ_MODE = "mode";

  /**
   * The options inference is made with: fail-fast, so that content that is not JSON fails the read,
   * and strict where Spark's JSON reader is lenient by default, so that single quotes and the
   * non-numeric numbers {@code NaN} and {@code Infinity}, which JSON does not allow, fail it too.
   * Spark's other lenient options, such as comments, unquoted field names, leading zeros and
   * backslash escapes, are off by default.
   */
  @Nonnull
  private static final Map<String, String> INFER_OPTIONS =
      Map.of(
          READ_MODE, "FAILFAST", "allowSingleQuotes", "false", "allowNonNumericNumbers", "false");

  /**
   * The field a parse puts the text of a document into where any of its values does not fit the
   * shape it is parsed with. Its name cannot be an element's.
   */
  @Nonnull private static final String CORRUPT = "__corrupt_record";

  /**
   * The field every resource carries, which a parse of JSON files always reads, so that its query
   * needs a field beside the kept text.
   */
  @Nonnull private static final String RESOURCE_TYPE = "resourceType";

  /**
   * The shape the text of a document that a parse kept is parsed again with: no field but the one
   * the text is kept in. Every value is skipped, so none can fail to fit, but each is still read to
   * its end, so the text is kept again only where it is not JSON, at whatever depth.
   */
  @Nonnull
  private static final StructType SYNTAX_ONLY =
      new StructType().add(CORRUPT, DataTypes.StringType, true);

  /**
   * The options every parse of the data is made with. A value that does not fit the shape, such as
   * a string or a number too large where an integer is parsed, is null, and the rest of its
   * resource is kept, so that no value fails a read (ADR-0010, ADR-0012). Content that is not JSON
   * still fails it, as {@link #wellFormed} finds, with the strictness inference has.
   */
  @Nonnull
  private static final Map<String, String> PARSE_OPTIONS =
      Map.of(
          READ_MODE,
          "PERMISSIVE",
          "columnNameOfCorruptRecord",
          CORRUPT,
          "allowSingleQuotes",
          "false",
          "allowNonNumericNumbers",
          "false");

  /** The message a read fails with on a document that is not JSON. */
  @Nonnull
  private static final String NOT_JSON =
      "Malformed record in parsing: a FHIR JSON document is not well-formed JSON.";

  /** The message a read fails with when the JSON document is not an object. */
  @Nonnull
  private static final String NOT_OBJECT =
      "Malformed record in parsing: a FHIR JSON document is not a JSON object.";

  @Nonnull private static final JsonFactory JSON_FACTORY = new JsonFactory();

  /** Classifies documents only after the struct parser rejected them. */
  @Nonnull
  private static final UserDefinedFunction IS_NON_OBJECT =
      functions.udf((UDF1<String, Boolean>) FhirJsonReader::isJsonNonObject, DataTypes.BooleanType);

  /**
   * The reader option that leaves out of an inferred schema a field holding only {@code null},
   * {@code []} or {@code {}} in every row, which inference would otherwise type as text or as an
   * array of text, so that such a field is absent rather than failing the schema check (R18).
   */
  @Nonnull private static final String DROP_FIELD_IF_ALL_NULL = "dropFieldIfAllNull";

  /**
   * Matches a document that holds a character other than JSON whitespace. Only the space, tab,
   * carriage return and line feed are whitespace to JSON and to the parser Spark reads JSON with,
   * which skips a document of nothing else and fails on any other character, such as a form feed.
   */
  @Nonnull private static final String NOT_BLANK = "[^ \\t\\r\\n]";

  /** The message a read with a schema fails with on a null document. */
  @Nonnull
  private static final String NULL_DOCUMENT =
      "Malformed record in parsing: a FHIR JSON document is null. Parse mode: FAILFAST.";

  /** Splits a bundle into the resources of one type it carries. */
  @Nonnull
  private static final UserDefinedFunction SPLIT = BundleResource.splitter(JsonBundles::split);

  @Nonnull private final SparkSession spark;

  @Nonnull private final ResourceTransformer transformer;

  @Nonnull private final DefinedSchemaLogic defined;

  /** Whether a batch read with a defined schema infers and checks its input. */
  private final boolean checksInput;

  FhirJsonReader(
      @Nonnull final SparkSession spark,
      @Nonnull final ResourceTransformer transformer,
      @Nonnull final DefinedSchemaLogic defined) {
    this(spark, transformer, defined, true);
  }

  private FhirJsonReader(
      @Nonnull final SparkSession spark,
      @Nonnull final ResourceTransformer transformer,
      @Nonnull final DefinedSchemaLogic defined,
      final boolean checksInput) {
    this.spark = spark;
    this.transformer = transformer;
    this.defined = defined;
    this.checksInput = checksInput;
  }

  /**
   * Returns a reader whose reads with a defined schema do not infer and check their input, so that
   * a batch is read as a stream is read: only the defined schema is checked, a value that does not
   * fit its field is absent, content the schema does not describe is dropped without a warning, and
   * a document that is not JSON fails the read while it runs, rather than before it starts. This
   * saves the pass over the input that inference takes. A read without a schema is checked as
   * before.
   *
   * @return the reader
   */
  @Nonnull
  public FhirJsonReader withoutInputCheck() {
    return new FhirJsonReader(spark, transformer, defined, false);
  }

  /**
   * Reads files of newline-delimited FHIR JSON into this layout.
   *
   * @param resourceType the type of every resource the files carry
   * @param path the path to read from, which may name a file or a directory
   * @return the resources, in this layout
   * @throws IllegalArgumentException if the type is {@code Bundle} or is not a resource type
   * @throws NonConformantSchemaException if the schema inferred from the files does not comply with
   *     the definitions
   */
  @Nonnull
  public Dataset<Row> read(@Nonnull final String resourceType, @Nonnull final String path) {
    final ResourceDefinition resource = transformer.requireStorable(resourceType);
    final StructType inferred =
        conforming(
            resource,
            CaseSensitiveInference.infer(
                spark, isolated -> inferring(isolated).json(path).schema()));
    return FhirReader.marked(transformer.toLayout(resourceType, parsed(spark, inferred, path)));
  }

  /**
   * {@inheritDoc}
   *
   * <p>The files are newline-delimited FHIR JSON, and every resource they carry is of the type
   * asked for.
   */
  @Override
  @Nonnull
  public Dataset<Row> read(
      @Nonnull final String resourceType,
      @Nonnull final String path,
      @Nonnull final StructType schema) {
    final StructType observed = defined.observedShape(resourceType, schema);
    // Files are always read in a batch, so their input is checked as a read without a schema
    // checks it, unless the check is turned off (ADR-0010).
    if (checksInput) {
      requireConforming(
          transformer.requireStorable(resourceType),
          inferred(spark, isolated -> inferring(isolated).json(path)));
    }
    return Projection.project(
        defined.transformer().toLayout(resourceType, parsed(spark, observed, path)),
        defined.layoutSchema(resourceType, schema));
  }

  /**
   * {@inheritDoc}
   *
   * <p>Every document is a resource of the type asked for, as for files.
   */
  @Override
  @Nonnull
  public Dataset<Row> read(
      @Nonnull final String resourceType, @Nonnull final Dataset<String> documents) {
    final ResourceDefinition resource = transformer.requireStorable(resourceType);
    final SparkSession session = documents.sparkSession();
    final StructType inferred =
        conforming(
            resource,
            CaseSensitiveInference.infer(
                session,
                isolated ->
                    inferring(isolated)
                        .json(CaseSensitiveInference.documentsIn(isolated, documents))
                        .schema()));
    return FhirReader.marked(
        transformer.toLayout(
            resourceType,
            wellFormed(
                session
                    .read()
                    .options(PARSE_OPTIONS)
                    .schema(withCorrupt(inferred))
                    .json(documents))));
  }

  /**
   * {@inheritDoc}
   *
   * <p>Each document is parsed with the shape the schema gives, once a batch has passed the check.
   * Blank and null documents are handled as Spark's JSON reader handles them in fail-fast mode, as
   * they are in a read without a schema: a document that is empty or holds only JSON whitespace
   * (spaces, tabs, carriage returns and line feeds) gives no row, and a null document fails the
   * read. Other documents can differ: a top-level JSON array, for one, is read without a schema but
   * fails with one. A null document fails with Spark's {@code USER_RAISED_EXCEPTION} and a message
   * naming it, where a read without a schema fails with {@code MALFORMED_RECORD_IN_PARSING}.
   */
  @Override
  @Nonnull
  public Dataset<Row> read(
      @Nonnull final String resourceType,
      @Nonnull final Dataset<String> documents,
      @Nonnull final StructType schema) {
    final StructType observed = defined.observedShape(resourceType, schema);
    final Column text = functions.col(documents.columns()[0]);
    // Parsing with a shape turns a blank or null document into a resource with every element
    // absent, so both are dealt with first, as Spark's JSON reader deals with them: a blank
    // document is dropped and a null one fails the read.
    final Dataset<String> nonBlank =
        documents.filter(
            functions
                .when(text.isNull(), functions.raise_error(functions.lit(NULL_DOCUMENT)))
                .otherwise(text.rlike(NOT_BLANK)));
    if (checksInput && !documents.isStreaming()) {
      requireConforming(
          transformer.requireStorable(resourceType),
          inferred(
              documents.sparkSession(),
              isolated ->
                  inferring(isolated)
                      .json(CaseSensitiveInference.documentsIn(isolated, nonBlank))));
    }
    final Dataset<Row> parsed =
        nonBlank
            .select(once(parse(text, observed)).alias(BundleResource.PARSED))
            .filter(wellFormed(functions.col(BundleResource.PARSED)));
    return Projection.project(
        parsed.select(
            defined
                .transformer()
                .toLayout(
                    resourceType,
                    observed,
                    functions.col(BundleResource.PARSED),
                    UnaryOperator.identity())),
        defined.layoutSchema(resourceType, schema));
  }

  /**
   * {@inheritDoc}
   *
   * <p>Each bundle is read with a streaming parse, which takes out the text of each entry's
   * resource of the type asked for. Those are then read as any other documents of the type, so they
   * are inferred apart from the bundle's resources of other types, and what is stored is what the
   * same resources store when read one per row (ticket 32). Text that is not JSON fails the read,
   * as does a document that is not a bundle.
   */
  @Override
  @Nonnull
  public Dataset<Row> readBundles(
      @Nonnull final String resourceType, @Nonnull final Dataset<String> bundles) {
    final ResourceDefinition resource = transformer.requireStorable(resourceType);
    final Dataset<Row> resources = BundleResource.resources(bundles, SPLIT, resourceType);
    final StructType observed =
        conforming(
            resource,
            CaseSensitiveInference.infer(
                bundles.sparkSession(),
                isolated ->
                    inferring(isolated)
                        .json(
                            CaseSensitiveInference.documentsIn(
                                isolated,
                                resources
                                    .select(BundleResource.DOCUMENT_COLUMN)
                                    .as(Encoders.STRING())))
                        .schema()));
    return FhirReader.marked(stored(resourceType, resources, observed, transformer));
  }

  /**
   * {@inheritDoc}
   *
   * <p>Each bundle is split as {@link #readBundles(String, Dataset)} splits it, and each resource
   * is parsed with the shape the schema gives, once a batch has passed the check.
   */
  @Override
  @Nonnull
  public Dataset<Row> readBundles(
      @Nonnull final String resourceType,
      @Nonnull final Dataset<String> bundles,
      @Nonnull final StructType schema) {
    final StructType observed = defined.observedShape(resourceType, schema);
    final Dataset<Row> resources = BundleResource.resources(bundles, SPLIT, resourceType);
    if (checksInput && !bundles.isStreaming()) {
      requireConforming(
          transformer.requireStorable(resourceType),
          inferred(
              bundles.sparkSession(),
              isolated ->
                  inferring(isolated)
                      .json(
                          CaseSensitiveInference.documentsIn(
                              isolated,
                              resources
                                  .select(BundleResource.DOCUMENT_COLUMN)
                                  .as(Encoders.STRING())))));
    }
    return Projection.project(
        stored(resourceType, resources, observed, defined.transformer()),
        defined.layoutSchema(resourceType, schema));
  }

  /**
   * Stores the resources split from bundles, parsed with the given shape, resolving their
   * references through the resolutions beside them.
   */
  @Nonnull
  private static Dataset<Row> stored(
      @Nonnull final String resourceType,
      @Nonnull final Dataset<Row> resources,
      @Nonnull final StructType observed,
      @Nonnull final ResourceTransformer transformer) {
    // Each resource is parsed once, and stored from what it holds.
    final Dataset<Row> parsed =
        resources
            .withColumn(
                BundleResource.PARSED,
                once(parse(functions.col(BundleResource.DOCUMENT_COLUMN), observed)))
            .filter(wellFormed(functions.col(BundleResource.PARSED)));
    final Column references = functions.col(BundleResource.REFERENCES_COLUMN);
    return parsed.select(
        transformer.toLayout(
            resourceType,
            observed,
            functions.col(BundleResource.PARSED),
            reference -> BundleResource.resolve(reference, references)));
  }

  /**
   * Returns a parse as a generator of one row, so that the filter that fails the read on a document
   * that is not JSON can sit over it without parsing the document again or being left out. Spark
   * moves a filter below a projection by repeating what the projection computes, and leaves out a
   * projection whose result a query, such as a count, does not need; it does neither to a generator
   * whose output the filter names.
   */
  @Nonnull
  private static Column once(@Nonnull final Column parse) {
    return functions.explode(functions.array(parse));
  }

  /** Parses JSON text with the given shape, as {@link #PARSE_OPTIONS} parses it. */
  @Nonnull
  private static Column parse(@Nonnull final Column text, @Nonnull final StructType observed) {
    return functions.from_json(text, withCorrupt(observed), PARSE_OPTIONS);
  }

  /** Reads files of JSON with the given shape, as {@link #PARSE_OPTIONS} parses them. */
  @Nonnull
  private static Dataset<Row> parsed(
      @Nonnull final SparkSession session,
      @Nonnull final StructType observed,
      @Nonnull final String path) {
    return wellFormed(
        session.read().options(PARSE_OPTIONS).schema(withCorrupt(observed)).json(path));
  }

  /**
   * Returns a shape with the fields a parse needs beside its own: the field the text of a document
   * is put into where a value does not fit or the document is not JSON, and the resource type,
   * since Spark refuses a read of JSON files that references no field but that one.
   */
  @Nonnull
  private static StructType withCorrupt(@Nonnull final StructType observed) {
    final StructType typed =
        List.of(observed.fieldNames()).contains(RESOURCE_TYPE)
            ? observed
            : observed.add(RESOURCE_TYPE, DataTypes.StringType, true);
    return typed.add(CORRUPT, DataTypes.StringType, true);
  }

  /**
   * Returns a condition, true of every row, that fails the read on a document that is not JSON. A
   * parse keeps the text of such a document, and also of one whose values do not all fit its shape,
   * so the kept text is parsed again with {@link #SYNTAX_ONLY}, which only a document that is not
   * JSON fails. The fields a parse read cannot tell the two apart, since Spark keeps the fields
   * before and beside a structure that holds an error of either kind.
   */
  @Nonnull
  private static Column wellFormed(@Nonnull final Column parsed) {
    return notJson(parsed.getField(CORRUPT));
  }

  /**
   * Fails the read on a row of JSON files that is not JSON, as {@link #wellFormed(Column)} does,
   * and leaves out the field the parse kept the text of a document in. Spark refuses a read of JSON
   * files whose query needs no field but the kept text, so the condition also names the resource
   * type, in a test true of every row.
   */
  @Nonnull
  private static Dataset<Row> wellFormed(@Nonnull final Dataset<Row> rows) {
    final Column resourceType = functions.col(RESOURCE_TYPE);
    return rows.filter(
            notJson(functions.col(CORRUPT)).and(resourceType.isNull().or(resourceType.isNotNull())))
        .drop(CORRUPT);
  }

  /**
   * Returns a condition, true of every row, that fails the read where a document is not JSON: its
   * text was kept, and it fails the parse with {@link #SYNTAX_ONLY}. Whether the resource type was
   * read says nothing of this, since a document can lack one, and a value that does not fit can
   * leave the fields beside it unread.
   */
  @Nonnull
  private static Column notJson(@Nonnull final Column corrupt) {
    final Column syntaxError =
        functions.from_json(corrupt, SYNTAX_ONLY, PARSE_OPTIONS).getField(CORRUPT).isNotNull();
    final Column message =
        functions.when(IS_NON_OBJECT.apply(corrupt), NOT_OBJECT).otherwise(NOT_JSON);
    return functions
        .when(corrupt.isNotNull().and(syntaxError), functions.raise_error(message))
        .otherwise(functions.lit(true));
  }

  /** Returns whether the document is valid JSON with a root other than an object. */
  private static boolean isJsonNonObject(@Nullable final String text) {
    if (text == null) {
      return false;
    }
    try (final JsonParser parser = JSON_FACTORY.createParser(text)) {
      final JsonToken first = parser.nextToken();
      if (first == null || first == JsonToken.START_OBJECT) {
        return false;
      }
      parser.skipChildren();
      return parser.nextToken() == null;
    } catch (final IOException e) {
      return false;
    }
  }

  /**
   * Checks the schema Spark inferred from resources of a type against the definitions, before any
   * row is stored (FR-004), returning it without the fields the check drops. The resources are then
   * read in the caller's session with that schema, which holds no two names that differ only in
   * case, so that the caller's case-insensitive default has nothing to merge (R40).
   */
  @Nonnull
  private static StructType conforming(
      @Nonnull final ResourceDefinition resource, @Nonnull final StructType inferred) {
    return SchemaCheck.inferredJson(resource, inferred);
  }

  /** Infers the schema of JSON input in a session isolated from the caller's. */
  @Nonnull
  private static StructType inferred(
      @Nonnull final SparkSession session,
      @Nonnull final Function<SparkSession, Dataset<Row>> input) {
    return CaseSensitiveInference.infer(session, isolated -> input.apply(isolated).schema());
  }

  /**
   * Checks the input of a batch read with a schema defined up front, as a read without one checks
   * it, before any row is stored. The defined schema, not the inferred one, then gives the shape
   * the input is stored in, so only the check's failures and its warning of dropped fields remain.
   */
  private static void requireConforming(
      @Nonnull final ResourceDefinition resource, @Nonnull final StructType inferred) {
    conforming(resource, inferred);
  }

  @Nonnull
  private static DataFrameReader inferring(@Nonnull final SparkSession session) {
    return session.read().options(INFER_OPTIONS).option(DROP_FIELD_IF_ALL_NULL, true);
  }
}
