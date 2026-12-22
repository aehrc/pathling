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

package au.csiro.pathling.library.io.source;

import static au.csiro.pathling.library.io.source.SchemaSetSources.DATASETS;
import static au.csiro.pathling.library.io.source.SchemaSetSources.DELTA;
import static au.csiro.pathling.library.io.source.SchemaSetSources.PARQUET;
import static au.csiro.pathling.library.io.source.SchemaSetSources.TABLES;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.transform;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import au.csiro.pathling.encoders.AnsiTestSupport;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.TestHelpers;
import au.csiro.pathling.schema.SchemaConfiguration;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.annotation.Nonnull;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import scala.jdk.javaapi.CollectionConverters;

/**
 * Tests that every stored source reads data that another producer wrote in the Parquet on FHIR
 * layout: unsigned integers that Spark reads as {@code bigint} become {@code int}, and a field that
 * has an annotation's name, but is not that annotation, is left out, so that queries give the
 * answers they give over data without it (#3042).
 */
class StoredConformanceSourceTest {

  private static final String OBSERVATION = "Observation";

  private static final String CLAIM = "Claim";

  private static final List<String> OBSERVATIONS =
      List.of(
          "{\"resourceType\":\"Observation\",\"id\":\"o1\",\"effectiveDateTime\":\"2020-01-01\","
              + "\"valueQuantity\":"
              + quantity("2", "g")
              + ",\"component\":[{\"valueQuantity\":"
              + quantity("500", "mg")
              + "},{\"valueQuantity\":"
              + quantity("3", "g")
              + "}]}",
          "{\"resourceType\":\"Observation\",\"id\":\"o2\",\"effectiveDateTime\":\"1990-01-01\","
              + "\"valueQuantity\":"
              + quantity("5", "mg")
              + "}",
          "{\"resourceType\":\"Observation\",\"id\":\"o3\"}");

  private static final List<String> CLAIMS =
      List.of(
          "{\"resourceType\":\"Claim\",\"id\":\"c1\",\"status\":\"active\","
              + "\"extension\":[{\"url\":\"http://example.org/e\",\"valueUnsignedInt\":7}],"
              + "\"item\":[{\"sequence\":1,\"careTeamSequence\":[1,2]},{\"sequence\":2}]}",
          "{\"resourceType\":\"Claim\",\"id\":\"c2\",\"status\":\"active\"}");

  /** A view whose columns read every kind of annotation, at the root and beneath an array. */
  private static final String OBSERVATION_VIEW =
      view(
          OBSERVATION,
          "id",
          "value.ofType(Quantity).value",
          "value.ofType(Quantity) > 1 'g'",
          "value.ofType(Quantity) = 2000 'mg'",
          "effective.ofType(dateTime) > @2000-01-01",
          "component.where(value.ofType(Quantity) > 1 'g').count()",
          "component.where(value.ofType(Quantity).value > 100).count()");

  @TempDir static Path warehouse;

  private static SparkSession spark;
  private static PathlingContext context;

  /** The Observations with the annotations Pathling stores. */
  private static Dataset<Row> annotated;

  /** The Observations without annotations. */
  private static Dataset<Row> unannotated;

  /** The answers of the view over the Observations without annotations. */
  private static List<String> expected;

  @TempDir Path directory;

  private String database;
  private ListAppender<ILoggingEvent> logs;

  /** Set up Spark, with a warehouse in a temporary directory, the Pathling context and the data. */
  @BeforeAll
  static void setUp() {
    spark =
        AnsiTestSupport.configureAnsiMode(
            TestHelpers.sparkBuilder()
                .config("spark.sql.warehouse.dir", warehouse.resolve("spark-warehouse").toString())
                .getOrCreate());
    context = PathlingContext.create(spark);
    annotated = context.encode(documents(OBSERVATIONS), OBSERVATION).cache();
    unannotated =
        PathlingContext.builder(spark)
            .schemaConfiguration(
                SchemaConfiguration.builder()
                    .enableNumericAnnotation(false)
                    .enableRangeAnnotation(false)
                    .enableCanonicalAnnotation(false)
                    .build())
            .build()
            .encode(documents(OBSERVATIONS), OBSERVATION)
            .cache();
    expected = answers(context.read().datasets().dataset(OBSERVATION, unannotated));
  }

  /** Stop Spark. */
  @AfterAll
  static void tearDown() {
    spark.stop();
  }

  /** Give each test a database of its own, and capture what Pathling logs. */
  @BeforeEach
  void createDatabaseAndCaptureLogs() {
    database = "db_" + UUID.randomUUID().toString().replace("-", "");
    spark.sql("CREATE DATABASE " + database);
    logs = new ListAppender<>();
    logs.start();
    logger().addAppender(logs);
  }

  /** Stop capturing the log. */
  @AfterEach
  void releaseLogs() {
    logger().detachAppender(logs);
  }

  /**
   * An annotation that is not usable, because it has another type, lacks a field of its group, or
   * is one of the canonical pair without the other, is left out with one warning naming its paths,
   * and the queries give the answers they give without it. Its values are wrong, so that a query
   * that reads one is found.
   */
  @ParameterizedTest(name = "{0}, schema set: {1}, {2}")
  @MethodSource("unusableAnnotations")
  void anUnusableAnnotationIsLeftOut(
      @Nonnull final String kind,
      final boolean schemaSet,
      @Nonnull final String name,
      @Nonnull final UnaryOperator<Column> quantities,
      @Nonnull final UnaryOperator<Column> dates,
      @Nonnull final List<String> dropped) {
    final QueryableDataSource source = open(kind, schemaSet, alter(quantities, dates));

    assertEquals(expected, answers(source));
    assertEquals(
        List.of(
            "Observation: dropped stored annotations that cannot be used, which queries compute"
                + " instead; annotate the data before appending it to an annotated table: "
                + String.join(", ", dropped)),
        warnings());
    final StructType read = source.read(OBSERVATION).schema();
    if (schemaSet) {
      // The projection onto the schema of the set annotates the data again.
      assertEquals(annotated.schema().simpleString(), read.simpleString());
    } else {
      dropped.forEach(path -> assertFalse(paths(read, "").contains(path), path));
    }
  }

  @Nonnull
  static Stream<Arguments> unusableAnnotations() {
    final UnaryOperator<Column> unchanged = UnaryOperator.identity();
    final List<String> numeric =
        List.of("valueQuantity._value.__numeric", "component.valueQuantity._value.__numeric");
    final List<String> canonical =
        List.of(
            "valueQuantity.__canonical_code",
            "valueQuantity.__canonical_value_exact",
            "component.valueQuantity.__canonical_code",
            "component.valueQuantity.__canonical_value_exact");
    return storedKindsWithAndWithoutASchemaSet()
        .flatMap(
            source ->
                Stream.of(
                        arguments(
                            "a numeric annotation as a string",
                            changed(q -> q.withField("_value.__numeric", lit("999"))),
                            unchanged,
                            numeric),
                        arguments(
                            "a numeric annotation as DECIMAL(38,6)",
                            changed(
                                q ->
                                    q.withField(
                                        "_value.__numeric",
                                        lit(999).cast(DataTypes.createDecimalType(38, 6)))),
                            unchanged,
                            numeric),
                        arguments(
                            "a canonical code as an integer",
                            changed(q -> q.withField("__canonical_code", lit(1))),
                            unchanged,
                            canonical),
                        arguments(
                            "a canonical value without its scale",
                            changed(
                                q ->
                                    q.withField("__canonical_value_exact", struct(unscaled(999L)))),
                            unchanged,
                            canonical),
                        arguments(
                            "a canonical value with its scale as bigint",
                            changed(
                                q ->
                                    q.withField(
                                        "__canonical_value_exact",
                                        struct(unscaled(999L), lit(0L).alias("scale")))),
                            unchanged,
                            canonical),
                        arguments(
                            "a canonical code alone",
                            changed(
                                q ->
                                    without(
                                        q.withField("__canonical_code", lit("kg")),
                                        "__canonical_value_exact")),
                            unchanged,
                            canonical.stream().filter(path -> path.endsWith("code")).toList()),
                        arguments(
                            "a canonical value alone",
                            changed(
                                q ->
                                    without(
                                        q.withField(
                                            "__canonical_value_exact",
                                            struct(unscaled(999L), lit(0).alias("scale"))),
                                        "__canonical_code")),
                            unchanged,
                            canonical.stream().filter(path -> path.endsWith("exact")).toList()),
                        arguments(
                            "the start of a range as a string",
                            unchanged,
                            changed(d -> d.withField("__start", lit("1800-01-01"))),
                            List.of("_effectiveDateTime.__start")),
                        arguments(
                            "both bounds of a range as strings",
                            unchanged,
                            changed(
                                d ->
                                    d.withField("__start", lit("1800-01-01"))
                                        .withField("__end", lit("1800-01-01"))),
                            List.of("_effectiveDateTime.__start", "_effectiveDateTime.__end")))
                    .map(
                        fixture ->
                            arguments(
                                Stream.concat(
                                        Arrays.stream(source.get()), Arrays.stream(fixture.get()))
                                    .toArray())));
  }

  /**
   * A group annotation whose fields are in another order, or which has a field that the
   * specification does not give it, is the annotation: it is kept, without a warning, and the
   * queries read its fields by name.
   */
  @ParameterizedTest(name = "{0}, schema set: {1}, {2}")
  @MethodSource("usableAnnotations")
  void aGroupAnnotationIsReadByTheNamesOfItsFields(
      @Nonnull final String kind,
      final boolean schemaSet,
      @Nonnull final String name,
      @Nonnull final UnaryOperator<Column> quantities) {
    final QueryableDataSource source =
        open(kind, schemaSet, alter(quantities, UnaryOperator.identity()));

    assertEquals(expected, answers(source));
    assertEquals(List.of(), warnings());
    assertEquals(
        annotated.schema().simpleString(), source.read(OBSERVATION).schema().simpleString());
  }

  @Nonnull
  static Stream<Arguments> usableAnnotations() {
    return storedKindsWithAndWithoutASchemaSet()
        .flatMap(
            source ->
                Stream.of(
                        arguments(
                            "scale before value",
                            changed(
                                q ->
                                    q.withField(
                                        "__canonical_value_exact",
                                        struct(exact(q, "scale"), exact(q, "value"))))),
                        arguments(
                            "an extra field",
                            changed(
                                q ->
                                    q.withField(
                                        "__canonical_value_exact",
                                        struct(
                                            lit("x").alias("note"),
                                            exact(q, "value"),
                                            exact(q, "scale"))))))
                    .map(
                        fixture ->
                            arguments(
                                Stream.concat(
                                        Arrays.stream(source.get()), Arrays.stream(fixture.get()))
                                    .toArray())));
  }

  /**
   * An {@code unsignedInt} or a {@code positiveInt} stored as {@code bigint} is read as {@code
   * int}, at any depth, with no warning.
   */
  @ParameterizedTest(name = "{0}, schema set: {1}")
  @MethodSource("storedKindsWithAndWithoutASchemaSet")
  void unsignedIntegersAreReadAsInt(@Nonnull final String kind, final boolean schemaSet) {
    final Dataset<Row> claims = context.encode(documents(CLAIMS), CLAIM);
    final Dataset<Row> stored = asBigint(claims);
    assertTrue(stored.schema().simpleString().contains("bigint"));

    final Dataset<Row> read =
        open(kind, schemaSet, CLAIM, stored, claims.schema()).read(CLAIM).orderBy("id");

    assertEquals(claims.schema().simpleString(), read.schema().simpleString());
    assertEquals(claims.orderBy("id").collectAsList(), read.collectAsList());
    assertEquals(List.of(), warnings());
  }

  /** An unsigned integer is converted beside unknown fields whose names differ only in case. */
  @Test
  void anUnsignedIntegerIsReadBesideUnknownFieldsThatDifferOnlyInCase() {
    final Dataset<Row> stored =
        spark.sql(
            "SELECT 'Claim' AS resourceType, 'c1' AS id, array(named_struct('sequence', 5L,"
                + " '__Foo', 'a', '__foo', 'b')) AS item");
    final QueryableDataSource source = context.read().datasets().dataset(CLAIM, stored);

    assertEquals(
        List.of("[c1,5]"),
        source
            .view(CLAIM)
            .json(view(CLAIM, "id", "item.sequence.first()"))
            .execute()
            .collectAsList()
            .stream()
            .map(Row::toString)
            .toList());
    assertEquals(List.of(), warnings());
  }

  /** A value beyond the range of {@code int} is absent, and does not reach the FHIR written. */
  @ParameterizedTest(name = "{0}, schema set: {1}")
  @MethodSource("storedKindsWithAndWithoutASchemaSet")
  void anUnsignedIntegerBeyondIntIsAbsent(@Nonnull final String kind, final boolean schemaSet) {
    final Dataset<Row> claims = context.encode(documents(CLAIMS), CLAIM);
    final Dataset<Row> stored =
        asBigint(claims)
            .withColumn(
                "item",
                transform(
                    col("item"),
                    item ->
                        item.withField(
                            "sequence", item.getField("sequence").plus(lit(2_147_483_646L)))));

    final Dataset<Row> read = open(kind, schemaSet, CLAIM, stored, claims.schema()).read(CLAIM);

    final List<Integer> sequences =
        read.filter("id = 'c1'").selectExpr("item.sequence").first().getList(0);
    assertEquals(Arrays.asList(2_147_483_647, null), sequences);
    final String json =
        context
            .decode(read.filter("id = 'c1'"), CLAIM, PathlingContext.FHIR_JSON)
            .collectAsList()
            .get(0);
    assertFalse(json.contains("2147483648"), json);
  }

  /**
   * Data with {@code bigint} columns and data that Pathling encoded are written to one table, in
   * either order, whose columns are {@code int}, and which is then read back (#3042, point 2).
   */
  @ParameterizedTest(name = "{0} into {1}, Pathling first: {2}")
  @MethodSource("storedKindsAndTargets")
  void unsignedIntegersAreWrittenBesideTheDataThatPathlingEncodes(
      @Nonnull final String kind, @Nonnull final String target, final boolean pathlingFirst) {
    final Dataset<Row> claims = context.encode(documents(CLAIMS), CLAIM);
    final QueryableDataSource encoded = context.read().datasets().dataset(CLAIM, claims);
    final QueryableDataSource other = open(kind, false, CLAIM, asBigint(claims), claims.schema());
    final String path = directory.resolve("target").toString();

    append(pathlingFirst ? encoded : other, target, path);
    assertEquals(
        claims.schema().simpleString(),
        PARQUET.equals(target)
            ? spark.read().parquet(path + "/Claim*.parquet").schema().simpleString()
            : spark.read().format(target).load(path + "/Claim.parquet").schema().simpleString());
    append(pathlingFirst ? other : encoded, target, path);

    final QueryableDataSource source =
        PARQUET.equals(target) ? context.read().parquet(path) : context.read().delta(path);
    final Dataset<Row> read = source.read(CLAIM);
    assertEquals(claims.schema().simpleString(), read.schema().simpleString());
    assertEquals(
        claims.unionAll(claims).orderBy("id").collectAsList(), read.orderBy("id").collectAsList());
  }

  @Nonnull
  static Stream<Arguments> storedKindsAndTargets() {
    return storedKinds()
        .flatMap(
            kind ->
                Stream.of(PARQUET, DELTA)
                    .flatMap(
                        target ->
                            Stream.of(true, false).map(first -> arguments(kind, target, first))));
  }

  /**
   * Data read without its unusable annotations and then annotated is appended to an annotated
   * table, and the queries give the right answers for its rows. Without that step the rows hold
   * null for the annotation, which the queries read because the table carries it (#2923).
   */
  @ParameterizedTest(name = "{0} into {1}")
  @MethodSource("storedKindsAndAppendTargets")
  void dataAnnotatedBeforeItIsAppendedToAnAnnotatedTableIsQueriedCorrectly(
      @Nonnull final String kind, @Nonnull final String target) {
    final QueryableDataSource other =
        open(
            kind,
            false,
            alter(
                changed(
                    q ->
                        without(
                            q.withField("_value.__numeric", lit("999"))
                                .withField("__canonical_code", lit("kg")),
                            "__canonical_value_exact")),
                changed(d -> d.withField("__start", lit("1800-01-01")))));
    final String path = directory.resolve("target").toString();
    append(context.read().datasets().dataset(OBSERVATION, annotated), target, path);

    append(
        context
            .read()
            .datasets()
            .dataset(OBSERVATION, context.annotate(other.read(OBSERVATION), OBSERVATION)),
        target,
        path);

    final QueryableDataSource table =
        PARQUET.equals(target) ? context.read().parquet(path) : context.read().delta(path);
    assertEquals(
        annotated.schema().simpleString(), table.read(OBSERVATION).schema().simpleString());
    assertEquals(
        expected.stream().flatMap(answer -> Stream.of(answer, answer)).toList(), answers(table));
  }

  @Nonnull
  static Stream<Arguments> storedKindsAndAppendTargets() {
    return storedKinds()
        .flatMap(kind -> Stream.of(PARQUET, DELTA).map(target -> arguments(kind, target)));
  }

  /** One warning is logged for a resource type, however many times a source is read. */
  @ParameterizedTest
  @MethodSource("storedKinds")
  void theWarningIsNotRepeatedByEveryRead(@Nonnull final String kind) {
    final QueryableDataSource source =
        open(
            kind,
            false,
            alter(changed(q -> q.withField("__canonical_code", lit(1))), UnaryOperator.identity()));

    source.read(OBSERVATION);
    source.read(OBSERVATION);
    final QueryableDataSource derived = source.map((type, dataset) -> dataset.limit(1));
    derived.read(OBSERVATION);
    derived.read(OBSERVATION);
    source.filterByResourceType(OBSERVATION::equals).read(OBSERVATION);

    assertEquals(1, warnings().size(), () -> String.join("\n", warnings()));
  }

  /**
   * An annotation that is correct in its type is read as it is stored, even where its value is
   * wrong, so it is not computed again. A schema set annotates the data again, as the projection
   * always has, so it is not used here.
   */
  @ParameterizedTest
  @MethodSource("storedKinds")
  void aCorrectAnnotationIsReadAsItIsStored(@Nonnull final String kind) {
    final QueryableDataSource source =
        open(
            kind,
            false,
            alter(
                changed(
                    q ->
                        q.withField(
                                "_value.__numeric",
                                lit(999).cast(DataTypes.createDecimalType(38, 8)))
                            .withField("__canonical_code", lit("g"))
                            .withField(
                                "__canonical_value_exact",
                                struct(unscaled(1500L), lit(3).alias("scale")))),
                changed(
                    d ->
                        d.withField("__start", lit("1800-01-01").cast(DataTypes.TimestampType))
                            .withField("__end", lit("1800-01-01").cast(DataTypes.TimestampType)))));

    // The wrong numbers make every quantity 1.5 g by its canonical form and 999 by its value.
    final List<String> answers = answers(source);
    assertTrue(answers.get(0).endsWith(",true,false,false,2,2]"), answers.get(0));
    assertTrue(answers.get(1).endsWith(",true,false,false,0,0]"), answers.get(1));
    assertEquals(List.of(), warnings());
  }

  /** Stored data that needs no change is read with the plan of the stored data alone. */
  @ParameterizedTest
  @ValueSource(strings = {PARQUET, DELTA, TABLES})
  void storedDataThatNeedsNoChangeIsReadWithoutAProjection(@Nonnull final String kind) {
    final Dataset<Row> read = open(kind, false, annotated).read(OBSERVATION);

    final String plan = read.queryExecution().analyzed().toString();
    assertTrue(plan.contains("Relation"), plan);
    assertFalse(plan.contains("Project"), plan);
  }

  /** A dataset that needs no change is the one the source gives. */
  @Test
  void aDatasetThatNeedsNoChangeIsReturnedAsItIs() {
    final Dataset<Row> withUnknown = annotated.withColumn("__unknown", lit("u"));

    for (final Dataset<Row> dataset : List.of(annotated, unannotated, withUnknown)) {
      assertSame(
          dataset, context.read().datasets().dataset(OBSERVATION, dataset).read(OBSERVATION));
    }
    assertEquals(List.of(), warnings());
  }

  /**
   * The data Pathling encodes, whichever annotations it stores and whether or not a schema set
   * shapes it, has nothing to drop, half a canonical pair included.
   */
  @ParameterizedTest(name = "numeric {0}, range {1}, canonical {2}")
  @CsvSource({
    "true, true, true",
    "false, true, true",
    "true, false, true",
    "true, true, false",
    "false, false, false"
  })
  void whatPathlingWritesHasNothingToDrop(
      final boolean numeric, final boolean range, final boolean canonical) {
    final PathlingContext configured =
        PathlingContext.builder(spark)
            .schemaConfiguration(
                SchemaConfiguration.builder()
                    .enableNumericAnnotation(numeric)
                    .enableRangeAnnotation(range)
                    .enableCanonicalAnnotation(canonical)
                    .build())
            .build();
    // The quantity of the schema of the set lacks the elements the canonical form is computed from.
    final StructType narrow =
        StructType.fromDDL("resourceType STRING, id STRING, valueQuantity STRUCT<code: STRING>");
    final Dataset<Row> encoded = configured.encode(documents(OBSERVATIONS), OBSERVATION);
    final List<Dataset<Row>> outputs =
        List.of(
            encoded,
            configured.encodeWithSchema(
                documents(OBSERVATIONS), OBSERVATION, PathlingContext.FHIR_JSON, narrow),
            configured
                .read()
                .withSchemas(Map.of(OBSERVATION, narrow))
                .datasets()
                .dataset(OBSERVATION, encoded)
                .read(OBSERVATION),
            configured.annotate(unannotated, OBSERVATION));

    for (final Dataset<Row> output : outputs) {
      assertSame(output, context.read().datasets().dataset(OBSERVATION, output).read(OBSERVATION));
    }
    assertEquals(List.of(), warnings());
  }

  @Nonnull
  static Stream<String> storedKinds() {
    return Stream.of(PARQUET, DELTA, TABLES, DATASETS);
  }

  @Nonnull
  static Stream<Arguments> storedKindsWithAndWithoutASchemaSet() {
    return storedKinds().flatMap(kind -> Stream.of(arguments(kind, false), arguments(kind, true)));
  }

  /** Types a change of a quantity, or of a metadata group, that a test case makes. */
  @Nonnull
  private static UnaryOperator<Column> changed(@Nonnull final UnaryOperator<Column> change) {
    return change;
  }

  /** Returns the annotated Observations with their quantities and their dates changed. */
  @Nonnull
  private static Dataset<Row> alter(
      @Nonnull final UnaryOperator<Column> quantities, @Nonnull final UnaryOperator<Column> dates) {
    return annotated
        .withColumn("valueQuantity", quantities.apply(col("valueQuantity")))
        .withColumn("_effectiveDateTime", dates.apply(col("_effectiveDateTime")))
        .withColumn(
            "component",
            transform(
                col("component"),
                component ->
                    component.withField(
                        "valueQuantity", quantities.apply(component.getField("valueQuantity")))));
  }

  /** Returns a structure without one of its fields. */
  @Nonnull
  private static Column without(@Nonnull final Column structure, @Nonnull final String field) {
    return structure.dropFields(CollectionConverters.asScala(List.of(field)).toSeq());
  }

  @Nonnull
  private static Column unscaled(final long value) {
    return lit(value).cast(DataTypes.createDecimalType(38, 0)).alias("value");
  }

  @Nonnull
  private static Column exact(@Nonnull final Column quantity, @Nonnull final String field) {
    return quantity.getField("__canonical_value_exact").getField(field).alias(field);
  }

  /** Stores the Observations where a kind of source reads them, and opens the source. */
  @Nonnull
  private QueryableDataSource open(
      @Nonnull final String kind, final boolean schemaSet, @Nonnull final Dataset<Row> stored) {
    return open(kind, schemaSet, OBSERVATION, stored, unannotated.schema());
  }

  /**
   * Stores data of a resource type where a kind of source reads it, and opens the source, with a
   * schema set naming the type or without one.
   */
  @Nonnull
  private QueryableDataSource open(
      @Nonnull final String kind,
      final boolean schemaSet,
      @Nonnull final String resourceType,
      @Nonnull final Dataset<Row> stored,
      @Nonnull final StructType schema) {
    final DataSourceBuilder builder =
        schemaSet ? context.read().withSchemas(Map.of(resourceType, schema)) : context.read();
    if (DATASETS.equals(kind)) {
      return builder.datasets().dataset(resourceType, stored);
    }
    SchemaSetSources.write(kind, resourceType, stored, directory, database);
    return SchemaSetSources.open(kind, builder, directory, database);
  }

  private static void append(
      @Nonnull final QueryableDataSource source,
      @Nonnull final String target,
      @Nonnull final String path) {
    if (PARQUET.equals(target)) {
      source.write().saveMode("append").parquet(path);
    } else {
      source.write().saveMode("append").delta(path);
    }
  }

  /** Returns a dataset with every {@code int} as {@code bigint}, as Spark reads unsigned ones. */
  @Nonnull
  private static Dataset<Row> asBigint(@Nonnull final Dataset<Row> dataset) {
    return dataset.select(
        Arrays.stream(dataset.schema().fields())
            .map(field -> col(field.name()).cast(asBigint(field.dataType())).alias(field.name()))
            .toArray(Column[]::new));
  }

  @Nonnull
  private static DataType asBigint(@Nonnull final DataType type) {
    if (type instanceof final ArrayType array) {
      return DataTypes.createArrayType(asBigint(array.elementType()), array.containsNull());
    }
    if (type instanceof final StructType structure) {
      return DataTypes.createStructType(
          Arrays.stream(structure.fields())
              .map(
                  field ->
                      DataTypes.createStructField(
                          field.name(), asBigint(field.dataType()), field.nullable()))
              .toList());
    }
    return DataTypes.IntegerType.equals(type) ? DataTypes.LongType : type;
  }

  /** Returns the paths of every field of a type. */
  @Nonnull
  private static List<String> paths(@Nonnull final DataType type, @Nonnull final String prefix) {
    if (type instanceof final ArrayType array) {
      return paths(array.elementType(), prefix);
    }
    if (type instanceof final StructType structure) {
      return Arrays.stream(structure.fields())
          .flatMap(
              field ->
                  Stream.concat(
                      Stream.of(prefix + field.name()),
                      paths(field.dataType(), prefix + field.name() + ".").stream()))
          .toList();
    }
    return List.of();
  }

  /** Returns the answers of the view over the Observations of a source, one line for each. */
  @Nonnull
  private static List<String> answers(@Nonnull final QueryableDataSource source) {
    return source.view(OBSERVATION).json(OBSERVATION_VIEW).execute().collectAsList().stream()
        .map(Row::toString)
        .sorted()
        .toList();
  }

  @Nonnull
  private static String view(
      @Nonnull final String resourceType, @Nonnull final String... expressions) {
    final StringBuilder columns = new StringBuilder();
    for (int i = 0; i < expressions.length; i++) {
      columns
          .append(i == 0 ? "" : ",")
          .append("{\"name\":\"c")
          .append(i)
          .append("\",\"path\":\"")
          .append(expressions[i])
          .append("\"}");
    }
    return "{\"resource\":\"" + resourceType + "\",\"select\":[{\"column\":[" + columns + "]}]}";
  }

  @Nonnull
  private static String quantity(@Nonnull final String value, @Nonnull final String code) {
    return "{\"value\":"
        + value
        + ",\"system\":\"http://unitsofmeasure.org\",\"code\":\""
        + code
        + "\"}";
  }

  @Nonnull
  private static Dataset<Row> documents(@Nonnull final List<String> documents) {
    return spark.createDataset(documents, Encoders.STRING()).toDF();
  }

  /** Returns the warnings Pathling has logged since the test began. */
  @Nonnull
  private List<String> warnings() {
    return logs.list.stream()
        .filter(event -> event.getLevel().isGreaterOrEqual(Level.WARN))
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  @Nonnull
  private static Logger logger() {
    return (Logger) LoggerFactory.getLogger("au.csiro.pathling");
  }
}
