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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import jakarta.annotation.Nonnull;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

/**
 * Tests that stored data from another producer is presented as Pathling stores it: unsigned
 * integers as {@code int}, and without the fields that are named as an annotation and are not that
 * annotation (#3042).
 */
class StoredConformanceTest {

  private static final String ANSI = "spark.sql.ansi.enabled";

  private static final String WARNING =
      "Observation: dropped stored annotations that cannot be used, which queries compute instead;"
          + " annotate the data before appending it to an annotated table: ";

  private static final String CODE = "__canonical_code: STRING";

  private static final String EXACT =
      "__canonical_value_exact: STRUCT<value: DECIMAL(38,0), scale: INT>";

  private final SparkSession spark = TransformFixtures.spark();
  private final StoredConformance conformance = StoredConformance.of(TransformFixtures.DEFINITIONS);
  private final ListAppender<ILoggingEvent> logs = new ListAppender<>();

  private String ansi;

  /** Capture what the step logs, and note the ANSI setting, which a test may change. */
  @BeforeEach
  void captureLogs() {
    logs.start();
    logger().addAppender(logs);
    ansi = spark.conf().get(ANSI);
  }

  /** Stop capturing the log, and restore the ANSI setting. */
  @AfterEach
  void releaseLogs() {
    logger().detachAppender(logs);
    spark.conf().set(ANSI, ansi);
  }

  /** Each value that fits is kept, and any other becomes null, with ANSI mode on and off. */
  @ParameterizedTest(name = "ANSI: {0}")
  @ValueSource(booleans = {true, false})
  void anUnsignedIntegerKeepsAValueThatFitsAndLosesOneThatDoesNot(final boolean ansiEnabled) {
    spark.conf().set(ANSI, ansiEnabled);
    final List<Long> values =
        Arrays.asList(0L, 1L, 2_147_483_647L, 2_147_483_648L, 4_294_967_295L, null);
    final List<Integer> expected = Arrays.asList(0, 1, 2_147_483_647, null, null, null);
    final List<Row> rows = new ArrayList<>();
    for (int i = 0; i < values.size(); i++) {
      final Long value = values.get(i);
      rows.add(
          RowFactory.create(
              "a" + i,
              value,
              value,
              RowFactory.create(List.of(RowFactory.create("u", value))),
              List.of(RowFactory.create("u", value))));
    }
    final Dataset<Row> stored =
        spark.createDataFrame(
            rows,
            StructType.fromDDL(
                "id STRING, priority BIGINT, minutesDuration BIGINT, _status STRUCT<extension:"
                    + " ARRAY<STRUCT<url: STRING, valuePositiveInt: BIGINT>>>, extension"
                    + " ARRAY<STRUCT<url: STRING, valueUnsignedInt: BIGINT>>"));

    final Dataset<Row> conformed = conformance.conform("Appointment", stored);

    assertEquals(
        "struct<id:string,priority:int,minutesDuration:int,"
            + "_status:struct<extension:array<struct<url:string,valuePositiveInt:int>>>,"
            + "extension:array<struct<url:string,valueUnsignedInt:int>>>",
        conformed.schema().simpleString());
    for (final String path :
        List.of(
            "priority",
            "minutesDuration",
            "_status.extension[0].valuePositiveInt",
            "extension[0].valueUnsignedInt")) {
      assertEquals(
          expected,
          conformed.orderBy("id").selectExpr(path).collectAsList().stream()
              .map(row -> row.get(0))
              .toList(),
          path);
    }
    assertEquals(List.of(), warnings());
  }

  /**
   * The values are converted within structures and arrays, whose order, length and nulls stay as
   * they are.
   */
  @ParameterizedTest(name = "ANSI: {0}")
  @ValueSource(booleans = {true, false})
  void theValuesOfStructuresAndArraysAreConvertedInPlace(final boolean ansiEnabled) {
    spark.conf().set(ANSI, ansiEnabled);
    final Dataset<Row> timing =
        spark.sql(
            "SELECT * FROM VALUES (1, named_struct('repeat', named_struct('count',"
                + " 2147483648L, 'countMax', 3L))), (2, named_struct('repeat', NULL)), (3, NULL)"
                + " AS t(id, effectiveTiming)");
    final Dataset<Row> claims =
        spark.sql(
            "SELECT * FROM VALUES (1, array(named_struct('sequence', 2L, 'careTeamSequence',"
                + " array(3L, NULL, 4294967295L, 1L)), NULL, named_struct('sequence', 1L,"
                + " 'careTeamSequence', NULL))), (2, array()), (3, NULL) AS t(id, item)");

    assertEquals(
        List.of("[[[null,3]]]", "[[null]]", "[null]"),
        rows(
            conformance.conform(
                "Observation", timing.selectExpr("CAST(id AS STRING) id", "effectiveTiming")),
            "effectiveTiming"));
    final Dataset<Row> items =
        conformance.conform("Claim", claims.selectExpr("CAST(id AS STRING) id", "item"));
    assertEquals(
        "array<struct<sequence:int,careTeamSequence:array<int>>>",
        items.schema().apply("item").dataType().simpleString());
    assertEquals(
        List.of(
            "[[{\"sequence\":2,\"careTeamSequence\":[3,null,null,1]},null,{\"sequence\":1}]]",
            "[[]]",
            "[null]"),
        rows(items, "to_json(item)"));
  }

  /** Any other mismatch fails as before, {@code bigint} for a signed integer included. */
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "Patient | multipleBirthInteger BIGINT | multipleBirthInteger: expected integer (stored as"
            + " int), found bigint",
        "Observation | component ARRAY<STRUCT<valueInteger: BIGINT>> | component.valueInteger:"
            + " expected integer (stored as int), found bigint",
        "Appointment | priority STRING | priority: expected unsignedInt (stored as int), found"
            + " string",
        "Appointment | minutesDuration SMALLINT | minutesDuration: expected positiveInt (stored as"
            + " int), found smallint",
        "Appointment | priority ARRAY<BIGINT> | priority: expected unsignedInt, found an array of"
            + " bigint",
        "Patient | birthDate DATE | birthDate: expected date (stored as string), found date"
      })
  void anyOtherMismatchFails(
      @Nonnull final String resourceType,
      @Nonnull final String ddl,
      @Nonnull final String message) {
    final Dataset<Row> stored = empty(ddl);
    assertEquals(
        resourceType + ": " + message,
        assertThrows(
                NonConformantSchemaException.class, () -> conformance.conform(resourceType, stored))
            .getMessage());
  }

  /** What a field named as an annotation becomes, at each place the annotation may be. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("annotations")
  void aFieldThatIsNotTheAnnotationItIsNamedAsIsLeftOut(
      @Nonnull final String stored,
      @Nonnull final String conformed,
      @Nonnull final List<String> dropped) {
    assertEquals(
        StructType.fromDDL(conformed).simpleString(),
        conformance.conform("Observation", empty(stored)).schema().simpleString());
    assertEquals(
        dropped.isEmpty() ? List.of() : List.of(WARNING + String.join(", ", dropped)), warnings());
  }

  @Nonnull
  static Stream<Arguments> annotations() {
    final String numeric = "valueQuantity STRUCT<value: STRING, _value: STRUCT<id: STRING%s>>";
    final String range = "_effectiveDateTime STRUCT<id: STRING%s>";
    final String quantity = "valueQuantity STRUCT<code: STRING%s>";
    final String component = "component ARRAY<STRUCT<valueQuantity: STRUCT<code: STRING%s>>>";
    final String extension =
        "_status STRUCT<extension: ARRAY<STRUCT<url: STRING, valueQuantity: STRUCT<code:"
            + " STRING%s>>>>";
    final String both = "valueQuantity.__canonical_code, valueQuantity.__canonical_value_exact";
    final List<Arguments> cases = new ArrayList<>();
    for (final String type : List.of("STRING", "DOUBLE", "DECIMAL(38,6)", "DECIMAL(10,8)")) {
      cases.add(dropped(numeric, ", __numeric: " + type, "valueQuantity._value.__numeric"));
    }
    for (final String type : List.of("STRING", "TIMESTAMP_NTZ", "BIGINT", "DATE")) {
      cases.add(dropped(range, ", __start: " + type, "_effectiveDateTime.__start"));
      cases.add(dropped(range, ", __end: " + type, "_effectiveDateTime.__end"));
    }
    for (final String type :
        List.of(
            "STRUCT<value: DECIMAL(38,0)>",
            "STRUCT<scale: INT>",
            "STRUCT<value: DECIMAL(38,0), scale: BIGINT>",
            "STRUCT<value: DECIMAL(38,6), scale: INT>",
            "ARRAY<STRUCT<value: DECIMAL(38,0), scale: INT>>",
            "DECIMAL(38,0)",
            "STRING")) {
      cases.add(dropped(quantity, ", " + CODE + ", __canonical_value_exact: " + type, both));
    }
    cases.add(dropped(quantity, ", __canonical_code: INT, " + EXACT, both));
    cases.add(dropped(quantity, ", " + CODE, "valueQuantity.__canonical_code"));
    cases.add(dropped(quantity, ", " + EXACT, "valueQuantity.__canonical_value_exact"));
    cases.add(dropped(component, ", " + CODE, "component.valueQuantity.__canonical_code"));
    cases.add(dropped(extension, ", " + CODE, "_status.extension.valueQuantity.__canonical_code"));
    // One bound of a range is used without the other.
    cases.add(
        arguments(
            range.formatted(", __start: TIMESTAMP, __end: STRING"),
            range.formatted(", __start: TIMESTAMP"),
            "_effectiveDateTime.__end"));
    // A structure left without a field is left out, and so is one that held only that structure.
    cases.add(
        arguments(
            "id STRING, valueQuantity STRUCT<_value: STRUCT<__numeric: STRING>>, component"
                + " ARRAY<STRUCT<_valueDateTime: STRUCT<__start: STRING>>>",
            "id STRING",
            "valueQuantity._value.__numeric",
            "component._valueDateTime.__start"));
    // Correct annotations stay, wherever they are stored in the structure.
    for (final String field :
        List.of(", __end: TIMESTAMP, __start: TIMESTAMP", ", __end: TIMESTAMP")) {
      cases.add(arguments(range.formatted(field), range.formatted(field)));
    }
    cases.add(
        arguments(
            numeric.formatted(", __numeric: DECIMAL(38,8)"),
            numeric.formatted(", __numeric: DECIMAL(38,8)")));
    // A group is recognised with its fields in any order and with others, which are left out.
    for (final String group :
        List.of(
            "STRUCT<scale: INT, value: DECIMAL(38,0)>",
            "STRUCT<note: STRING, value: DECIMAL(38,0), scale: INT, x: STRUCT<y: INT>>")) {
      for (final String container : List.of(quantity, component, extension)) {
        cases.add(
            arguments(
                container.formatted(", __canonical_value_exact: " + group + ", " + CODE),
                container.formatted(", " + EXACT + ", " + CODE)));
      }
    }
    // A name that is no annotation where it is found is ignored, and kept as it is.
    for (final String field : List.of(", __foo: INT", ", __start: STRING", ", __numeric: STRING")) {
      cases.add(arguments(quantity.formatted(field), quantity.formatted(field)));
    }
    return cases.stream();
  }

  /** Values are taken by name, and absent structures and the order of arrays stay. */
  @Test
  void theFieldsOfAGroupAreTakenByNameAndAbsentStructuresStayAbsent() {
    final String quantity =
        "named_struct('code', 'g', '__canonical_code', 'g', '__canonical_value_exact', %s)";
    final String typed =
        "STRUCT<code: STRING, __canonical_code: STRING, __canonical_value_exact: STRUCT<scale:"
            + " INT, value: DECIMAL(38,0)>>";
    final Dataset<Row> stored =
        spark.sql(
            "SELECT id, CAST(q AS "
                + typed
                + ") AS valueQuantity, transform(c, x -> IF(x IS NULL, NULL,"
                + " named_struct('valueQuantity', CAST(x.q AS "
                + typed
                + ")))) AS component FROM VALUES ('1', "
                + quantity.formatted("named_struct('scale', 2, 'value', 15)")
                + ", array(named_struct('q', "
                + quantity.formatted("named_struct('scale', 1, 'value', 7)")
                + "), NULL, named_struct('q', NULL))), ('2', "
                + quantity.formatted("NULL")
                + ", array()), ('3', NULL, NULL) AS t(id, q, c)");

    final Dataset<Row> conformed = conformance.conform("Observation", stored);

    assertEquals(
        List.of("[[g,g,[15,2]]]", "[[g,g,null]]", "[null]"), rows(conformed, "valueQuantity"));
    assertEquals(
        List.of(
            "[[{\"valueQuantity\":{\"code\":\"g\",\"__canonical_code\":\"g\","
                + "\"__canonical_value_exact\":{\"value\":7,\"scale\":1}}},null,{}]]",
            "[[]]",
            "[null]"),
        rows(conformed, "to_json(component)"));
  }

  /** Removing an annotation from an absent group does not make a group of nulls of it. */
  @Test
  void anAbsentMetadataGroupStaysAbsent() {
    final Dataset<Row> stored =
        spark.sql(
            "SELECT * FROM VALUES ('1', named_struct('id', 'x', '__start', 's')), ('2',"
                + " named_struct('id', NULL, '__start', 's')), ('3', NULL)"
                + " AS t(id, _effectiveDateTime)");

    assertEquals(
        List.of("[[x]]", "[[null]]", "[null]"),
        rows(conformance.conform("Observation", stored), "_effectiveDateTime"));
  }

  /** Data that needs no change is the dataset given, with whatever else it carries. */
  @Test
  void dataThatNeedsNoChangeIsTheDatasetGiven() {
    final Dataset<Row> stored =
        empty(
            "status STRING, `__a.b` INT, id STRING, valueQuantity STRUCT<value: STRING, _value:"
                + " STRUCT<__foo: INT, __numeric: DECIMAL(38,8)>, "
                + EXACT
                + ", "
                + CODE
                + ">, __pof_v1 BOOLEAN");
    assertSame(stored, conformance.conform("Observation", stored));
    assertEquals(List.of(), warnings());
  }

  /** The rest of data that is changed keeps its order, its unknown fields and the layout column. */
  @Test
  void theRestOfDataThatIsChangedStaysAsItIs() {
    assertEquals(
        "struct<status:string,__a.b:int,_effectiveDateTime:struct<__foo:int,id:string>,id:string,"
            + "__pof_v1:boolean>",
        conformance
            .conform(
                "Observation",
                empty(
                    "status STRING, `__a.b` INT, _effectiveDateTime STRUCT<__foo: INT, __start:"
                        + " STRING, id: STRING>, id STRING, __pof_v1 BOOLEAN"))
            .schema()
            .simpleString());
  }

  /**
   * Unknown fields whose names differ only in case are kept, each with its own values, where the
   * structure that holds them is rebuilt.
   */
  @Test
  void unknownFieldsThatDifferOnlyInCaseKeepTheirOwnValues() {
    final Dataset<Row> stored =
        spark.sql(
            "SELECT * FROM VALUES ('1', 1, 2, array(named_struct('sequence', 5L, '__Foo', 'a',"
                + " '__foo', 'b'), NULL)), ('2', 3, 4, NULL) AS t(id, __Bar, __bar, item)");

    final Dataset<Row> conformed = conformance.conform("Claim", stored);

    assertEquals(
        "struct<id:string,__Bar:int,__bar:int,"
            + "item:array<struct<sequence:int,__Foo:string,__foo:string>>>",
        conformed.schema().simpleString());
    final List<Row> rows = conformed.collectAsList();
    assertEquals(List.of(1, 2), List.of(rows.get(0).getInt(1), rows.get(0).getInt(2)));
    assertEquals("[[5,a,b], null]", rows.get(0).getList(3).toString());
    assertEquals(List.of(3, 4), List.of(rows.get(1).getInt(1), rows.get(1).getInt(2)));
    assertTrue(rows.get(1).isNullAt(3));
    assertEquals(List.of(), warnings());
  }

  /** An annotation is left out beside an unknown field whose name differs from its only in case. */
  @Test
  void anAnnotationIsLeftOutBesideAnUnknownFieldThatDiffersOnlyInCase() {
    final Dataset<Row> stored =
        spark.sql(
            "SELECT '1' AS id, named_struct('value', '2', '_value', named_struct('__NUMERIC', 7,"
                + " '__numeric', '999')) AS valueQuantity");

    final Dataset<Row> conformed = conformance.conform("Observation", stored);

    assertEquals(
        "struct<value:string,_value:struct<__NUMERIC:int>>",
        conformed.schema().apply("valueQuantity").dataType().simpleString());
    assertEquals(List.of("[[2,[7]]]"), rows(conformed, "valueQuantity"));
    assertEquals(List.of(WARNING + "valueQuantity._value.__numeric"), warnings());
  }

  /** One warning names every annotation left out of a type, and is not logged again. */
  @Test
  void oneWarningIsLoggedForAResourceType() {
    final Dataset<Row> stored =
        empty(
            "_effectiveDateTime STRUCT<id: STRING, __start: STRING, __end: STRING>, valueQuantity"
                + " STRUCT<code: STRING, "
                + CODE
                + ">");

    conformance.conform("Observation", stored);
    conformance.conform("Observation", stored);

    assertEquals(
        List.of(
            WARNING
                + "_effectiveDateTime.__start, _effectiveDateTime.__end,"
                + " valueQuantity.__canonical_code"),
        warnings());
  }

  /** A structure that names a field twice fails, inside a group annotation too. */
  @Test
  void aFieldNamedTwiceFails() {
    final Dataset<Row> stored =
        empty(
            "valueQuantity STRUCT<"
                + CODE
                + ", __canonical_value_exact: STRUCT<value: DECIMAL(38,0), scale: INT, scale:"
                + " INT>>");
    assertThrows(
        NonConformantSchemaException.class, () -> conformance.conform("Observation", stored));
  }

  /** Only a resource type that is stored can be conformed. */
  @Test
  void onlyAStorableResourceTypeIsConformed() {
    final Dataset<Row> stored = empty("id STRING");
    assertDoesNotThrow(() -> conformance.conform("Patient", stored));
    for (final String type : List.of("Bundle", "Quantity", "Nothing")) {
      assertThrows(IllegalArgumentException.class, () -> conformance.conform(type, stored), type);
    }
  }

  @Nonnull
  private static Arguments dropped(
      @Nonnull final String container, @Nonnull final String fields, @Nonnull final String paths) {
    return arguments(container.formatted(fields), container.formatted(""), paths.split(", "));
  }

  @Nonnull
  private static Arguments arguments(
      @Nonnull final String stored,
      @Nonnull final String conformed,
      @Nonnull final String... dropped) {
    return Arguments.of(stored, conformed, List.of(dropped));
  }

  @Nonnull
  private Dataset<Row> empty(@Nonnull final String ddl) {
    return spark.createDataFrame(List.<Row>of(), StructType.fromDDL(ddl));
  }

  /** Returns the rows of an expression over a dataset, in the order of its ids. */
  @Nonnull
  private static List<String> rows(
      @Nonnull final Dataset<Row> dataset, @Nonnull final String expression) {
    return dataset.orderBy("id").selectExpr(expression).collectAsList().stream()
        .map(Row::toString)
        .toList();
  }

  @Nonnull
  private List<String> warnings() {
    return logs.list.stream()
        .filter(event -> event.getLevel().isGreaterOrEqual(Level.WARN))
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  @Nonnull
  private static Logger logger() {
    return (Logger) LoggerFactory.getLogger(StoredConformance.class);
  }
}
