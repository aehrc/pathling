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

import static org.apache.spark.sql.functions.col;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.sink.DataSinkBuilder;
import au.csiro.pathling.library.io.source.DatasetSource;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import io.delta.tables.DeltaTable;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.Arrays;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * The behaviour that every {@link TableStore} must provide, whichever place it keeps its tables.
 * Each implementation has a subclass that supplies an empty store, so that the path and catalog
 * stores are held to the same expectations.
 *
 * @author John Grimes
 */
abstract class TableStoreContractTest {

  private static final StructType SCHEMA =
      new StructType()
          .add("id", DataTypes.StringType, false)
          .add("gender", DataTypes.StringType, true);

  @Autowired protected SparkSession sparkSession;

  @Autowired protected PathlingContext pathlingContext;

  /**
   * Returns the store under test. It holds no tables at the start of each test.
   *
   * @return the store under test
   */
  @Nonnull
  abstract TableStore store();

  /**
   * Reads what {@link TableStore#preserve} kept of the Patient table, without going through the
   * store.
   *
   * @return the kept table
   */
  @Nonnull
  abstract Dataset<Row> preservedPatientTable();

  // ---- listing and existence ----

  // An empty store has no entries, and no table exists for any resource type.
  @Test
  void emptyStoreListsNothing() {
    assertThat(store().list()).isEmpty();
    assertThat(store().exists("Patient")).isFalse();
  }

  // A table is listed under its resource type code, and exists, once it has been created. Other
  // resource types are unaffected.
  @Test
  void tableIsListedAndExistsOnceCreated() {
    create(store(), "Patient", patients("p1"));

    assertThat(store().list()).containsExactly("Patient");
    assertThat(store().exists("Patient")).isTrue();
    assertThat(store().exists("Condition")).isFalse();
  }

  // ---- writing and reading ----

  // Rows written to a table are read back from it.
  @Test
  void savedRowsAreReadBack() {
    create(store(), "Patient", patients("p1", "p2"));

    assertThat(ids(store().read("Patient"))).containsExactlyInAnyOrder("p1", "p2");
  }

  // The save mode set on the sink builder is honoured: a second create is refused, and an append
  // adds to the existing rows.
  @Test
  void sinkHonoursErrorAndAppend() {
    create(store(), "Patient", patients("p1"));

    assertThatThrownBy(() -> create(store(), "Patient", patients("p2")))
        .isInstanceOf(Exception.class);
    append(store(), "Patient", patients("p3"));

    assertThat(ids(store().read("Patient"))).containsExactlyInAnyOrder("p1", "p3");
  }

  // A table can be read as it was at an earlier Delta version, which is what a snapshot export
  // pins.
  @Test
  void earlierVersionCanBeRead() {
    create(store(), "Patient", patients("p1"));
    append(store(), "Patient", patients("p2"));

    assertThat(ids(store().readVersion("Patient", 0))).containsExactly("p1");
    assertThat(ids(store().read("Patient"))).containsExactlyInAnyOrder("p1", "p2");
  }

  // ---- Delta table operations ----

  // The Delta table handle supports the merge, delete and history operations that update, delete
  // and cache invalidation are built on.
  @Test
  void deltaTableSupportsMergeDeleteAndHistory() {
    create(store(), "Patient", patients("p1", "p2"));

    final Dataset<Row> updates = rows(row("p2", "female"), row("p3", null));
    store()
        .deltaTable("Patient")
        .as("original")
        .merge(updates.as("updates"), "original.id = updates.id")
        .whenMatched()
        .updateAll()
        .whenNotMatched()
        .insertAll()
        .execute();
    store().deltaTable("Patient").delete(col("id").equalTo("p1"));

    final Dataset<Row> result = store().read("Patient");
    assertThat(ids(result)).containsExactlyInAnyOrder("p2", "p3");
    assertThat(result.filter(col("id").equalTo("p2")).select("gender").first().getString(0))
        .isEqualTo("female");
    // One version each for the create, the merge and the delete.
    final DeltaTable table = store().deltaTable("Patient");
    assertThat(table.history().count()).isEqualTo(3);
  }

  // ---- sink writes ----

  // A sink builder writes each of its resource types to its own table, creating tables that do not
  // exist. This is the path that import takes.
  @Test
  void sinkWritesEachResourceTypeToItsOwnTable() {
    final DatasetSource source = new DatasetSource(pathlingContext);
    source.dataset("Patient", patients("p1"));
    source.dataset("Condition", rows(row("c1", null)));

    store().save(new DataSinkBuilder(pathlingContext, source).saveMode("overwrite"));

    assertThat(store().list()).containsExactlyInAnyOrder("Patient", "Condition");
    assertThat(ids(store().read("Patient"))).containsExactly("p1");
    assertThat(ids(store().read("Condition"))).containsExactly("c1");
  }

  // The save mode set on the sink builder is honoured: merge updates matching rows and inserts new
  // ones, and overwrite replaces the contents of the table.
  @Test
  void sinkHonoursMergeAndOverwrite() {
    create(store(), "Patient", patients("p1", "p2"));

    final DatasetSource merged = new DatasetSource(pathlingContext);
    merged.dataset("Patient", rows(row("p2", "female"), row("p3", null)));
    store().save(new DataSinkBuilder(pathlingContext, merged).saveMode("merge"));

    assertThat(ids(store().read("Patient"))).containsExactlyInAnyOrder("p1", "p2", "p3");
    assertThat(
            store()
                .read("Patient")
                .filter(col("id").equalTo("p2"))
                .select("gender")
                .first()
                .getString(0))
        .isEqualTo("female");

    final DatasetSource replacement = new DatasetSource(pathlingContext);
    replacement.dataset("Patient", patients("p9"));
    store().save(new DataSinkBuilder(pathlingContext, replacement).saveMode("overwrite"));

    assertThat(ids(store().read("Patient"))).containsExactly("p9");
  }

  // ---- data source ----

  // The data source holds the tables present in the store, and nothing for an absent type.
  @Test
  void sourceHoldsTheTablesInTheStore() {
    create(store(), "Patient", patients("p1", "p2"));

    final QueryableDataSource source = store().source(pathlingContext);

    assertThat(source.getResourceTypes()).containsExactly("Patient");
    assertThat(ids(source.read("Patient"))).containsExactlyInAnyOrder("p1", "p2");
  }

  // The data source of an empty store holds no resource types.
  @Test
  void sourceOfEmptyStoreIsEmpty() {
    assertThat(store().source(pathlingContext).getResourceTypes()).isEmpty();
  }

  // ---- migration ----

  // A table is replaced, contents and schema together, in one new version of the same table. Its
  // history still reaches the version before, which it would not if the table had been removed and
  // created again.
  @Test
  void replaceSwapsContentsAndSchemaInOneVersion() {
    create(store(), "Patient", patients("p1", "p2"));
    final Dataset<Row> replacement =
        sparkSession.createDataFrame(
            List.of(RowFactory.create("p9", true)),
            new StructType()
                .add("id", DataTypes.StringType, false)
                .add("active", DataTypes.BooleanType, true));

    store().replace(pathlingContext, "Patient", replacement);

    final Dataset<Row> result = store().read("Patient");
    assertThat(result.schema().fieldNames()).containsExactly("id", "active");
    assertThat(ids(result)).containsExactly("p9");
    assertThat(store().deltaTable("Patient").history().count()).isEqualTo(2);
    assertThat(ids(store().readVersion("Patient", 0))).containsExactlyInAnyOrder("p1", "p2");
  }

  // A table is kept as it was at the given version, and what is kept does not follow the table
  // when the table is replaced afterwards.
  @Test
  void preservedTableHoldsTheGivenVersion() {
    create(store(), "Patient", patients("p1"));
    append(store(), "Patient", patients("p2"));

    store().preserve("Patient", 0);
    store().replace(pathlingContext, "Patient", patients("p9"));

    assertThat(ids(preservedPatientTable())).containsExactly("p1");
  }

  // Preserving a table again replaces what was kept the first time.
  @Test
  void preservingAgainReplacesWhatWasKept() {
    create(store(), "Patient", patients("p1"));
    store().preserve("Patient", 0);
    append(store(), "Patient", patients("p2"));

    store().preserve("Patient", 1);

    assertThat(ids(preservedPatientTable())).containsExactlyInAnyOrder("p1", "p2");
  }

  // What is kept of a table is not itself one of the tables of the store.
  @Test
  void preservedTableIsNotATableOfTheStore() {
    create(store(), "Patient", patients("p1"));

    store().preserve("Patient", 0);

    assertThat(store().list()).containsExactly("Patient");
    assertThat(store().source(pathlingContext).getResourceTypes()).containsExactly("Patient");
  }

  // ---- helpers ----

  /** Creates the table for a resource type through the store, failing if it already exists. */
  protected void create(
      @Nonnull final TableStore store,
      @Nonnull final String resourceCode,
      @Nonnull final Dataset<Row> rows) {
    write(store, resourceCode, rows, "error");
  }

  /** Appends rows to the table for a resource type through the store. */
  protected void append(
      @Nonnull final TableStore store,
      @Nonnull final String resourceCode,
      @Nonnull final Dataset<Row> rows) {
    write(store, resourceCode, rows, "append");
  }

  private void write(
      @Nonnull final TableStore store,
      @Nonnull final String resourceCode,
      @Nonnull final Dataset<Row> rows,
      @Nonnull final String saveMode) {
    final DatasetSource source = new DatasetSource(pathlingContext).dataset(resourceCode, rows);
    store.save(new DataSinkBuilder(pathlingContext, source).saveMode(saveMode));
  }

  /**
   * Creates rows with the given identifiers and a male gender. The store does not depend on the
   * shape of the data it holds, so these tests use two columns rather than the full schema of a
   * FHIR resource, which is far slower to write.
   */
  @Nonnull
  protected Dataset<Row> patients(@Nonnull final String... ids) {
    return rows(Arrays.stream(ids).map(id -> row(id, "male")).toArray(Row[]::new));
  }

  /** Creates a dataset of the given rows, with an {@code id} and a {@code gender} column. */
  @Nonnull
  protected Dataset<Row> rows(@Nonnull final Row... rows) {
    return sparkSession.createDataFrame(List.of(rows), SCHEMA);
  }

  @Nonnull
  protected static Row row(@Nonnull final String id, @Nullable final String gender) {
    return RowFactory.create(id, gender);
  }

  /** Collects the logical identifiers of the rows in a dataset. */
  @Nonnull
  protected static List<String> ids(@Nonnull final Dataset<Row> dataset) {
    return dataset.select("id").collectAsList().stream().map(row -> row.getString(0)).toList();
  }
}
