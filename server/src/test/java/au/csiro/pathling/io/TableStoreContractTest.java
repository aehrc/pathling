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

import au.csiro.pathling.encoders.FhirEncoders;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.sink.DataSinkBuilder;
import au.csiro.pathling.library.io.source.DatasetSource;
import au.csiro.pathling.library.io.source.QueryableDataSource;
import io.delta.tables.DeltaTable;
import jakarta.annotation.Nonnull;
import java.util.Arrays;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.instance.model.api.IBaseResource;
import org.hl7.fhir.r4.model.Condition;
import org.hl7.fhir.r4.model.Enumerations.AdministrativeGender;
import org.hl7.fhir.r4.model.Patient;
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

  @Autowired protected SparkSession sparkSession;

  @Autowired protected PathlingContext pathlingContext;

  @Autowired protected FhirEncoders fhirEncoders;

  /**
   * Returns the store under test. It holds no tables at the start of each test.
   *
   * @return the store under test
   */
  @Nonnull
  abstract TableStore store();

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
    store().save(patients("p1").write().mode(SaveMode.ErrorIfExists), "Patient");

    assertThat(store().list()).containsExactly("Patient");
    assertThat(store().exists("Patient")).isTrue();
    assertThat(store().exists("Condition")).isFalse();
  }

  // ---- writing and reading ----

  // Rows written to a table are read back from it.
  @Test
  void savedRowsAreReadBack() {
    store().save(patients("p1", "p2").write().mode(SaveMode.ErrorIfExists), "Patient");

    assertThat(ids(store().read("Patient"))).containsExactlyInAnyOrder("p1", "p2");
  }

  // The save mode set on the writer is honoured: a second create is refused, and an append adds
  // to the existing rows.
  @Test
  void saveHonoursTheWriterSaveMode() {
    store().save(patients("p1").write().mode(SaveMode.ErrorIfExists), "Patient");

    assertThatThrownBy(
            () -> store().save(patients("p2").write().mode(SaveMode.ErrorIfExists), "Patient"))
        .isInstanceOf(Exception.class);
    store().save(patients("p3").write().mode(SaveMode.Append), "Patient");

    assertThat(ids(store().read("Patient"))).containsExactlyInAnyOrder("p1", "p3");
  }

  // Options set on the writer are honoured: a zero-row append with mergeSchema adds a column the
  // table lacks without adding rows. Schema migration depends on this.
  @Test
  void saveHonoursWriterOptions() {
    store().save(patients("p1").drop("gender").write().mode(SaveMode.ErrorIfExists), "Patient");
    assertThat(store().read("Patient").schema().fieldNames()).doesNotContain("gender");

    store()
        .save(
            patients("p1").limit(0).write().mode(SaveMode.Append).option("mergeSchema", "true"),
            "Patient");

    assertThat(store().read("Patient").schema().fieldNames()).contains("gender");
    assertThat(ids(store().read("Patient"))).containsExactly("p1");
  }

  // A table can be read as it was at an earlier Delta version, which is what a snapshot export
  // pins.
  @Test
  void earlierVersionCanBeRead() {
    store().save(patients("p1").write().mode(SaveMode.ErrorIfExists), "Patient");
    store().save(patients("p2").write().mode(SaveMode.Append), "Patient");

    assertThat(ids(store().readVersion("Patient", 0))).containsExactly("p1");
    assertThat(ids(store().read("Patient"))).containsExactlyInAnyOrder("p1", "p2");
  }

  // ---- Delta table operations ----

  // The Delta table handle supports the merge, delete and history operations that update, delete
  // and cache invalidation are built on.
  @Test
  void deltaTableSupportsMergeDeleteAndHistory() {
    store().save(patients("p1", "p2").write().mode(SaveMode.ErrorIfExists), "Patient");

    final Dataset<Row> updates =
        encode("Patient", patient("p2", AdministrativeGender.FEMALE), patient("p3", null));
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
    source.dataset("Condition", encode("Condition", condition("c1")));

    store().save(new DataSinkBuilder(pathlingContext, source).saveMode("overwrite"));

    assertThat(store().list()).containsExactlyInAnyOrder("Patient", "Condition");
    assertThat(ids(store().read("Patient"))).containsExactly("p1");
    assertThat(ids(store().read("Condition"))).containsExactly("c1");
  }

  // The save mode set on the sink builder is honoured: merge updates matching rows and inserts new
  // ones, and overwrite replaces the contents of the table.
  @Test
  void sinkHonoursMergeAndOverwrite() {
    store().save(patients("p1", "p2").write().mode(SaveMode.ErrorIfExists), "Patient");

    final DatasetSource merged = new DatasetSource(pathlingContext);
    merged.dataset(
        "Patient",
        encode("Patient", patient("p2", AdministrativeGender.FEMALE), patient("p3", null)));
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
    store().save(patients("p1", "p2").write().mode(SaveMode.ErrorIfExists), "Patient");

    final QueryableDataSource source = store().source(pathlingContext);

    assertThat(source.getResourceTypes()).containsExactly("Patient");
    assertThat(ids(source.read("Patient"))).containsExactlyInAnyOrder("p1", "p2");
  }

  // The data source of an empty store holds no resource types.
  @Test
  void sourceOfEmptyStoreIsEmpty() {
    assertThat(store().source(pathlingContext).getResourceTypes()).isEmpty();
  }

  // ---- helpers ----

  /** Encodes Patient resources with the given identifiers and a male gender. */
  @Nonnull
  protected Dataset<Row> patients(@Nonnull final String... ids) {
    return encode(
        "Patient",
        Arrays.stream(ids)
            .map(id -> patient(id, AdministrativeGender.MALE))
            .toArray(IBaseResource[]::new));
  }

  /** Encodes the given resources with the current encoder for their type. */
  @Nonnull
  protected Dataset<Row> encode(
      @Nonnull final String resourceCode, @Nonnull final IBaseResource... resources) {
    return sparkSession.createDataset(List.of(resources), fhirEncoders.of(resourceCode)).toDF();
  }

  @Nonnull
  private static Patient patient(@Nonnull final String id, final AdministrativeGender gender) {
    final Patient patient = new Patient();
    patient.setId(id);
    patient.setGender(gender);
    return patient;
  }

  @Nonnull
  private static Condition condition(@Nonnull final String id) {
    final Condition condition = new Condition();
    condition.setId(id);
    return condition;
  }

  /** Collects the logical identifiers of the rows in a dataset. */
  @Nonnull
  protected static List<String> ids(@Nonnull final Dataset<Row> dataset) {
    return dataset.select("id").collectAsList().stream().map(row -> row.getString(0)).toList();
  }
}
