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

import static au.csiro.pathling.library.io.source.SchemaSetSources.BULK;
import static au.csiro.pathling.library.io.source.SchemaSetSources.CONDITION;
import static au.csiro.pathling.library.io.source.SchemaSetSources.PATIENT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import au.csiro.pathling.io.source.DataSource;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.TestHelpers;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests that a source read from a bulk export can be transformed, filtered and cached, as any other
 * source can.
 *
 * @author John Grimes
 */
class BulkDataSourceTest {

  private static SparkSession spark;
  private static PathlingContext context;

  @TempDir Path directory;

  private QueryableDataSource source;

  /** Set up Spark and the Pathling context. */
  @BeforeAll
  static void setUp() {
    spark = TestHelpers.spark();
    context = PathlingContext.create(spark);
  }

  /** Stop Spark. */
  @AfterAll
  static void tearDown() {
    spark.stop();
  }

  /** Open a bulk source over an export that left one Patient and one Condition file. */
  @BeforeEach
  void openSource() {
    SchemaSetSources.write(BULK, context, directory, "unused");
    source = SchemaSetSources.open(BULK, context.read(), directory, "unused");
  }

  /** Mapping applies the operator to the dataset of every resource type, given its type. */
  @Test
  void mapAppliesTheOperatorToEveryResourceType() {
    final QueryableDataSource mapped =
        source.map((type, dataset) -> dataset.withColumn("mappedType", functions.lit(type)));

    assertEquals(Set.of(PATIENT, CONDITION), mapped.getResourceTypes());
    assertEquals(List.of(PATIENT, PATIENT), mappedTypes(mapped.read(PATIENT)));
    assertEquals(List.of(CONDITION), mappedTypes(mapped.read(CONDITION)));
  }

  /** Filtering keeps only the resource types the predicate accepts, with all of their resources. */
  @Test
  void filterByResourceTypeKeepsOnlyAcceptedTypes() {
    final QueryableDataSource filtered = source.filterByResourceType(PATIENT::equals);

    assertEquals(Set.of(PATIENT), filtered.getResourceTypes());
    assertEquals(2, filtered.read(PATIENT).count());
  }

  /** Caching gives a source with the same resources, each held in a cached dataset. */
  @Test
  void cacheGivesTheSameResourcesInCachedDatasets() {
    final DataSource cached = source.cache();

    assertEquals(Set.of(PATIENT, CONDITION), cached.getResourceTypes());
    final Dataset<Row> patients = cached.read(PATIENT);
    assertTrue(patients.storageLevel().useMemory());
    assertEquals(2, patients.count());
    assertEquals(1, cached.read(CONDITION).count());
  }

  private static List<String> mappedTypes(final Dataset<Row> dataset) {
    return dataset.select("mappedType").as(Encoders.STRING()).collectAsList();
  }
}
