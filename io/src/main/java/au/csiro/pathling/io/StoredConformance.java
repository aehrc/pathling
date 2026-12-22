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
import jakarta.annotation.Nonnull;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructType;

/**
 * Checks stored data by the layout rule of {@link SchemaCheck}, and presents what another producer
 * may store in the Parquet on FHIR layout as Pathling stores it, so that everything that reads the
 * data meets one form of it. It works on the schema alone, so no data is read and no job is run.
 *
 * <p>At every depth:
 *
 * <ul>
 *   <li>An {@code unsignedInt} or a {@code positiveInt} that Spark reads as {@code bigint}, which
 *       is how it reads the unsigned logical type {@code INT(32, false)}, becomes {@code int}. The
 *       specification requires a consumer to accept that type. A value beyond the range of {@code
 *       int} becomes null, whatever the session's ANSI setting.
 *   <li>A field with the name of an annotation that is not that annotation is left out, because it
 *       has another type or lacks a field of the annotation's group. So is one of the two canonical
 *       annotations of a quantity without the other. A query then computes the annotation from the
 *       element. A structure left without any field is left out too.
 *   <li>The fields of an annotation that is a group are put in the order of its type, and any other
 *       field in it is left out.
 * </ul>
 *
 * <p>Every other field keeps its type and its place, those whose name begins with {@code __} but is
 * not that of an annotation there included. Data that needs no change is returned as it is.
 *
 * <p>One warning is logged for a resource type, naming the paths of the annotations left out. An
 * instance does not repeat a warning it has logged, so a source that reads a type more than once
 * keeps one instance. The warning advises annotating the data before it is appended to an annotated
 * table: the table's schema would carry the annotation and the appended rows would hold null for
 * it, which a query reads as null (#2923).
 */
@Slf4j
public final class StoredConformance {

  @Nonnull private final DefinitionContext definitions;

  /** The resource type and the paths of each warning logged so far. */
  @Nonnull private final Set<String> warnings = ConcurrentHashMap.newKeySet();

  private StoredConformance(@Nonnull final DefinitionContext definitions) {
    this.definitions = definitions;
  }

  /**
   * Returns a step that has logged no warning yet.
   *
   * @param definitions the definitions the layout is taken from
   * @return the step
   */
  @Nonnull
  public static StoredConformance of(@Nonnull final DefinitionContext definitions) {
    return new StoredConformance(definitions);
  }

  /**
   * Checks the stored data of a resource type, and presents it as Pathling stores it.
   *
   * @param resourceType the resource type
   * @param stored the stored data
   * @return the data as Pathling stores it, which is the same dataset where nothing differs
   * @throws IllegalArgumentException if the type is {@code Bundle} or is not a resource type
   * @throws NonConformantSchemaException if the stored schema does not comply with the layout
   */
  @Nonnull
  public Dataset<Row> conform(
      @Nonnull final String resourceType, @Nonnull final Dataset<Row> stored) {
    final SchemaWalk walk =
        SchemaWalk.stored(StorableResourceType.require(definitions, resourceType));
    final StructType conformed = walk.walk(stored.schema());
    warnOfDropped(resourceType, walk.dropped());
    return Projection.sameExactly(stored.schema(), conformed)
        ? stored
        : Projection.projectWithCasts(stored, conformed);
  }

  private void warnOfDropped(
      @Nonnull final String resourceType, @Nonnull final List<String> dropped) {
    if (dropped.isEmpty()) {
      return;
    }
    final String paths = String.join(", ", dropped);
    if (warnings.add(resourceType + ": " + paths)) {
      log.warn(
          "{}: dropped stored annotations that cannot be used, which queries compute instead;"
              + " annotate the data before appending it to an annotated table: {}",
          resourceType,
          paths);
    }
  }
}
