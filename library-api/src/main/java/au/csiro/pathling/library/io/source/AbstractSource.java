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

import static java.util.Objects.requireNonNull;

import au.csiro.pathling.definition.fhir.FhirDefinitionContext;
import au.csiro.pathling.io.StoredConformance;
import au.csiro.pathling.io.source.DataSource;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.sink.DataSinkBuilder;
import au.csiro.pathling.library.query.DefaultQueryDispatcher;
import au.csiro.pathling.library.query.FhirViewQuery;
import au.csiro.pathling.library.query.QueryDispatcher;
import au.csiro.pathling.views.FhirView;
import au.csiro.pathling.views.FhirViewExecutor;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

/**
 * Provides common functionality for all queryable data sources.
 *
 * @author John Grimes
 */
public abstract class AbstractSource implements QueryableDataSource {

  /** The Pathling context that provides access to dependencies such as the Spark session. */
  @Nonnull protected final PathlingContext context;

  /** The dispatcher used to execute queries against the data source. */
  @Nonnull protected final QueryDispatcher dispatcher;

  /** Presents stored data as Pathling stores it, and remembers what it has warned of. */
  @Nonnull final StoredConformance conformance;

  /**
   * Constructs an AbstractSource with the specified PathlingContext.
   *
   * @param context the PathlingContext to use
   */
  protected AbstractSource(@Nonnull final PathlingContext context) {
    this(context, StoredConformance.of(FhirDefinitionContext.of(context.getFhirContext())));
  }

  /**
   * Constructs an AbstractSource that shares the conformance step of the source it is derived from,
   * so that it does not repeat a warning that source has logged.
   *
   * @param context the PathlingContext to use
   * @param conformance the step that presents stored data as Pathling stores it
   */
  @SuppressWarnings("this-escape")
  AbstractSource(
      @Nonnull final PathlingContext context, @Nonnull final StoredConformance conformance) {
    this.context = context;
    this.conformance = conformance;
    // The 'this' escape is safe because buildDispatcher() only stores the reference in
    // FhirViewExecutor; no methods are called on 'this' until after construction completes.
    dispatcher = buildDispatcher(context, this);
  }

  /**
   * Checks the stored data of a resource type by the layout rule, and presents it as Pathling
   * stores it, before any row of it is read or any projection is applied to it (FR-003, FR-007).
   * What the data another producer stored becomes is described by {@link StoredConformance}.
   *
   * @param resourceType the resource type
   * @param stored the stored data
   * @return the data as Pathling stores it, which is the same dataset where nothing differs
   * @throws IllegalArgumentException if the type is {@code Bundle} or is not a resource type
   * @throws au.csiro.pathling.io.NonConformantSchemaException if the stored schema does not comply
   */
  @Nonnull
  protected Dataset<Row> conformStored(
      @Nonnull final String resourceType, @Nonnull final Dataset<Row> stored) {
    return conformance.conform(resourceType, stored);
  }

  @Nonnull
  private QueryDispatcher buildDispatcher(
      final @Nonnull PathlingContext context, final DataSource dataSource) {
    final FhirViewExecutor viewExecutor =
        new FhirViewExecutor(context.getFhirContext(), dataSource, context.getQueryConfiguration());

    // Build the dispatcher using the executors.
    return new DefaultQueryDispatcher(viewExecutor);
  }

  @Nonnull
  @Override
  public DataSinkBuilder write() {
    return new DataSinkBuilder(context, this);
  }

  @Nonnull
  @Override
  public FhirViewQuery view(@Nullable final String subjectResource) {
    requireNonNull(subjectResource);
    return new FhirViewQuery(dispatcher, subjectResource, context.getGson());
  }

  @Nonnull
  @Override
  public FhirViewQuery view(@Nullable final FhirView view) {
    requireNonNull(view);
    return new FhirViewQuery(dispatcher, view.getResource(), context.getGson()).view(view);
  }
}
