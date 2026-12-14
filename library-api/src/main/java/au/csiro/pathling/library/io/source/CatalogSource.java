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
import static java.util.stream.Collectors.toSet;

import au.csiro.pathling.io.SchemaSet;
import au.csiro.pathling.library.PathlingContext;
import au.csiro.pathling.library.io.PersistenceError;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalog.Catalog;
import org.apache.spark.sql.catalog.Table;

/**
 * A class for making FHIR data in the Spark catalog available for query.
 *
 * <p>The layout of each table is classified from its schema as it is read, and a table in a layout
 * this release does not read, such as the layout written by earlier releases, is refused with an
 * {@link UnsupportedLayoutException} (FR-037). This can be disabled per source.
 *
 * @author John Grimes
 * @author Piotr Szul
 */
public class CatalogSource extends AbstractSource {

  @Nonnull private final Optional<String> schema;

  @Nonnull private final Optional<UnaryOperator<Dataset<Row>>> transformation;
  private final Optional<BiFunction<String, Dataset<Row>, Dataset<Row>>> universalOperator;

  private final Optional<Predicate<String>> filterResourcePredicate;

  /** Whether the layout of each table is classified as it is read. */
  private final boolean layoutDetection;

  /** Projects each table of a type the schema set names onto the set's schema. */
  @Nonnull private final DefinedSchemaReads reads;

  /**
   * Constructs a CatalogSource with the specified PathlingContext and an empty schema.
   *
   * @param context the PathlingContext to use
   */
  public CatalogSource(@Nonnull final PathlingContext context) {
    super(context);
    this.schema = Optional.empty(); // Default schema is empty
    this.transformation = Optional.empty(); // No transformation by default
    this.universalOperator = Optional.empty();
    this.filterResourcePredicate = Optional.empty();
    this.layoutDetection = true;
    this.reads = DefinedSchemaReads.of(context, DefinedSchemaReads.noSchemas());
  }

  /**
   * Constructs a CatalogSource with the specified PathlingContext and schema.
   *
   * @param context the PathlingContext to use
   * @param schema the schema to use for the catalog tables
   */
  public CatalogSource(@Nonnull final PathlingContext context, @Nonnull final String schema) {
    super(context);
    this.schema = Optional.of(schema);
    this.transformation = Optional.empty(); // No transformation by default
    this.universalOperator = Optional.empty();
    this.filterResourcePredicate = Optional.empty();
    this.layoutDetection = true;
    this.reads = DefinedSchemaReads.of(context, DefinedSchemaReads.noSchemas());
  }

  /**
   * Constructs a CatalogSource with full control over all optional parameters.
   *
   * @param context the PathlingContext to use
   * @param schema optional schema name for the catalog tables
   * @param transformation optional transformation to apply to each dataset
   * @param universalOperator optional operator to apply to each resource with its type
   * @param filterResourcePredicate optional predicate to filter resource types
   */
  public CatalogSource(
      @Nonnull final PathlingContext context,
      @Nonnull final Optional<String> schema,
      @Nonnull final Optional<UnaryOperator<Dataset<Row>>> transformation,
      @Nonnull final Optional<BiFunction<String, Dataset<Row>, Dataset<Row>>> universalOperator,
      @Nonnull final Optional<Predicate<String>> filterResourcePredicate) {
    this(context, schema, transformation, universalOperator, filterResourcePredicate, true);
  }

  /**
   * Constructs a CatalogSource with full control over all optional parameters, and over whether the
   * layout of each table is classified as it is read.
   *
   * <p>Layout detection is enabled by the other constructors. It classifies each table from its
   * schema, which the catalog already holds, and refuses a table in a layout this release does not
   * read, such as the layout written by earlier releases, with an {@link
   * UnsupportedLayoutException}. Disabling it, which applies to this source alone (FR-040), is for
   * conforming data the detector misclassifies, and for tables written by pre-release builds, which
   * have no layout column, so that they can be read and upgraded. Data in the earlier layout read
   * with it disabled is refused by the stored schema check with a {@link
   * au.csiro.pathling.io.NonConformantSchemaException}.
   *
   * @param context the PathlingContext to use
   * @param schema optional schema name for the catalog tables
   * @param transformation optional transformation to apply to each dataset
   * @param universalOperator optional operator to apply to each resource with its type
   * @param filterResourcePredicate optional predicate to filter resource types
   * @param layoutDetection whether the layout of each table is classified as it is read
   */
  public CatalogSource(
      @Nonnull final PathlingContext context,
      @Nonnull final Optional<String> schema,
      @Nonnull final Optional<UnaryOperator<Dataset<Row>>> transformation,
      @Nonnull final Optional<BiFunction<String, Dataset<Row>, Dataset<Row>>> universalOperator,
      @Nonnull final Optional<Predicate<String>> filterResourcePredicate,
      final boolean layoutDetection) {
    this(
        context,
        schema,
        transformation,
        universalOperator,
        filterResourcePredicate,
        DefinedSchemaReads.noSchemas(),
        layoutDetection);
  }

  /**
   * Constructs a CatalogSource as the full-control constructor does, projecting each table of a
   * resource type a schema set names onto its schema as it is read.
   *
   * @param context the PathlingContext to use
   * @param schema optional schema name for the catalog tables
   * @param transformation optional transformation to apply to each dataset
   * @param universalOperator optional operator to apply to each resource with its type
   * @param filterResourcePredicate optional predicate to filter resource types
   * @param schemaSet the schema set, which may be empty
   * @param layoutDetection whether the layout of each table is classified as it is read
   */
  CatalogSource(
      @Nonnull final PathlingContext context,
      @Nonnull final Optional<String> schema,
      @Nonnull final Optional<UnaryOperator<Dataset<Row>>> transformation,
      @Nonnull final Optional<BiFunction<String, Dataset<Row>, Dataset<Row>>> universalOperator,
      @Nonnull final Optional<Predicate<String>> filterResourcePredicate,
      @Nonnull final SchemaSet schemaSet,
      final boolean layoutDetection) {
    this(
        context,
        schema,
        transformation,
        universalOperator,
        filterResourcePredicate,
        DefinedSchemaReads.of(context, schemaSet),
        layoutDetection);
  }

  private CatalogSource(
      @Nonnull final PathlingContext context,
      @Nonnull final Optional<String> schema,
      @Nonnull final Optional<UnaryOperator<Dataset<Row>>> transformation,
      @Nonnull final Optional<BiFunction<String, Dataset<Row>, Dataset<Row>>> universalOperator,
      @Nonnull final Optional<Predicate<String>> filterResourcePredicate,
      @Nonnull final DefinedSchemaReads reads,
      final boolean layoutDetection) {
    super(context);
    this.schema = schema;
    this.transformation = transformation;
    this.universalOperator = universalOperator;
    this.filterResourcePredicate = filterResourcePredicate;
    this.reads = reads;
    this.layoutDetection = layoutDetection;
  }

  @Nonnull
  @Override
  public Dataset<Row> read(@Nullable final String resourceCode) {
    requireNonNull(resourceCode);
    Dataset<Row> table = context.getSpark().table(getTableName(resourceCode));
    // If a transformation is provided, apply it to the table.
    // Otherwise, return the table as is.
    if (filterResourcePredicate.isPresent() && !filterResourcePredicate.get().test(resourceCode)) {
      // The resourceCode is meant to be excluded, no more mapping required
      return table.limit(0);
    }
    // The stored table is classified before any operator changes its schema.
    if (layoutDetection) {
      LayoutDetector.check(resourceCode, table.schema());
    }
    checkStoredSchema(resourceCode, table.schema());
    // A table of a type the schema set names is projected onto its schema before any operator.
    table = reads.project(table, resourceCode);
    if (universalOperator.isPresent()) {
      table = universalOperator.get().apply(resourceCode, table);
    }
    final Dataset<Row> finalTable = table;
    return transformation.map(t -> t.apply(finalTable)).orElse(table);
  }

  @Nonnull
  @Override
  public Set<String> getResourceTypes() {
    return getTables().stream()
        // Get all the names of the tables in the target schema.
        .map(Table::name)
        .filter(Objects::nonNull)
        // Match the name of each table to a supported resource type.
        .map(context::matchSupportedResourceType)
        // Filter out any tables that don't match a supported resource type.
        .filter(Optional::isPresent)
        // Swap the table names for the canonical resource code (upper camel case).
        .map(Optional::get)
        .collect(toSet());
  }

  /**
   * Gets the table name for the given resource type.
   *
   * @param resourceType the resource type to get the table name for
   * @return the name of the table for the given resource type, qualified by the specified schema if
   *     one is provided
   */
  @Nonnull
  private String getTableName(@Nonnull final String resourceType) {
    return schema.map(s -> String.join(".", s, resourceType)).orElse(resourceType);
  }

  /**
   * Gets the list of tables from the catalog.
   *
   * @return the list of tables from the catalog, using the specified schema if one is provided
   * @throws PersistenceError if the specified schema does not exist
   */
  private List<Table> getTables() {
    final Catalog catalog = context.getSpark().catalog();
    final Dataset<Table> tablesDataset;
    // If a schema is provided, use it to list the tables. Otherwise, list tables from the currently
    // selected schema.
    tablesDataset =
        schema
            .map(
                dbName -> {
                  try {
                    return catalog.listTables(dbName);
                  } catch (final AnalysisException e) {
                    throw new PersistenceError("Specified schema was not found", e);
                  }
                })
            .orElseGet(catalog::listTables);
    return tablesDataset.collectAsList();
  }

  @Override
  public CatalogSource map(@Nonnull final BiFunction<String, Dataset<Row>, Dataset<Row>> operator) {
    return new CatalogSource(
        context,
        schema,
        transformation,
        Optional.of(operator),
        filterResourcePredicate,
        reads,
        layoutDetection);
  }

  @Override
  public @Nonnull QueryableDataSource filterByResourceType(
      @Nonnull final Predicate<String> resourceTypePredicate) {
    return new CatalogSource(
        context,
        schema,
        transformation,
        universalOperator,
        Optional.of(resourceTypePredicate),
        reads,
        layoutDetection);
  }

  @Override
  public CatalogSource cache() {
    return map((resourceType, rowDataset) -> rowDataset.cache());
  }
}
