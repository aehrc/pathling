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

package au.csiro.pathling.fhirpath.collection;

import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;

import au.csiro.pathling.fhirpath.ListTraceCollector;
import au.csiro.pathling.fhirpath.ListTraceCollector.TraceEntry;
import au.csiro.pathling.fhirpath.TraceCollectorProxy;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluator;
import au.csiro.pathling.fhirpath.evaluation.DatasetEvaluatorBuilder;
import au.csiro.pathling.fhirpath.parser.Parser;
import au.csiro.pathling.test.layout.PofDatasets;
import ca.uhn.fhir.context.FhirContext;
import jakarta.annotation.Nonnull;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.hl7.fhir.r4.model.Enumerations.ResourceType;

/**
 * A single resource, stored in the Parquet on FHIR layout, that expressions are evaluated over. The
 * resource is given as JSON, because a DSL subject cannot hold an element with only an id.
 *
 * @param fhirContext the FHIR context
 * @param type the type of the resource
 * @param dataset the dataset that holds the resource
 */
record StoredResource(
    @Nonnull FhirContext fhirContext, @Nonnull ResourceType type, @Nonnull Dataset<Row> dataset) {

  private static final Parser PARSER = new Parser();

  private static final Set<String> EMPTY = Set.of("null", "[]");

  @Nonnull
  static StoredResource of(
      @Nonnull final SparkSession spark,
      @Nonnull final FhirContext fhirContext,
      @Nonnull final ResourceType type,
      @Nonnull final String json) {
    return new StoredResource(
        fhirContext, type, PofDatasets.fromJson(spark, fhirContext, type.toCode(), List.of(json)));
  }

  /** Returns the result of an expression as JSON, which includes the fields that are null. */
  @Nonnull
  String evaluate(@Nonnull final String expression) {
    return collect(builder().build(), expression);
  }

  /** Returns whether the result of an expression is empty. */
  boolean isEmpty(@Nonnull final String expression) {
    return EMPTY.contains(evaluate(expression));
  }

  /** Returns the entries that an expression traces as it is evaluated. */
  @Nonnull
  List<TraceEntry> traces(@Nonnull final String expression) {
    final ListTraceCollector collector = new ListTraceCollector();
    try (final TraceCollectorProxy proxy = TraceCollectorProxy.create(collector)) {
      collect(builder().withTraceCollector(proxy).build(), expression);
    }
    return collector.getEntries();
  }

  @Nonnull
  private DatasetEvaluatorBuilder builder() {
    return DatasetEvaluatorBuilder.create(type, fhirContext).withDataset(dataset);
  }

  @Nonnull
  private String collect(
      @Nonnull final DatasetEvaluator evaluator, @Nonnull final String expression) {
    final Column value =
        evaluator.evaluateToCollection(PARSER.parse(expression)).getOutputColumn().getValue();
    final String json =
        dataset
            .select(to_json(struct(value.as("v")), Map.of("ignoreNullFields", "false")))
            .as(Encoders.STRING())
            .collectAsList()
            .get(0);
    return json.substring("{\"v\":".length(), json.length() - 1);
  }
}
