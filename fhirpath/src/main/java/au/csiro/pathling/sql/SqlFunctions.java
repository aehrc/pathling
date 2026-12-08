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

package au.csiro.pathling.sql;

import static org.apache.spark.sql.functions.aggregate;
import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.array_position;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.element_at;
import static org.apache.spark.sql.functions.exists;
import static org.apache.spark.sql.functions.filter;
import static org.apache.spark.sql.functions.ifnull;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.not;
import static org.apache.spark.sql.functions.transform;
import static org.apache.spark.sql.functions.when;

import jakarta.annotation.Nonnull;
import java.util.function.BinaryOperator;
import java.util.function.UnaryOperator;
import lombok.experimental.UtilityClass;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.classic.ColumnConversions$;
import org.apache.spark.sql.functions;

/**
 * Pathling-specific SQL functions that extend Spark SQL functionality.
 *
 * <p>Provides utilities for working with Spark SQL columns in the context of FHIR data processing,
 * including FHIR-instant formatting, array union and deduplication with custom equality semantics,
 * and let-binding for safe evaluation of non-deterministic column expressions.
 */
@UtilityClass
public class SqlFunctions {

  private static final String FHIR_INSTANT_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'";

  /**
   * Formats a TIMESTAMP column to a string in FHIR instant format. Always returns UTC time as Spark
   * TIMESTAMP does not preserve the original timezone.
   *
   * @param col The column containing TIMESTAMP values to format
   * @return A new column with TIMESTAMP values formatted as strings in FHIR instant format
   */
  @Nonnull
  public static Column toFhirInstant(@Nonnull final Column col) {
    return functions.date_format(
        functions.to_utc_timestamp(col, functions.current_timezone()), FHIR_INSTANT_FORMAT);
  }

  /**
   * Deduplicates an array using custom equality comparator. Implements manual deduplication with
   * aggregate() for types requiring custom equality semantics (Quantity, Coding, temporal types).
   *
   * <p>The array is read twice, once for the type of the empty accumulator and once as the input of
   * the aggregation, so it is bound once, even where it is deterministic. The array of a union is
   * the combination of its operands, and in a chain of unions each operand is the array of another,
   * so were each reading to hold its own copy, the plan would double with every union added. The
   * binding costs no generated code, because the aggregation and the filter have none.
   *
   * @param arrayColumn the array column to deduplicate
   * @param equalityComparator a function that compares two elements for equality
   * @return deduplicated array column
   */
  @Nonnull
  public static Column arrayDistinctWithEquality(
      @Nonnull final Column arrayColumn, @Nonnull final BinaryOperator<Column> equalityComparator) {
    return element_at(
        transform(
            array(arrayColumn),
            ac -> {
              final Column emptyTypedArray = filter(ac, x -> lit(false));
              return aggregate(
                  ac,
                  emptyTypedArray,
                  (acc, elem) ->
                      when(
                              not(
                                  exists(
                                      acc,
                                      x -> ifnull(equalityComparator.apply(x, elem), lit(false)))),
                              concat(acc, array(elem)))
                          .otherwise(acc));
            }),
        1);
  }

  /**
   * Deduplicates an array by a key computed once for each element, keeping the first element of
   * each key (decision 151). Two elements are duplicates where their keys are equal, and an element
   * whose key is null is never a duplicate, as a comparison that is empty does not make one.
   *
   * <p>The keys are computed in one pass over the array, and an element is kept where the first
   * position of its key is its own. Only Spark's native array functions run in the pass over the
   * pairs of elements. The array and its keys are each bound once, as {@link
   * #arrayDistinctWithEquality} binds the array, so that a chain of unions does not double the
   * plan.
   *
   * @param arrayColumn the array column to deduplicate
   * @param key the key of an element
   * @return deduplicated array column
   */
  @Nonnull
  public static Column arrayDistinctByKey(
      @Nonnull final Column arrayColumn, @Nonnull final UnaryOperator<Column> key) {
    return element_at(
        transform(
            array(arrayColumn),
            elements ->
                element_at(
                    transform(
                        array(transform(elements, key::apply)),
                        keys ->
                            filter(
                                elements,
                                (each, index) -> {
                                  final Column own = element_at(keys, index.plus(1));
                                  return own.isNull()
                                      .or(array_position(keys, own).equalTo(index.plus(1)));
                                })),
                    1)),
        1);
  }

  /**
   * Evaluates {@code a} and {@code b} exactly once per row each and passes both results to {@code
   * body}.
   *
   * <p>Convenience overload of {@link #let(Column, UnaryOperator)} for binary operations. Expands
   * to {@code let(a, aa -> let(b, bb -> body.apply(aa, bb)))}, materialising each operand exactly
   * once before the body runs.
   *
   * @param a the first operand to evaluate once per row
   * @param b the second operand to evaluate once per row
   * @param body the function that consumes both evaluated operands
   * @return a column expression applying {@code body} to single evaluations of {@code a} and {@code
   *     b}
   */
  @Nonnull
  public static Column let(
      @Nonnull final Column a,
      @Nonnull final Column b,
      @Nonnull final BinaryOperator<Column> body) {
    return let(a, aa -> let(b, bb -> body.apply(aa, bb)));
  }

  /**
   * Evaluates {@code value} exactly once per row and passes the result to {@code body}.
   *
   * <p>This matters for {@link org.apache.spark.sql.catalyst.expressions.Nondeterministic} operands
   * such as {@link TraceExpression}: without materialisation, each reference to the same
   * non-deterministic expression in a Spark tree evaluates independently, firing side effects
   * multiple times.
   *
   * <p>For deterministic {@code value}, returns {@code body.apply(value)} directly, incurring no
   * HOF overhead. For non-deterministic {@code value}, uses {@code
   * element_at(transform(array(value), body), 1)} to materialise the operand once via {@code array}
   * before the lambda runs.
   *
   * <p>The result is {@code Nondeterministic} if and only if {@code value} or the expression
   * returned by {@code body} is.
   *
   * <p>The resulting expression has no logical-plan dependency and composes inside any relational
   * context (select, filter, join, window). Unlike Spark Catalyst's {@code With} expression, it
   * does not rewrite into a {@code Project} operator.
   *
   * <p><strong>Constraint.</strong> When {@code value} is non-deterministic, it MUST NOT contain a
   * SQL aggregate or window expression; Spark's analyzer rejects these inside higher-order function
   * arguments.
   *
   * @param value the operand to evaluate once per row
   * @param body the lambda that consumes the evaluated operand
   * @return a column expression applying {@code body} to a single evaluation of {@code value}
   */
  @Nonnull
  public static Column let(@Nonnull final Column value, @Nonnull final UnaryOperator<Column> body) {
    // Deterministic expressions need no materialisation: identical references in the tree always
    // produce the same value, so single-fire is trivially satisfied. The HOF wrapper is reserved
    // for non-deterministic operands (e.g. TraceExpression) that fire side effects on every
    // tree reference.
    if (isDeterministic(value)) {
      return body.apply(value);
    }
    return bind(value, body);
  }

  /**
   * Evaluates a value once per row, deterministic or not, and passes it to a body, as {@link #let}
   * does for a non-deterministic value. Binding a deterministic value also keeps a body that
   * references it many times from being inlined at each reference, at the cost that the body is
   * interpreted, not code-generated, because Spark's {@code transform} is not.
   *
   * @param value the operand to evaluate once per row
   * @param body the lambda that consumes the evaluated operand
   * @return a column expression applying {@code body} to a single evaluation of {@code value}
   */
  @Nonnull
  public static Column bind(
      @Nonnull final Column value, @Nonnull final UnaryOperator<Column> body) {
    return element_at(transform(array(value), body::apply), 1);
  }

  /**
   * Returns whether a column is deterministic, which is to say that every reference to it in an
   * expression tree produces the same value and has no side effect.
   *
   * @param column the column to check
   * @return {@code true} if the column and every expression within it are deterministic
   */
  public static boolean isDeterministic(@Nonnull final Column column) {
    // ColumnConversions$.MODULE$.expression() is used instead of ExpressionUtils.expression()
    // because ExpressionUtils can return a surrogate expression (e.g. when the Column wraps a
    // compound expression like concat or coalesce whose children include a Nondeterministic node)
    // that reports deterministic() = true even though the full expression tree contains a
    // non-deterministic sub-expression. ColumnConversions$.MODULE$.expression() always returns the
    // real underlying Catalyst Expression, preserving the correct determinism semantics through
    // the entire tree.
    return ColumnConversions$.MODULE$.expression(column).deterministic();
  }
}
