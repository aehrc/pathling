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

package au.csiro.pathling.fhirpath.column;

import static au.csiro.pathling.sql.SqlFunctions.let;
import static au.csiro.pathling.utilities.Functions.maybeCast;
import static java.util.Objects.nonNull;
import static org.apache.spark.sql.functions.array;
import static org.apache.spark.sql.functions.callUDF;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.exists;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.raise_error;
import static org.apache.spark.sql.functions.size;
import static org.apache.spark.sql.functions.try_element_at;
import static org.apache.spark.sql.functions.when;

import au.csiro.pathling.definition.ElementDefinition;
import au.csiro.pathling.encoders.ColumnFunctions;
import au.csiro.pathling.fhirpath.definition.PrimitiveMetadata;
import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.BinaryOperator;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Column$;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.internal.Literal;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;
import scala.Predef;

/**
 * Describes the representation of a {@link au.csiro.pathling.fhirpath.collection.Collection} within
 * a {@link org.apache.spark.sql.Dataset}.
 *
 * <p>Also provides operations for transforming and manipulating the representation.
 *
 * @author Piotr Szul
 * @author John Grimes
 */
public abstract class ColumnRepresentation {

  /**
   * Wrapper on the Spark SQL functions object to allow easier access to functions in Java.
   *
   * @param arrayColumn the array column
   * @param index the index
   * @return the column at the specified index
   */
  @Nonnull
  public static Column getAt(@Nonnull final Column arrayColumn, final int index) {
    return functions.get(arrayColumn, lit(index));
  }

  /** Error message used when expecting a singular collection but finding multiple elements. */
  public static final String DEF_NOT_SINGULAR_ERROR =
      "Expecting a collection with a single element but it has many.";

  /**
   * Create a new {@link ColumnRepresentation} from the result of a function that takes two {@link
   * Column} operands and returns a single {@link Column} result.
   *
   * @param left The left operand
   * @param right The right operand
   * @param operator The function to apply to the operands
   * @return A new {@link ColumnRepresentation} representing the result of the function
   */
  @Nonnull
  public static ColumnRepresentation binaryOperator(
      @Nonnull final ColumnRepresentation left,
      @Nonnull final ColumnRepresentation right,
      @Nonnull final BinaryOperator<Column> operator) {
    return new DefaultRepresentation(operator.apply(left.getValue(), right.getValue()));
  }

  /**
   * Create a new {@link ColumnRepresentation} from the result of a function that takes the column
   * of this representation and returns a new {@link Column}.
   *
   * @param function The function to apply to the column
   * @return A new {@link ColumnRepresentation} containing the result of the function
   */
  @Nonnull
  public ColumnRepresentation call(@Nonnull final UnaryOperator<Column> function) {
    return copyOf(function.apply(getValue()));
  }

  /**
   * Get the underlying {@link Column} that this representation is based on.
   *
   * @return The underlying {@link Column}
   */
  @Nonnull
  public abstract Column getValue();

  /**
   * Create a new {@link ColumnRepresentation} from a new {@link Column}.
   *
   * <p>This method preserves the representation type - a {@link ResourceRepresentation} will return
   * a new {@link ResourceRepresentation}, and a {@link DefaultRepresentation} will return a new
   * {@link DefaultRepresentation}. This is important for maintaining correct behavior when
   * transforming columns in different schema contexts.
   *
   * @param newValue The new {@link Column} to represent
   * @return A new {@link ColumnRepresentation} representing the new column
   */
  @Nonnull
  public abstract ColumnRepresentation copyOf(@Nonnull final Column newValue);

  /**
   * Maps the current {@link ColumnRepresentation} using a lambda function.
   *
   * @param lambda The lambda function to apply to the column
   * @return A new {@link ColumnRepresentation} containing the result of the function
   */
  @Nonnull
  public ColumnRepresentation map(@Nonnull final UnaryOperator<Column> lambda) {
    return copyOf(lambda.apply(getValue()));
  }

  /**
   * Create a new {@link ColumnRepresentation} by providing two functions: one that takes an array
   * and one that takes a singular value. The array function is applied to the column if it is an
   * array, and the singular function is applied to the column if it is not an array.
   *
   * @param arrayExpression The function to apply to the column if it is an array
   * @param singularExpression The function to apply to the column if it is not an array
   * @return A new {@link ColumnRepresentation} representing the result of the function
   */
  @Nonnull
  public abstract ColumnRepresentation vectorize(
      @Nonnull final UnaryOperator<Column> arrayExpression,
      @Nonnull final UnaryOperator<Column> singularExpression);

  /**
   * Flattens the current {@link ColumnRepresentation}.
   *
   * @return A new {@link ColumnRepresentation} that is flattened
   */
  @Nonnull
  public abstract ColumnRepresentation flatten();

  /**
   * Returns a new {@link ColumnRepresentation} that represents the result of traversing to a nested
   * field within the current representation. The result is flattened. Where the input schema does
   * not carry the field, the traversal yields a null of the null type.
   *
   * @param fieldName The name of the field to traverse to
   * @return A new {@link ColumnRepresentation} representing the result of the traversal
   */
  @Nonnull
  public ColumnRepresentation traverse(@Nonnull final String fieldName) {
    return traverse(fieldName, Optional.empty(), DataTypes.NullType);
  }

  /**
   * Returns a new {@link ColumnRepresentation} that represents the result of traversing to a nested
   * field within the current representation. This method also takes the FHIR type of the field into
   * account to return a more specific representation.
   *
   * <p>The field is taken to be singular, so where the input schema does not carry it the result is
   * a null of the storage type of a primitive, or of the null type otherwise.
   *
   * @param fieldName The name of the field to traverse to
   * @param fhirType The FHIR type of the field
   * @return A new {@link ColumnRepresentation} representing the result of the traversal
   */
  @Nonnull
  public ColumnRepresentation traverse(
      @Nonnull final String fieldName, @Nonnull final Optional<FHIRDefinedType> fhirType) {
    return traverse(fieldName, fhirType, AbsentElementTypes.singular(fhirType));
  }

  /**
   * Returns a new {@link ColumnRepresentation} that represents the result of traversing to a nested
   * field, which yields a null of the given type where the input schema does not carry the field
   * (FR-054).
   *
   * @param fieldName The name of the field to traverse to
   * @param fhirType The FHIR type of the field
   * @param fallback The type of the null that stands for the field where it is absent, per FR-055
   * @return A new {@link ColumnRepresentation} representing the result of the traversal
   */
  @Nonnull
  public abstract ColumnRepresentation traverse(
      @Nonnull final String fieldName,
      @Nonnull final Optional<FHIRDefinedType> fhirType,
      @Nonnull final DataType fallback);

  /**
   * Returns a new {@link ColumnRepresentation} that represents the result of traversing to the
   * element with the given definition. Where the input schema does not carry the element, the
   * result is a null of the type the definition gives it (FR-055).
   *
   * @param definition The definition of the element to traverse to
   * @return A new {@link ColumnRepresentation} representing the result of the traversal
   */
  @Nonnull
  public ColumnRepresentation traverse(@Nonnull final ElementDefinition definition) {
    if (PrimitiveMetadata.carriedBy(Optional.of(definition))) {
      return traverseWithMetadata(
          definition.getElementName(), definition.getFhirType(), AbsentElementTypes.of(definition));
    }
    return traverse(
        definition.getElementName(), definition.getFhirType(), AbsentElementTypes.of(definition));
  }

  /**
   * Returns a new {@link ColumnRepresentation} that represents the result of traversing to a
   * primitive that is read with its id and extensions (decision 141, D14): a structure of its
   * value, its {@code id} and {@code extension}, and its annotations, where the schema carries them
   * (decision 152). Where the input schema does not carry the field, the result is as {@link
   * #traverse(String, Optional, DataType)} gives it.
   *
   * <p>By default the primitive is traversed as it is without them, which suits a representation
   * that holds no stored data.
   *
   * @param fieldName The name of the field to traverse to
   * @param fhirType The FHIR type of the field
   * @param fallback The type of the null that stands for the field where it is absent
   * @return A new {@link ColumnRepresentation} representing the result of the traversal
   */
  @Nonnull
  public ColumnRepresentation traverseWithMetadata(
      @Nonnull final String fieldName,
      @Nonnull final Optional<FHIRDefinedType> fhirType,
      @Nonnull final DataType fallback) {
    return traverse(fieldName, fhirType, fallback);
  }

  /**
   * Returns a new {@link ColumnRepresentation} that represents the extensions of the elements in
   * this representation, which are their inline {@code extension} fields (decision 75). The result
   * is flattened, and a null position is no item, at every level (FR-013).
   *
   * @return A new {@link ColumnRepresentation} representing the extensions
   */
  @Nonnull
  public ColumnRepresentation traverseExtension() {
    return copyOf(ColumnFunctions.traverseExtension(getValue()))
        .removeNulls()
        .flatten()
        .removeNulls();
  }

  /**
   * Returns a new {@link ColumnRepresentation} that represents the result of traversing to a nested
   * field within the current representation. The results can be nested.
   *
   * <p>Where the input schema does not carry the field, the result is a null of the null type. A
   * caller that relies on the type of the result, such as one that expects an array, uses {@link
   * #getField(String, DataType)} instead.
   *
   * @param fieldName The name of the field to traverse to
   * @return A new {@link ColumnRepresentation} representing the result of the traversal
   */
  @Nonnull
  public ColumnRepresentation getField(@Nonnull final String fieldName) {
    return getField(fieldName, DataTypes.NullType);
  }

  /**
   * Returns a new {@link ColumnRepresentation} that represents the result of traversing to a nested
   * field within the current representation, where the input schema may not carry the field. The
   * results can be nested.
   *
   * <p>Where the field is absent, the result is a null of the given type, so that an expression
   * built over the result resolves as it does over the present field (FR-025).
   *
   * @param fieldName The name of the field to traverse to
   * @param fallback The type of the null that stands for the field where it is absent
   * @return A new {@link ColumnRepresentation} representing the result of the traversal
   */
  @Nonnull
  public abstract ColumnRepresentation getField(
      @Nonnull final String fieldName, @Nonnull final DataType fallback);

  /**
   * Converts the current {@link ColumnRepresentation} to a string value.
   *
   * @return An optional string value of the current {@link ColumnRepresentation}
   */
  public Optional<String> asStringValue() {
    return Optional.of(getValue().node())
        .flatMap(maybeCast(Literal.class))
        .map(Literal::value)
        .map(Object::toString);
  }

  /**
   * Converts the current {@link ColumnRepresentation} to an array.
   *
   * @return A new {@link ColumnRepresentation} that is an array
   */
  @Nonnull
  public ColumnRepresentation toArray() {
    return vectorize(UnaryOperator.identity(), c -> let(c, x -> when(x.isNotNull(), array(x))));
  }

  /**
   * Returns the current {@link ColumnRepresentation} or a literal value if the current one is null.
   *
   * @param value The literal value to return if the current {@link ColumnRepresentation} is null
   * @return The current {@link ColumnRepresentation} or the literal value if the current one is
   *     null
   */
  @Nonnull
  public ColumnRepresentation orElse(@Nonnull final Object value) {
    return copyOf(coalesce(getValue(), lit(value)));
  }

  /**
   * Returns a singular value from the current {@link ColumnRepresentation}.
   *
   * @return A new {@link ColumnRepresentation} that is a singular value
   */
  @Nonnull
  public ColumnRepresentation singular() {
    return singular(null);
  }

  /**
   * Returns a singular value from the current {@link ColumnRepresentation}.
   *
   * @param errorMessage the error message to use when the representation cannot be singularized.
   * @return A new {@link ColumnRepresentation} that is a singular value
   */
  @Nonnull
  public ColumnRepresentation singular(@Nullable final String errorMessage) {
    final String resolvedError = nonNull(errorMessage) ? errorMessage : DEF_NOT_SINGULAR_ERROR;
    // Both size(x) and getAt(x, 0) reference the operand; let() ensures a nondeterministic
    // operand (e.g. a traced column) fires exactly once per row rather than twice.
    return vectorize(
        c ->
            let(
                c,
                x -> when(size(x).gt(1), raise_error(lit(resolvedError))).otherwise(getAt(x, 0))),
        UnaryOperator.identity());
  }

  /**
   * Returns the single value from the current {@link ColumnRepresentation}, or null where it holds
   * more than one value. This suits functions that FHIRPath defines as empty, rather than an error,
   * for input of more than one item.
   *
   * @return A new {@link ColumnRepresentation} that is a singular value
   */
  @Nonnull
  public ColumnRepresentation singularOrNull() {
    // Both size(x) and getAt(x, 0) reference the operand; let() ensures a nondeterministic
    // operand fires exactly once per row rather than twice.
    return vectorize(
        c -> let(c, x -> when(size(x).equalTo(1), getAt(x, 0))), UnaryOperator.identity());
  }

  /**
   * Creates a Column expression that enforces the singularity constraint. This should be called
   * when a singular value is required but will not be directly used, to ensure the constraint is
   * checked during evaluation.
   *
   * <p>The returned Column evaluates to null if the constraint is satisfied, or raises an error if
   * the collection has multiple elements.
   *
   * @return A Column that enforces singularity and evaluates to null
   */
  @Nonnull
  public Column ensureSingular() {
    return vectorize(
            arrayColumn ->
                when(size(arrayColumn).gt(1), raise_error(lit(DEF_NOT_SINGULAR_ERROR)))
                    .otherwise(lit(null)),
            singularColumn -> lit(null))
        .getValue();
  }

  /**
   * Converts the current {@link ColumnRepresentation} a plural representation. The values are
   * represented as arrays where an empty collection is represented as an empty array. This is
   * different from the {@link ColumnRepresentation#toArray()} method which represents an empty
   * collection as null.
   *
   * @return A new {@link ColumnRepresentation} that is an array
   */
  @Nonnull
  public ColumnRepresentation plural() {
    // Array branch: coalesce maps null to an empty array. Scalar branch: filter on a one-element
    // array drops the element when null, yielding either a singleton or an empty array.
    // Each operand is referenced once, so nondeterministic operands fire exactly once per row.
    return vectorize(a -> coalesce(a, array()), c -> functions.filter(array(c), Column::isNotNull));
  }

  /**
   * Applies a mapping column to this column representation.
   *
   * @param mapColumn the mapping column to apply
   * @return a new ColumnRepresentation with the mapping applied
   */
  @Nonnull
  public ColumnRepresentation applyTo(@Nonnull final Column mapColumn) {
    return transform(mapColumn::apply).removeNulls().flatten();
  }

  /**
   * Filters the current {@link ColumnRepresentation} using a lambda function.
   *
   * @param lambda The lambda function to use for filtering
   * @return A new {@link ColumnRepresentation} that is filtered
   */
  @Nonnull
  public ColumnRepresentation filter(@Nonnull final UnaryOperator<Column> lambda) {
    return vectorize(
        c -> functions.filter(c, lambda::apply),
        c -> let(c, x -> when(x.isNotNull().and(lambda.apply(x)), x)));
  }

  /**
   * Inverts the current {@link ColumnRepresentation} (applies unary minus).
   *
   * @return A new {@link ColumnRepresentation} that is inverted
   */
  @Nonnull
  public ColumnRepresentation negate() {
    return map(Column::unary_$minus);
  }

  /**
   * Checks if the current {@link ColumnRepresentation} matches a regular expression.
   *
   * @param regex The regular expression to match against
   * @return A new {@link ColumnRepresentation} that is the result of the match
   */
  @Nonnull
  public ColumnRepresentation like(@Nonnull final String regex) {
    return copyOf(getValue().rlike(regex));
  }

  /**
   * Removes nulls from the current {@link ColumnRepresentation}.
   *
   * @return A new {@link ColumnRepresentation} that has no nulls
   */
  @Nonnull
  public ColumnRepresentation removeNulls() {
    return vectorize(c -> functions.filter(c, Column::isNotNull), UnaryOperator.identity());
  }

  /**
   * Converts empty arrays to nulls in the current {@link ColumnRepresentation}.
   *
   * @return A new {@link ColumnRepresentation} when all empty collections are represented as NULLs
   *     regardless of their arity.
   */
  @Nonnull
  public ColumnRepresentation normaliseNull() {
    return vectorize(
        c -> let(c, x -> when(size(x).equalTo(0), lit(null)).otherwise(x)),
        UnaryOperator.identity());
  }

  /**
   * Converts the current {@link ColumnRepresentation} to a canonical form.
   *
   * @return a canonical form of this column representation
   */
  @Nonnull
  public ColumnRepresentation asCanonical() {
    return removeNulls().normaliseNull();
  }

  /**
   * Transforms the current {@link ColumnRepresentation} in a way that only affects a singular value
   * if it is not null.
   *
   * @param lambda The lambda function to use for transformation
   * @return A new {@link ColumnRepresentation} that is transformed
   */
  @Nonnull
  public ColumnRepresentation transform(final UnaryOperator<Column> lambda) {
    return vectorize(
        c -> functions.transform(c, lambda::apply),
        c -> let(c, x -> when(x.isNotNull(), lambda.apply(x))));
  }

  /**
   * Transforms the current {@link ColumnRepresentation} using a lambda that receives both the
   * element and its 0-based index within the array.
   *
   * @param lambda the function to apply to each element and its index
   * @return a new {@link ColumnRepresentation} that is transformed
   */
  @Nonnull
  public ColumnRepresentation transformWithIndex(
      @Nonnull final BiFunction<Column, Column, Column> lambda) {
    return vectorize(
        c -> functions.transform(c, lambda::apply),
        c -> when(c.isNotNull(), lambda.apply(c, lit(0))));
  }

  /**
   * Aggregates the current {@link ColumnRepresentation} using a zero value and an aggregator
   * function.
   *
   * <p>{@code zeroValue} MUST be the identity element of {@code aggregator} — i.e. {@code
   * aggregator(zeroValue, x) == x} for all x. This identity property is used to simplify the scalar
   * branch to {@code coalesce(c, zeroValue)}.
   *
   * @param zeroValue The identity element for {@code aggregator}
   * @param aggregator The aggregator function to use for aggregation
   * @return A new {@link ColumnRepresentation} that is aggregated
   */
  @Nonnull
  public ColumnRepresentation aggregate(
      @Nonnull final Object zeroValue, final BinaryOperator<Column> aggregator) {
    // functions.aggregate(null_array, ...) returns null; coalesce maps that to the zero value,
    // matching the original null-array contract with a single reference to the operand.
    // The scalar branch reduces to coalesce(c, zero) since aggregator(zero, x) == x.
    return vectorize(
        c -> coalesce(functions.aggregate(c, lit(zeroValue), aggregator::apply), lit(zeroValue)),
        c -> coalesce(c, lit(zeroValue)));
  }

  /**
   * Returns the first value from the current {@link ColumnRepresentation}.
   *
   * @return A new {@link ColumnRepresentation} that is the first value
   */
  @Nonnull
  public ColumnRepresentation first() {

    return vectorize(a -> getAt(a, 0), UnaryOperator.identity());
  }

  /**
   * Returns the value at an index of the current {@link ColumnRepresentation}. A singular value is
   * a collection of one item, so only index 0 returns it.
   *
   * @param index the zero-based index of the value, as an integer column
   * @return A new {@link ColumnRepresentation} that is the value at the index, or null where the
   *     index lies outside the bounds of the value, including where it is negative
   */
  @Nonnull
  public ColumnRepresentation elementAt(@Nonnull final Column index) {
    // The get function is zero-based and returns null for any index outside the bounds of the
    // array, where try_element_at would count a negative index from the end (#2805).
    return vectorize(c -> functions.get(c, index), c -> when(index.equalTo(0), c));
  }

  /**
   * Returns the last value from the current {@link ColumnRepresentation}.
   *
   * @return A new {@link ColumnRepresentation} that is the last value
   */
  public ColumnRepresentation last() {
    // try_element_at is the ANSI-safe variant of element_at: it returns null instead of raising
    // INVALID_ARRAY_INDEX for out-of-range indices, including any access against a null or empty
    // array. Pathling runs Spark 4 with ANSI mode enabled (default), so the plain element_at
    // would throw on those inputs. Negative indices count from the end, so -1 yields the last
    // element of a non-empty array.
    return vectorize(c -> try_element_at(c, lit(-1)), UnaryOperator.identity());
  }

  /**
   * Counts the values in the current {@link ColumnRepresentation}.
   *
   * @return A new {@link ColumnRepresentation} that is the count of values
   */
  @Nonnull
  public ColumnRepresentation count() {
    // size(null) resolves differently across both spark.sql.legacy.sizeOfNull and
    // spark.sql.ansi.enabled (Spark uses LEGACY_SIZE_OF_NULL && !ansiEnabled): -1 when sizeOfNull
    // is on and ANSI is off, null otherwise. Guarding the null array explicitly makes the result
    // independent of both flags, yielding zero under every configuration. let() binds the operand
    // once so a nondeterministic operand (e.g. a traced column) fires exactly once per row.
    // The count is taken of an array that stands for the operand and reads less of its elements
    // (decision 143, L2).
    return vectorize(
        c -> let(c, x -> countOf(ColumnFunctions.presenceOf(x))),
        c -> when(c.isNull(), 0).otherwise(1));
  }

  /**
   * Checks if the current {@link ColumnRepresentation} is empty.
   *
   * @return A new {@link ColumnRepresentation} that is the result of the check
   */
  @Nonnull
  public ColumnRepresentation isEmpty() {
    // size(null) resolves differently across both spark.sql.legacy.sizeOfNull and
    // spark.sql.ansi.enabled, so the null array is guarded explicitly to read as empty under every
    // configuration. let() binds the operand once, and the test is made of an array that stands for
    // the operand and reads less of its elements (decision 143, L2).
    return vectorize(c -> let(c, x -> isEmptyOf(ColumnFunctions.presenceOf(x))), Column::isNull);
  }

  /** The size of an array, zero where it is null. */
  @Nonnull
  private static Column countOf(@Nonnull final Column array) {
    return when(array.isNull(), lit(0)).otherwise(size(array));
  }

  /** Whether an array is empty or null. */
  @Nonnull
  private static Column isEmptyOf(@Nonnull final Column array) {
    return when(array.isNull(), lit(true)).otherwise(size(array).equalTo(0));
  }

  /**
   * Gets the boolean value of the current {@link ColumnRepresentation}. Returns `true` for
   * non-empty representations or `null` otherwise. This is NOT a simple type cast!
   *
   * @return A new {@link ColumnRepresentation} with the boolean representation.
   */
  @Nonnull
  public ColumnRepresentation toBoolean() {
    // A null array must read as empty (NULL), not true. Because size(null) resolves differently
    // across both spark.sql.legacy.sizeOfNull and spark.sql.ansi.enabled, the null array is guarded
    // explicitly so a non-empty array yields true and an empty or null array yields NULL under
    // every configuration.
    return vectorize(
        a -> let(a, x -> when(x.isNotNull().and(size(x).notEqual(0)), lit(true))),
        s -> when(s.isNotNull(), lit(true)));
  }

  /**
   * Joins the current {@link ColumnRepresentation} with a separator.
   *
   * @param separator The separator to use for joining
   * @return A new {@link ColumnRepresentation} that is joined
   */
  @Nonnull
  public ColumnRepresentation join(@Nonnull final ColumnRepresentation separator) {
    // NOTE: We must call the Scala companion object `Column$.MODULE$.fn` rather than `Column.fn`
    // because the Scala varargs method `def fn(name: String, cols: Column*)` is not directly
    // accessible from Java. The Scala compiler normally expands `cols*` into a Seq[Column],
    // but Java cannot perform that expansion automatically. To replicate it, we use
    // `Predef.wrapRefArray(...)` to convert the Java array into a Scala `ArraySeq`, then call
    // `.toSeq()` to obtain the immutable `Seq[Column]` expected by the Scala method.
    return vectorize(
        c ->
            Column$.MODULE$.fn(
                "array_join", Predef.wrapRefArray(new Column[] {c, separator.getValue()}).toSeq()),
        UnaryOperator.identity());
  }

  /**
   * Negates the current {@link ColumnRepresentation}.
   *
   * @return A new {@link ColumnRepresentation} that is negated
   */
  @Nonnull
  public ColumnRepresentation not() {
    return transform(functions::not);
  }

  /**
   * Returns the maximum value from the current {@link ColumnRepresentation}.
   *
   * @return A new {@link ColumnRepresentation} that is the maximum value
   */
  @Nonnull
  public ColumnRepresentation max() {
    return vectorize(functions::array_max, UnaryOperator.identity());
  }

  /**
   * Returns the minimum value from the current {@link ColumnRepresentation}.
   *
   * @return A new {@link ColumnRepresentation} that is the minimum value
   */
  @Nonnull
  public ColumnRepresentation min() {
    return vectorize(functions::array_min, UnaryOperator.identity());
  }

  /**
   * Checks if all values in the current {@link ColumnRepresentation} are true.
   *
   * @return A new {@link ColumnRepresentation} that is the result of the check
   */
  @Nonnull
  public ColumnRepresentation allTrue() {
    return min().orElse(true);
  }

  /**
   * Checks if all values in the current {@link ColumnRepresentation} are false.
   *
   * @return A new {@link ColumnRepresentation} that is the result of the check
   */
  @Nonnull
  public ColumnRepresentation allFalse() {
    return max().not().orElse(true);
  }

  /**
   * Checks if any value in the current {@link ColumnRepresentation} is true.
   *
   * @return A new {@link ColumnRepresentation} that is the result of the check
   */
  @Nonnull
  public ColumnRepresentation anyTrue() {
    return max().orElse(false);
  }

  /**
   * Checks if any value in the current {@link ColumnRepresentation} is false.
   *
   * @return A new {@link ColumnRepresentation} that is the result of the check
   */
  @Nonnull
  public ColumnRepresentation anyFalse() {
    return min().not().orElse(false);
  }

  /**
   * Calls a UDF with the current {@link ColumnRepresentation} and other arguments, and uses the
   * result to transform the current {@link ColumnRepresentation}.
   *
   * @param udfName The name of the UDF to call
   * @param args The arguments to pass to the UDF
   * @return A new {@link ColumnRepresentation} that is the result of the UDF call
   */
  @Nonnull
  public ColumnRepresentation transformWithUdf(
      @Nonnull final String udfName, @Nonnull final ColumnRepresentation... args) {
    return transform(
        c ->
            callUDF(
                udfName,
                Stream.concat(Stream.of(c), Stream.of(args).map(ColumnRepresentation::getValue))
                    .toArray(Column[]::new)));
  }

  /**
   * Calls a UDF with the current {@link ColumnRepresentation} and other arguments, and returns the
   * result as a new {@link ColumnRepresentation}.
   *
   * @param udfName The name of the UDF to call
   * @param args The arguments to pass to the UDF
   * @return A new {@link ColumnRepresentation} that is the result of the UDF call
   */
  @Nonnull
  public ColumnRepresentation callUdf(
      @Nonnull final String udfName, @Nonnull final ColumnRepresentation... args) {
    return copyOf(
        callUDF(
            udfName,
            Stream.concat(
                    Stream.of(getValue()), Stream.of(args).map(ColumnRepresentation::getValue))
                .toArray(Column[]::new)));
  }

  /**
   * Casts (elementwise) the current {@link ColumnRepresentation} to a different data type.
   *
   * @param dataType The data type to cast to
   * @return A new {@link ColumnRepresentation} that is the result of the cast
   */
  @Nonnull
  public ColumnRepresentation elementCast(@Nonnull final DataType dataType) {
    return vectorize(a -> a.cast(DataTypes.createArrayType(dataType)), s -> s.cast(dataType));
  }

  /**
   * Safely casts (elementwise) the current {@link ColumnRepresentation} to a different data type,
   * yielding NULL rather than raising an error when a value is non-conforming or out of range. This
   * is the lenient counterpart of {@link #elementCast}, built on Spark's {@code try_cast}, and its
   * result does not depend on the session-wide {@code spark.sql.ansi.enabled} setting.
   *
   * <p>The array branch applies {@code try_cast} to each element individually (via {@code
   * transform}) rather than casting the array as a whole. This is deliberate: a whole-array {@code
   * try_cast} would null the entire collection when any one element fails under ANSI-on, while
   * yielding per-element NULLs under ANSI-off - diverging across settings. Casting per element
   * yields the same per-element NULLs under both settings, preserving result parity.
   *
   * @param dataType the data type to cast to
   * @return a new {@link ColumnRepresentation} where each value is either the cast value or NULL
   */
  @Nonnull
  public ColumnRepresentation elementTryCast(@Nonnull final DataType dataType) {
    return vectorize(
        a -> functions.transform(a, e -> e.try_cast(dataType)), s -> s.try_cast(dataType));
  }

  /**
   * Casts the current {@link ColumnRepresentation} to a string.
   *
   * @return A new {@link ColumnRepresentation} that is the result of the cast
   */
  @Nonnull
  public ColumnRepresentation asString() {
    return elementCast(DataTypes.StringType);
  }

  /**
   * Checks if the current {@link ColumnRepresentation} contains to another one using a specified
   * comparator. If the tested element is NULL the result is also NULL. If the tested collection is
   * NULL the result is false.
   *
   * @param element The element to check for
   * @param comparator The comparator to use
   * @return A new {@link ColumnRepresentation} that is the result of the check
   */
  @Nonnull
  public ColumnRepresentation contains(
      @Nonnull final ColumnRepresentation element,
      @Nonnull final BinaryOperator<Column> comparator) {
    return vectorize(
        a ->
            let(
                element.getValue(),
                ev ->
                    when(
                        ev.isNotNull(),
                        coalesce(exists(a, e -> comparator.apply(e, ev)), lit(false)))),
        c ->
            let(
                element.getValue(),
                ev -> when(ev.isNotNull(), coalesce(comparator.apply(c, ev), lit(false)))));
  }

  /**
   * Traverses the current {@link ColumnRepresentation} to a selected elements in a choice and
   * returns a new {@link ColumnRepresentation} that is the result of the traversal.
   *
   * <p>The variants are coalesced, so they must share a type. The whole ordered list of variants is
   * passed to the unification, rather than folded a pair at a time. A parent holding none of the
   * selected variants gives no item (FR-013).
   *
   * @param unify the unification of the variants' columns, which returns them in the same order
   * @param definitions The definitions to traverse to
   * @return A new {@link ColumnRepresentation} that is the result of the traversal
   */
  @Nonnull
  public ColumnRepresentation traverseChoice(
      @Nonnull final UnaryOperator<List<Column>> unify,
      @Nonnull final ElementDefinition... definitions) {
    return transform(
            c ->
                coalesce(
                    unify
                        .apply(
                            Stream.of(definitions)
                                .map(ed -> this.copyOf(c).traverse(ed).getValue())
                                .toList())
                        .toArray(Column[]::new)))
        .removeNulls();
  }
}
