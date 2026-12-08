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

import static au.csiro.pathling.sql.SqlFunctions.let;
import static au.csiro.pathling.utilities.Preconditions.checkPresent;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.when;

import au.csiro.pathling.definition.NodeDefinition;
import au.csiro.pathling.errors.InvalidUserInputError;
import au.csiro.pathling.fhirpath.FhirPathType;
import au.csiro.pathling.fhirpath.Materializable;
import au.csiro.pathling.fhirpath.Numeric;
import au.csiro.pathling.fhirpath.StringCoercible;
import au.csiro.pathling.fhirpath.column.ColumnRepresentation;
import au.csiro.pathling.fhirpath.column.DefaultRepresentation;
import au.csiro.pathling.fhirpath.column.StoredDecimal;
import au.csiro.pathling.fhirpath.comparison.ColumnComparator;
import au.csiro.pathling.fhirpath.comparison.Comparable;
import au.csiro.pathling.fhirpath.comparison.DecimalComparator;
import au.csiro.pathling.fhirpath.comparison.StoredDecimalComparator;
import au.csiro.pathling.schema.annotation.kinds.DecimalNumericKind;
import au.csiro.pathling.sql.misc.DecimalToLiteral;
import au.csiro.pathling.utilities.SystemDecimal;
import jakarta.annotation.Nonnull;
import java.math.BigDecimal;
import java.util.Optional;
import java.util.function.Function;
import org.apache.spark.sql.Column;
import org.hl7.fhir.r4.model.DecimalType;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;

/**
 * Represents a collection of decimals.
 *
 * <p>A decimal is either stored or computed, as its collection's definition tells (decision 147). A
 * stored decimal, reached by traversal, is held as its stored text and its numeric annotation (see
 * {@link StoredDecimal}), and keeps its definition through {@code where()}, {@code first()}, {@code
 * distinct()} and a union of stored decimals. A computed decimal, such as a literal, the result of
 * arithmetic or {@code toDecimal()}, or an integer promoted to a decimal, has no definition, and is
 * held as the engine's System.Decimal, {@link SystemDecimal#TYPE}. A stored decimal is converted to
 * a computed one wherever it is computed with ({@link #toEngineForm()}), and is compared and
 * deduplicated by its number either way.
 *
 * @author John Grimes
 */
public class DecimalCollection extends Collection
    implements Comparable, Numeric, StringCoercible, Materializable {

  /**
   * Creates a new DecimalCollection.
   *
   * @param columnRepresentation the column representation for this collection
   * @param fhirPathType the FhirPath type
   * @param fhirType the FHIR type
   * @param definition the node definition
   */
  protected DecimalCollection(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final Optional<FhirPathType> fhirPathType,
      @Nonnull final Optional<FHIRDefinedType> fhirType,
      @Nonnull final Optional<NodeDefinition> definition) {
    super(columnRepresentation, fhirPathType, fhirType, definition);
  }

  /**
   * Returns a new instance with the specified column and definition.
   *
   * @param columnRepresentation The column to use
   * @param definition The definition to use
   * @return A new instance of {@link DecimalCollection}
   */
  @Nonnull
  public static DecimalCollection build(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final Optional<NodeDefinition> definition) {
    return new DecimalCollection(
        columnRepresentation,
        Optional.of(FhirPathType.DECIMAL),
        Optional.of(FHIRDefinedType.DECIMAL),
        definition);
  }

  /**
   * Returns a new instance with the specified column and unknown definition.
   *
   * @param columnRepresentation The column to use
   * @return A new instance of {@link DecimalCollection}
   */
  @Nonnull
  public static DecimalCollection build(@Nonnull final ColumnRepresentation columnRepresentation) {
    return DecimalCollection.build(columnRepresentation, Optional.empty());
  }

  /**
   * Returns a new instance, parsed from a FHIRPath literal. The literal is typed as System.Decimal,
   * {@link SystemDecimal#TYPE}, whatever its own digits, so that arithmetic on it keeps the
   * precision it keeps for any other decimal (ADR-0009).
   *
   * @param literal the FHIRPath representation of the literal
   * @return a new instance of {@link DecimalCollection}
   * @throws NumberFormatException if the literal is malformed
   */
  @Nonnull
  public static DecimalCollection fromLiteral(@Nonnull final String literal)
      throws NumberFormatException {
    final BigDecimal value = parseLiteral(literal);
    // The literal fits the type, as parseLiteral checks, so the cast is exact.
    return DecimalCollection.build(new DefaultRepresentation(lit(value).cast(getDecimalType())));
  }

  /**
   * Returns a new instance based upon a {@link DecimalType}, such as a view's constant. The value
   * is System.Decimal, {@link SystemDecimal#TYPE}, as a literal is: rounded once, half up, to its
   * scale, and empty where it has more integer digits than the type holds. Unlike a literal, it is
   * a value rather than an expression, so it is not an error where it does not fit.
   *
   * @param value The value to use
   * @return A new instance of {@link DecimalCollection}
   */
  @Nonnull
  public static DecimalCollection fromValue(@Nonnull final DecimalType value) {
    // The annotation's value fits the type, or is null, so the cast is exact.
    return DecimalCollection.build(
        new DefaultRepresentation(
            lit(DecimalNumericKind.annotationValue(value.getValue())).cast(getDecimalType())));
  }

  /**
   * Parses a FHIRPath decimal literal into a {@link BigDecimal}.
   *
   * @param literal The FHIRPath representation of the literal
   * @return The parsed {@link BigDecimal}
   */
  @Nonnull
  public static BigDecimal parseLiteral(final @Nonnull String literal) {
    final BigDecimal value = new BigDecimal(literal);
    requireFitsSystemDecimal(value, "Decimal", literal);
    return value;
  }

  /**
   * Checks that the value of a literal fits System.Decimal, {@link SystemDecimal#TYPE}, so that it
   * is an error rather than a null or rounded value wherever it is cast to the type.
   *
   * @param value the value of the literal
   * @param kind the kind of literal, such as {@code Decimal}, for the error message
   * @param literal the FHIRPath representation of the literal, for the error message
   * @throws InvalidUserInputError if the value has more integer or fractional digits than
   *     System.Decimal holds
   */
  static void requireFitsSystemDecimal(
      @Nonnull final BigDecimal value, @Nonnull final String kind, @Nonnull final String literal) {
    // Together with the scale, the integer digits also bound the literal's precision.
    if (value.precision() - value.scale() > SystemDecimal.INTEGER_DIGITS) {
      throw new InvalidUserInputError(
          kind
              + " literal exceeded maximum integer digits supported ("
              + SystemDecimal.INTEGER_DIGITS
              + "): "
              + literal);
    }
    if (value.scale() > SystemDecimal.SCALE) {
      throw new InvalidUserInputError(
          kind
              + " literal exceeded maximum scale supported ("
              + SystemDecimal.SCALE
              + "): "
              + literal);
    }
  }

  /**
   * Gets the decimal data type used for representing decimal values in Spark, which is the type of
   * the engine's System.Decimal, {@link SystemDecimal#TYPE}.
   *
   * @return the {@link org.apache.spark.sql.types.DataType} used for representing decimal values in
   *     Spark
   */
  @Nonnull
  public static org.apache.spark.sql.types.DecimalType getDecimalType() {
    return SystemDecimal.TYPE;
  }

  /**
   * Returns this collection with its values as {@link SystemDecimal#TYPE}, so that decimals of
   * different precisions share one SQL type and can be held in one array.
   *
   * <p>The cast is a safe one, so an out-of-range value yields null rather than raising under ANSI
   * mode, independent of the session-wide setting. It keeps the cardinality of the collection.
   *
   * @return this collection, with its values as {@link SystemDecimal#TYPE}
   */
  @Override
  @Nonnull
  public DecimalCollection withSharedSqlType() {
    // Stored decimals combined into one array are reconciled by the merge, as their annotation
    // fields can differ.
    return isStored() ? this : copyWith(getColumn().elementTryCast(getDecimalType()));
  }

  /**
   * Returns whether the values of this collection are stored decimals, as traversal reached them
   * from the data, rather than computed ones. A computed decimal has no definition.
   *
   * @return true where the values are stored decimals
   */
  public boolean isStored() {
    return getDefinition().isPresent();
  }

  /**
   * Stored decimals are held in the shape the stored data gives them, so a combination of them
   * alone keeps them stored (decision 147). A combination with a computed decimal converts them.
   *
   * @return true where the values are stored decimals
   */
  @Override
  public boolean holdsStoredStructures() {
    return isStored();
  }

  /**
   * Gets this collection as computed decimals: a stored decimal is taken as its number, the stored
   * numeric annotation or else its decoded text, deferred until it is read (decision 142, D8).
   *
   * @return the collection, as computed decimals
   */
  @Override
  @Nonnull
  public DecimalCollection toEngineForm() {
    if (!isStored()) {
      return this;
    }
    // A decimal held with its id and extensions that has no value has no number, and is left out.
    // An invalid decimal, or one the System.Decimal cannot hold, is an element, so it is kept, as a
    // null item where it repeats, and counts towards the cardinality of the collection (FR-012,
    // R29). It is left out only where it is combined with a computed value (R38).
    final ColumnRepresentation decimals =
        holdsPrimitiveMetadata() ? withoutValuelessItems().getColumn() : getColumn();
    return DecimalCollection.build(decimals.transform(StoredDecimal::number));
  }

  /**
   * {@inheritDoc}
   *
   * <p>A stored decimal is invalid where it has no number: where its text does not decode, or the
   * System.Decimal cannot hold it (R29).
   */
  @Override
  @Nonnull
  public Column validOrNull(@Nonnull final Column value) {
    return isStored() ? let(value, d -> when(StoredDecimal.number(d).isNotNull(), d)) : value;
  }

  /**
   * Returns this collection without the stored decimals that have no text, which only a decimal
   * held with its id and extensions without a value can be. A decimal whose text does not decode is
   * an element, and is kept (FR-012).
   *
   * @return this collection, without the decimals that have no text
   */
  @Nonnull
  public DecimalCollection withoutValuelessItems() {
    return isStored()
        ? copyWith(
            getColumn()
                .transform(stored -> let(stored, d -> when(StoredDecimal.text(d).isNotNull(), d)))
                .removeNulls())
        : this;
  }

  /**
   * {@inheritDoc}
   *
   * <p>A stored decimal is an item wherever it has a text, whether or not it has a number, so a
   * decimal whose text does not decode is a value of its type (FR-015.2).
   */
  @Override
  @Nonnull
  public BooleanCollection asBooleanSingleton() {
    return isStored()
        ? withoutValuelessItems()
            .asSingular()
            .map(ColumnRepresentation::toBoolean, BooleanCollection::build)
        : super.asBooleanSingleton();
  }

  @Override
  public boolean isComparableTo(@Nonnull final Collection path) {
    return IntegerCollection.getComparableTypes().contains(path.getClass());
  }

  @Nonnull
  @Override
  public Function<Numeric, Collection> getMathOperation(@Nonnull final MathOperation operation) {
    return target -> {
      final Column sourceNumeric = checkPresent(this.getNumericValue());
      final Column targetNumeric = checkPresent(target.getNumericValue());
      Column result = operation.getSparkFunction().apply(sourceNumeric, targetNumeric);

      return switch (operation) {
        case ADDITION, SUBTRACTION, MULTIPLICATION, DIVISION, MODULUS -> {
          // Safe cast so a result that overflows System.Decimal yields NULL rather than raising
          // under ANSI mode, independent of the session-wide setting.
          result = result.try_cast(getDecimalType());
          yield DecimalCollection.build(new DefaultRepresentation(result));
        }
      };
    };
  }

  @Nonnull
  @Override
  public Optional<Column> getNumericValue() {
    return Optional.of(toEngineForm().getColumn().getValue());
  }

  /**
   * {@inheritDoc}
   *
   * <p>A decimal is given as its number, without trailing fractional zeros, a stored one as well as
   * a computed one, so a stored {@code 1.50} gives {@code 1.5} (R25). A stored decimal without a
   * number gives nothing (FR-015.1).
   */
  @Override
  @Nonnull
  public StringCollection asStringPath() {
    // Convert the decimal to a singular string using a UDF to ensure correct formatting.
    return toEngineForm()
        .asSingular()
        .map(
            cr -> cr.callUdf(DecimalToLiteral.FUNCTION_NAME, DefaultRepresentation.empty()),
            StringCollection::build);
  }

  @Nonnull
  @Override
  public DecimalCollection copyWith(@Nonnull final ColumnRepresentation newValue) {
    return (DecimalCollection) super.copyWith(newValue);
  }

  @Override
  @Nonnull
  public Collection negate() {
    return Numeric.defaultNegate(toEngineForm());
  }

  /**
   * {@inheritDoc}
   *
   * <p>A stored decimal that the engine's System.Decimal holds is output as its stored text, and a
   * computed one as its number (R28). A stored decimal without a number, an invalid one or one the
   * System.Decimal cannot hold, has no System value and is left out (FR-017, FR-017a, R29).
   */
  @Override
  @Nonnull
  public Column toExternalValue() {
    if (isStored()) {
      return getColumn()
          .transform(
              stored ->
                  let(
                      stored,
                      decimal ->
                          when(
                              StoredDecimal.number(decimal).isNotNull(),
                              StoredDecimal.text(decimal))))
          .removeNulls()
          .getValue();
    }
    return getColumn()
        .transformWithUdf(DecimalToLiteral.FUNCTION_NAME, DefaultRepresentation.empty())
        .getValue();
  }

  /**
   * {@inheritDoc}
   *
   * <p>A decimal is given to a caller as its number, the engine's System.Decimal, whether stored or
   * computed (decision 147).
   */
  @Override
  @Nonnull
  public ColumnRepresentation getOutputColumn() {
    // A decimal without a number has no System value, so it is left out (FR-017a).
    return toEngineForm().getColumn().removeNulls();
  }

  @Override
  public boolean convertibleTo(@Nonnull final Collection other) {
    return other
        .getType()
        .filter(FhirPathType.QUANTITY::equals)
        .map(t -> true)
        .orElseGet(() -> super.convertibleTo(other));
  }

  @Override
  @Nonnull
  public Collection castAs(@Nonnull final Collection other) {
    return other
        .getType()
        .filter(FhirPathType.QUANTITY::equals)
        .map(t -> (Collection) QuantityCollection.fromNumeric(toEngineForm().getColumn()))
        .orElseGet(() -> super.castAs(other));
  }

  @Override
  @Nonnull
  public ColumnComparator getComparator() {
    return isStored() ? StoredDecimalComparator.getInstance() : DecimalComparator.getInstance();
  }
}
