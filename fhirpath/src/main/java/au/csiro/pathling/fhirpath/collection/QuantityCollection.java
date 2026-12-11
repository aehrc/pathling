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

import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.struct;

import au.csiro.pathling.definition.ElementDefinition;
import au.csiro.pathling.definition.NodeDefinition;
import au.csiro.pathling.definition.defaults.DefaultCompositeDefinition;
import au.csiro.pathling.definition.defaults.DefaultPrimitiveDefinition;
import au.csiro.pathling.encoders.ColumnFunctions;
import au.csiro.pathling.errors.InvalidUserInputError;
import au.csiro.pathling.errors.UnsupportedFhirPathFeatureError;
import au.csiro.pathling.fhirpath.FhirPathQuantity;
import au.csiro.pathling.fhirpath.FhirPathType;
import au.csiro.pathling.fhirpath.Numeric;
import au.csiro.pathling.fhirpath.StringCoercible;
import au.csiro.pathling.fhirpath.TerminologyConcepts;
import au.csiro.pathling.fhirpath.column.ColumnRepresentation;
import au.csiro.pathling.fhirpath.column.DefaultRepresentation;
import au.csiro.pathling.fhirpath.column.QuantityValue;
import au.csiro.pathling.fhirpath.comparison.ColumnComparator;
import au.csiro.pathling.fhirpath.comparison.Comparable;
import au.csiro.pathling.fhirpath.comparison.QuantityComparator;
import au.csiro.pathling.fhirpath.encoding.CodingSchema;
import au.csiro.pathling.fhirpath.encoding.QuantityEncoding;
import au.csiro.pathling.sql.SqlFunctions;
import au.csiro.pathling.sql.misc.QuantityToLiteral;
import jakarta.annotation.Nonnull;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;

/**
 * Represents a FHIRPath expression which refers to an element of type Quantity.
 *
 * @author John Grimes
 */
public class QuantityCollection extends Collection implements Comparable, StringCoercible, Numeric {

  /**
   * Quantity and the types profiled on it. A stored element of any of them is held in the shape it
   * is stored in (decision 80), and taken as a System quantity only where it is computed with.
   */
  public static final Set<FHIRDefinedType> QUANTITY_TYPES =
      Set.of(
          FHIRDefinedType.QUANTITY,
          FHIRDefinedType.AGE,
          FHIRDefinedType.COUNT,
          FHIRDefinedType.DISTANCE,
          FHIRDefinedType.DURATION,
          FHIRDefinedType.SIMPLEQUANTITY,
          FHIRDefinedType.MONEYQUANTITY);

  /**
   * Creates a definition for a Coding element with the specified name and cardinality.
   *
   * @param name The name of the element
   * @param cardinality The cardinality of the element
   * @return An {@link ElementDefinition} representing the Coding type
   */
  public static ElementDefinition createDefinition(
      @Nonnull final String name, final int cardinality) {
    return DefaultCompositeDefinition.of(
        name,
        List.of(
            DefaultPrimitiveDefinition.single("value", FHIRDefinedType.DECIMAL),
            DefaultPrimitiveDefinition.single("unit", FHIRDefinedType.STRING),
            DefaultPrimitiveDefinition.single("system", FHIRDefinedType.URI),
            DefaultPrimitiveDefinition.single("code", FHIRDefinedType.CODE)),
        cardinality,
        FHIRDefinedType.QUANTITY);
  }

  private static final ElementDefinition LITERAL_DEFINITION = createDefinition("", 1);

  /**
   * Constructs a new QuantityCollection.
   *
   * @param columnRepresentation The column representation to use
   * @param type The FHIRPath type
   * @param fhirType The FHIR type
   * @param definition The FHIR definition
   */
  public QuantityCollection(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final Optional<FhirPathType> type,
      @Nonnull final Optional<FHIRDefinedType> fhirType,
      @Nonnull final Optional<? extends NodeDefinition> definition) {
    super(columnRepresentation, type, fhirType, definition);
  }

  /**
   * Returns a new instance with the specified columnCtx and definition.
   *
   * @param columnRepresentation The columnCtx to use
   * @param definition The definition to use
   * @return A new instance of {@link QuantityCollection}
   */
  @Nonnull
  public static QuantityCollection build(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final Optional<? extends NodeDefinition> definition) {
    return new QuantityCollection(
        columnRepresentation,
        Optional.of(FhirPathType.QUANTITY),
        Optional.of(FHIRDefinedType.QUANTITY),
        definition);
  }

  /**
   * Returns a new instance with the specified columnCtx and unknown definition.
   *
   * @param columnRepresentation The columnCtx to use
   * @return A new instance of {@link QuantityCollection}
   */
  @Nonnull
  public static QuantityCollection build(@Nonnull final ColumnRepresentation columnRepresentation) {
    return build(columnRepresentation, Optional.of(LITERAL_DEFINITION));
  }

  /**
   * Returns a new instance, parsed from a FHIRPath literal representing a calendar duration.
   *
   * <p>A literal whose value has more integer or fractional digits than System.Decimal holds is an
   * error, as a decimal literal is, rather than a quantity with no value or a rounded one.
   *
   * @param quantityLiteral the FHIRPath representation of the literal
   * @return A new instance of {@link QuantityCollection}
   * @throws InvalidUserInputError if the value has more integer or fractional digits than
   *     System.Decimal holds
   * @see <a href="https://hl7.org/fhirpath/#time-valued-quantities">Time-valued quantities</a>
   */
  @Nonnull
  public static QuantityCollection fromLiteral(@Nonnull final String quantityLiteral) {
    final FhirPathQuantity quantity = FhirPathQuantity.parse(quantityLiteral);
    DecimalCollection.requireFitsSystemDecimal(quantity.getValue(), "Quantity", quantityLiteral);
    return QuantityCollection.build(
        new DefaultRepresentation(QuantityEncoding.encodeLiteral(quantity)),
        Optional.of(LITERAL_DEFINITION));
  }

  /**
   * Returns a new instance, created from a numeric column representation (such as INTEGER or
   * DECIMAL). This is used to support implicit conversions from numeric to quantity.
   *
   * @param columnRepresentation the numeric column representation
   * @return A new instance of {@link QuantityCollection}
   */
  @Nonnull
  public static QuantityCollection fromNumeric(
      @Nonnull final ColumnRepresentation columnRepresentation) {
    // build the Quantity collection from a numeric (Decimal or Integer) representation
    // by using UCUM '1' unit.
    return QuantityCollection.build(
        columnRepresentation.transform(QuantityEncoding::encodeNumeric), Optional.empty());
  }

  /**
   * Returns whether the values of a collection are quantities in the stored shape, as traversal
   * reached them from the data. A collection the engine builds, such as a literal or the result of
   * a conversion, has no definition or only the synthetic one, and holds System quantities, in the
   * fixed shape {@link QuantityEncoding#dataType()}. They never carry extensions.
   *
   * <p>The definition is not required to be a FHIR definition, because the data of a resource
   * described by a definition of another origin is stored just the same.
   *
   * @param collection the collection
   * @return true where the values are stored quantities, of any of the quantity types
   */
  public static boolean holdsStoredQuantities(@Nonnull final Collection collection) {
    return collection.getFhirType().filter(QUANTITY_TYPES::contains).isPresent()
        && collection
            .getDefinition()
            .filter(definition -> definition != LITERAL_DEFINITION)
            .isPresent();
  }

  /**
   * Returns whether the values of this collection are quantities in the stored shape.
   *
   * @return true where the values are stored quantities
   * @see #holdsStoredQuantities(Collection)
   */
  public boolean isStored() {
    return holdsStoredQuantities(this);
  }

  /**
   * Traverses to an element of each quantity. The elements of a stored quantity are stored values,
   * such as a stored decimal; those of a System quantity are System values, so its value is a
   * computed decimal (decision 147).
   *
   * @param childDef the child element definition
   * @return a new {@link Collection} representing the child element
   */
  @Override
  @Nonnull
  public Collection traverseElement(@Nonnull final ElementDefinition childDef) {
    if (isStored()) {
      return super.traverseElement(childDef);
    }
    return Collection.build(
        getColumn().traverse(childDef.getElementName()), childDef.getFhirType().orElseThrow());
  }

  /**
   * Projects a Coding structure from the coded unit of a single quantity value.
   *
   * <p>The unit name is carried across as the display, as it is the human-readable rendering of the
   * unit in the same way that a display is the human-readable rendering of a code. The original
   * code is used rather than the canonicalised one, as a ConceptMap is authored against the codes
   * that appear within the data.
   *
   * <p>The result is cast to the canonical Coding schema, as the terminology UDFs decode the
   * structure using positional indices into that schema.
   *
   * @param quantity The column containing a single quantity value, stored or System
   * @return A column containing a Coding structure
   */
  @Nonnull
  private static Column toCoding(@Nonnull final Column quantity) {
    return struct(
            lit(null).cast(DataTypes.StringType).as(CodingSchema.ID_FIELD),
            ColumnFunctions.resolveStringOrNull(quantity, QuantityEncoding.SYSTEM_COLUMN)
                .as(CodingSchema.SYSTEM_FIELD),
            lit(null).cast(DataTypes.StringType).as(CodingSchema.VERSION_FIELD),
            ColumnFunctions.resolveStringOrNull(quantity, QuantityEncoding.CODE_COLUMN)
                .as(CodingSchema.CODE_FIELD),
            ColumnFunctions.resolveStringOrNull(quantity, QuantityEncoding.UNIT_COLUMN)
                .as(CodingSchema.DISPLAY_FIELD),
            lit(null).cast(DataTypes.BooleanType).as(CodingSchema.USER_SELECTED_FIELD))
        .cast(CodingSchema.DATA_TYPE);
  }

  /**
   * A quantity identifies a concept through its coded unit, so it can be used as the input to the
   * terminology functions that operate upon concepts. Each quantity carries a single concept, and
   * so the result is a set of independent concepts rather than a union.
   *
   * <p>Quantities that carry a free-text unit without a system and code yield a Coding that the
   * terminology functions treat as invalid; it yields {@code false} from the boolean functions and
   * no output from {@code translate}.
   *
   * @return A {@link TerminologyConcepts} representation of this collection
   */
  @Nonnull
  @Override
  public Optional<TerminologyConcepts> toConcepts() {
    // The Coding is read from each quantity as it is held, so that a stored quantity that has no
    // System form, such as a bound, still gives the Coding of its unit.
    final ColumnRepresentation codings = getColumn().transform(QuantityCollection::toCoding);
    return Optional.of(TerminologyConcepts.set(codings, CodingCollection.build(codings)));
  }

  /**
   * Converts this quantity to a string collection using element-wise transformation.
   *
   * @return StringCollection representation of this quantity collection
   */
  @Nonnull
  public StringCollection asStringCollection() {
    // A stored quantity is formatted from its stored text (see QuantityEncoding#asText).
    return map(
        r ->
            r.transform(QuantityEncoding::asText).transformWithUdf(QuantityToLiteral.FUNCTION_NAME),
        StringCollection::build);
  }

  @Nonnull
  @Override
  public StringCollection asStringPath() {
    return asSingular()
        .map(
            r -> r.transform(QuantityEncoding::asText).callUdf(QuantityToLiteral.FUNCTION_NAME),
            StringCollection::build);
  }

  /**
   * {@inheritDoc}
   *
   * <p>A stored quantity whose value has no System.Decimal, an invalid one or one the engine's
   * System.Decimal cannot hold, is invalid (FR-015.3). A quantity with a comparator, which records
   * a bound rather than a value, is not.
   */
  @Override
  @Nonnull
  public Column validOrNull(@Nonnull final Column value) {
    return isStored()
        ? SqlFunctions.let(value, q -> functions.when(QuantityEncoding.hasDecodableValue(q), q))
        : value;
  }

  /**
   * {@inheritDoc}
   *
   * <p>A System quantity is given to a caller as its content only, {@code {value, unit, code,
   * system}}, without its canonical annotations (decision 150). A stored quantity is given in the
   * fitted shape it is stored in.
   */
  @Nonnull
  @Override
  public ColumnRepresentation getOutputColumn() {
    return isStored() ? getColumn() : getColumn().transform(QuantityEncoding::content);
  }

  @Override
  public @Nonnull Function<Numeric, Collection> getMathOperation(
      @Nonnull final Numeric.MathOperation operation) {
    throw new UnsupportedFhirPathFeatureError("Quantity math operations are not supported yet");
  }

  @Override
  public @Nonnull Collection negate() {
    throw new UnsupportedFhirPathFeatureError("Quantity math operations are not supported yet");
  }

  /**
   * The values of a quantity collection are stored FHIR structures where it has a FHIR definition,
   * and the structure the engine builds otherwise.
   *
   * @return true where the values are stored quantities
   */
  @Override
  public boolean holdsStoredStructures() {
    return isStored();
  }

  @Override
  @Nonnull
  public ColumnComparator getComparator() {
    // The comparator reads a quantity's canonical form, stored or System, from its annotation or
    // else computes it from its System.Decimal value (decision 153).
    return QuantityComparator.getInstance();
  }

  /**
   * Converts this quantity to the specified unit.
   *
   * @param targetUnit The target unit as a Collection (should be a StringCollection)
   * @return QuantityCollection with matching unit, or EmptyCollection if the conversion is not
   *     possible.
   */
  @Nonnull
  public Collection toUnit(@Nonnull final Collection targetUnit) {
    final Column unitColumn =
        targetUnit.withoutPrimitiveMetadata().getColumn().singular().getValue();
    // The quantity is converted from its System.Decimal value (decision 153): a stored one reaches
    // here already converted to a System quantity (toEngineForm), and the conversion reads the
    // text of its decimal (QuantityEncoding.asSystemText). The result is a System quantity.
    return build(getColumn().transform(q -> QuantityValue.of(q).toUnit(unitColumn)));
  }

  /**
   * Checks if this quantity can be converted to the specified unit. Follows the same rules as
   * FHIRPath convertibleToXXX functions, returning a BooleanCollection true/false value for
   * non-empty input collections or an empty boolean collection if the input is empty.
   *
   * @param targetUnit The target unit as a Collection (should be a StringCollection)
   * @return BooleanCollection indicating if conversion is possible
   */
  @Nonnull
  public Collection convertibleToUnit(@Nonnull final Collection targetUnit) {
    final Column unitColumn =
        targetUnit.withoutPrimitiveMetadata().getColumn().singular().getValue();
    final Column result = QuantityValue.of(getColumn()).convertibleToUnit(unitColumn);
    return BooleanCollection.build(new DefaultRepresentation(result));
  }
}
