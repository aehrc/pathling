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

import static au.csiro.pathling.encoders.ColumnFunctions.resolveStringOrNull;
import static au.csiro.pathling.sql.SqlFunctions.bind;
import static au.csiro.pathling.sql.SqlFunctions.let;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.transform;
import static org.apache.spark.sql.functions.when;

import au.csiro.pathling.definition.ElementDefinition;
import au.csiro.pathling.definition.NodeDefinition;
import au.csiro.pathling.definition.defaults.DefaultCompositeDefinition;
import au.csiro.pathling.definition.defaults.DefaultPrimitiveDefinition;
import au.csiro.pathling.fhirpath.FhirPathType;
import au.csiro.pathling.fhirpath.StringCoercible;
import au.csiro.pathling.fhirpath.TerminologyConcepts;
import au.csiro.pathling.fhirpath.column.ColumnRepresentation;
import au.csiro.pathling.fhirpath.column.DefaultRepresentation;
import au.csiro.pathling.fhirpath.comparison.CodingEquality;
import au.csiro.pathling.fhirpath.comparison.ColumnEquality;
import au.csiro.pathling.fhirpath.encoding.CodingSchema;
import au.csiro.pathling.fhirpath.literal.CodingLiteral;
import au.csiro.pathling.sql.misc.CodingToLiteral;
import jakarta.annotation.Nonnull;
import java.util.List;
import java.util.Optional;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.types.DataTypes;
import org.hl7.fhir.r4.model.Coding;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;

/**
 * Represents a collection of Coding-typed elements.
 *
 * @author John Grimes
 */
public class CodingCollection extends Collection implements StringCoercible {

  /**
   * Creates a definition for a System.Coding element with the specified name and cardinality.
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
            DefaultPrimitiveDefinition.single("system", FHIRDefinedType.URI),
            DefaultPrimitiveDefinition.single("version", FHIRDefinedType.STRING),
            DefaultPrimitiveDefinition.single("code", FHIRDefinedType.CODE),
            DefaultPrimitiveDefinition.single("display", FHIRDefinedType.STRING)),
        cardinality,
        FHIRDefinedType.CODING);
  }

  private static final ElementDefinition LITERAL_DEFINITION = createDefinition("", 1);

  /**
   * Creates a new CodingCollection.
   *
   * @param columnRepresentation the column representation for this collection
   * @param type the FhirPath type
   * @param fhirType the FHIR type
   * @param definition the node definition
   */
  protected CodingCollection(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final Optional<FhirPathType> type,
      @Nonnull final Optional<FHIRDefinedType> fhirType,
      @Nonnull final Optional<? extends NodeDefinition> definition) {
    super(columnRepresentation, type, fhirType, definition);
  }

  /**
   * Returns a new instance with the specified column and definition.
   *
   * @param columnRepresentation The column to use
   * @param definition The definition to use
   * @return A new instance of {@link CodingCollection}
   */
  @Nonnull
  public static CodingCollection build(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final Optional<? extends NodeDefinition> definition) {
    return new CodingCollection(
        columnRepresentation,
        Optional.of(FhirPathType.CODING),
        Optional.of(FHIRDefinedType.CODING),
        definition);
  }

  /**
   * Returns a new instance with the specified column and no definition.
   *
   * @param columnRepresentation The column to use
   * @return A new instance of {@link CodingCollection}
   */
  @Nonnull
  public static CodingCollection build(@Nonnull final ColumnRepresentation columnRepresentation) {
    return build(columnRepresentation, Optional.of(LITERAL_DEFINITION));
  }

  /**
   * Returns a new instance, parsed from a FHIRPath literal.
   *
   * @param fhirPath The FHIRPath representation of the literal
   * @return A new instance of {@link CodingCollection}
   * @throws IllegalArgumentException if the literal is malformed
   */
  @Nonnull
  public static CodingCollection fromLiteral(@Nonnull final String fhirPath)
      throws IllegalArgumentException {
    final Coding coding = CodingLiteral.fromString(fhirPath);
    final Column column = buildColumn(coding);
    return CodingCollection.build(new DefaultRepresentation(column));
  }

  @Nonnull
  private static Column buildColumn(@Nonnull final Coding coding) {
    return struct(
        lit(coding.getSystem()).cast(DataTypes.StringType).as("system"),
        lit(coding.getVersion()).cast(DataTypes.StringType).as("version"),
        lit(coding.getCode()).cast(DataTypes.StringType).as("code"),
        lit(coding.getDisplay()).cast(DataTypes.StringType).as("display"));
  }

  /**
   * {@inheritDoc}
   *
   * <p>The values of this collection are in the stored shape where traversal reached them from the
   * data. A collection the engine builds, such as a literal, has no definition or only the
   * synthetic one, and holds System Codings, in the fixed shape {@link CodingSchema#DATA_TYPE}. The
   * definition is not required to be a FHIR definition, because data described by a definition of
   * another origin is stored just the same.
   */
  @Override
  public boolean holdsStoredStructures() {
    return getDefinition().filter(definition -> definition != LITERAL_DEFINITION).isPresent();
  }

  /**
   * {@inheritDoc}
   *
   * <p>A stored Coding is taken as a System.Coding: its system, version, code and display. Its id,
   * userSelected and extensions are dropped. One that has nothing else has no System value, so it
   * is kept as a null item where it repeats, as an invalid decimal is (see {@link
   * DecimalCollection#toEngineForm()}).
   */
  @Nonnull
  @Override
  public Collection toEngineForm() {
    // A Coding is read once for each field, so a singular one, which may be a long expression, is
    // bound once. In an array, each is already bound by the transformation.
    return holdsStoredStructures()
        ? build(
            getColumn()
                .vectorize(
                    codings -> transform(codings, CodingCollection::fromStored),
                    coding -> bind(coding, CodingCollection::fromStored)))
        : this;
  }

  /** Takes one stored Coding as a System.Coding, reading its fields by name. */
  @Nonnull
  private static Column fromStored(@Nonnull final Column stored) {
    return when(
        CodingSchema.hasSystemValue(stored),
        CodingSchema.toStruct(
            resolveStringOrNull(stored, CodingSchema.SYSTEM_FIELD),
            resolveStringOrNull(stored, CodingSchema.VERSION_FIELD),
            resolveStringOrNull(stored, CodingSchema.CODE_FIELD),
            resolveStringOrNull(stored, CodingSchema.DISPLAY_FIELD)));
  }

  /**
   * {@inheritDoc}
   *
   * <p>A stored Coding with none of the fields of a System.Coding, such as one with only an id, has
   * no System value.
   */
  @Nonnull
  @Override
  public Column validOrNull(@Nonnull final Column value) {
    return holdsStoredStructures()
        ? let(value, coding -> when(CodingSchema.hasSystemValue(coding), coding))
        : value;
  }

  @Override
  public boolean isComparableTo(@Nonnull final Collection path) {
    return path instanceof CodingCollection;
  }

  @Nonnull
  @Override
  public ColumnEquality getComparator() {
    return CodingEquality.getInstance();
  }

  @Override
  @Nonnull
  public Optional<TerminologyConcepts> toConcepts() {
    return Optional.of(TerminologyConcepts.set(getColumn()));
  }

  @Nonnull
  @Override
  public StringCollection asStringPath() {
    return asSingular()
        .map(c -> c.transformWithUdf(CodingToLiteral.FUNCTION_NAME), StringCollection::build);
  }
}
