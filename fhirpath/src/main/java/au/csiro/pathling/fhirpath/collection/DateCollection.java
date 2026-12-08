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

import au.csiro.pathling.annotations.UsedByReflection;
import au.csiro.pathling.definition.NodeDefinition;
import au.csiro.pathling.fhirpath.FhirPathDateTime;
import au.csiro.pathling.fhirpath.FhirPathType;
import au.csiro.pathling.fhirpath.Materializable;
import au.csiro.pathling.fhirpath.StringCoercible;
import au.csiro.pathling.fhirpath.column.ColumnRepresentation;
import au.csiro.pathling.fhirpath.column.DefaultRepresentation;
import au.csiro.pathling.fhirpath.column.SystemDateTime;
import jakarta.annotation.Nonnull;
import java.text.ParseException;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Column;
import org.hl7.fhir.r4.model.DateType;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;

/**
 * Represents a collection of Date-typed elements, each held as a structure of its text and the
 * range annotations available without computing (see {@link SystemDateTime}).
 *
 * @author John Grimes
 */
@Slf4j
public class DateCollection extends Collection
    implements StringCoercible, Materializable, DateTimeComparable {

  /**
   * Creates a new DateCollection.
   *
   * @param columnRepresentation the column representation for this collection
   * @param type the FhirPath type
   * @param fhirType the FHIR type
   * @param definition the node definition
   */
  protected DateCollection(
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
   * @return A new instance of {@link DateCollection}
   */
  @Nonnull
  public static DateCollection build(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final Optional<NodeDefinition> definition) {
    return new DateCollection(
        columnRepresentation,
        Optional.of(FhirPathType.DATE),
        Optional.of(FHIRDefinedType.DATE),
        definition);
  }

  @Nonnull
  private static DateCollection build(@Nonnull final ColumnRepresentation columnRepresentation) {
    return DateCollection.build(columnRepresentation, Optional.empty());
  }

  /**
   * Returns a new instance based upon a {@link DateType}.
   *
   * @param value The value to use
   * @return A new instance of {@link DateCollection}
   */
  @UsedByReflection
  @Nonnull
  public static DateCollection fromValue(@Nonnull final DateType value) {
    return DateCollection.build(
        new DefaultRepresentation(SystemDateTime.fromValue(value.getValueAsString())));
  }

  /**
   * Returns a new instance, parsed from a FHIRPath literal.
   *
   * @param dateLiteral The FHIRPath representation of the literal
   * @return A new instance of {@link DateCollection}
   * @throws ParseException if the literal is malformed
   */
  @Nonnull
  public static DateCollection fromLiteral(@Nonnull final String dateLiteral)
      throws ParseException {
    final String dateString = dateLiteral.replaceFirst("^@", "");
    if (!FhirPathDateTime.isDateValue(dateString)) {
      throw new ParseException("Invalid dateTime literal: " + dateLiteral, 0);
    }
    return DateCollection.build(new DefaultRepresentation(SystemDateTime.fromLiteral(dateString)));
  }

  /**
   * {@inheritDoc}
   *
   * <p>A date's System value keeps the range annotations it carries.
   */
  @Override
  @Nonnull
  protected Column systemValueOf(@Nonnull final Column primitive) {
    return SystemDateTime.withoutMetadata(primitive);
  }

  @Nonnull
  @Override
  public StringCollection asStringPath() {
    return StringCollection.build(asSingular().getOutputColumn());
  }

  /**
   * Returns the text of each valid value, which is what a System date is given to a caller as.
   *
   * @return the text of each valid value
   */
  @Nonnull
  @Override
  public ColumnRepresentation getOutputColumn() {
    // A date held with its id and extensions is given as its System value, without the elements
    // that have no value. An invalid date has no System value, so it gives nothing (FR-017a).
    return withoutPrimitiveMetadata()
        .getColumn()
        .transform(date -> SystemDateTime.text(validOrNull(date)))
        .removeNulls();
  }

  @Override
  @Nonnull
  public Column validOrNull(@Nonnull final Column value) {
    return SystemDateTime.valid(value);
  }

  @Nonnull
  @Override
  public Column toExternalValue() {
    return getOutputColumn().getValue();
  }

  @Override
  public boolean convertibleTo(@Nonnull final Collection other) {
    return other
        .getType()
        .filter(FhirPathType.DATETIME::equals)
        .map(t -> true)
        .orElseGet(() -> super.convertibleTo(other));
  }

  @Override
  @Nonnull
  public Collection castAs(@Nonnull final Collection other) {
    return other
        .getType()
        .filter(FhirPathType.DATETIME::equals)
        .map(
            t -> {
              final Optional<NodeDefinition> definition =
                  getDefinition().map(d -> (NodeDefinition) d);
              return (Collection) DateTimeCollection.build(getColumn(), definition);
            })
        .orElseGet(() -> super.castAs(other));
  }
}
