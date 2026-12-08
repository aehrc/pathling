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
import au.csiro.pathling.fhirpath.FhirPathType;
import au.csiro.pathling.fhirpath.Materializable;
import au.csiro.pathling.fhirpath.StringCoercible;
import au.csiro.pathling.fhirpath.column.ColumnRepresentation;
import au.csiro.pathling.fhirpath.column.DefaultRepresentation;
import au.csiro.pathling.fhirpath.column.SystemDateTime;
import jakarta.annotation.Nonnull;
import java.text.ParseException;
import java.time.format.DateTimeParseException;
import java.util.Optional;
import org.apache.spark.sql.Column;
import org.hl7.fhir.r4.model.DateTimeType;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;
import org.hl7.fhir.r4.model.InstantType;

/**
 * Represents a collection of DateTime-typed elements, each held as a structure of its text and the
 * range annotations available without computing (see {@link SystemDateTime}).
 *
 * @author John Grimes
 */
public class DateTimeCollection extends Collection
    implements StringCoercible, Materializable, DateTimeComparable {

  /**
   * Creates a new DateTimeCollection.
   *
   * @param columnRepresentation the column representation for this collection
   * @param type the FhirPath type
   * @param fhirType the FHIR type
   * @param definition the node definition
   */
  protected DateTimeCollection(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final Optional<FhirPathType> type,
      @Nonnull final Optional<FHIRDefinedType> fhirType,
      @Nonnull final Optional<? extends NodeDefinition> definition) {
    super(columnRepresentation, type, fhirType, definition);
  }

  /**
   * Returns a new instance with the specified column representation and definition.
   *
   * @param columnRepresentation The column representation to use
   * @param definition The definition to use
   * @return A new instance of {@link DateTimeCollection}
   */
  @Nonnull
  public static DateTimeCollection build(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final Optional<NodeDefinition> definition) {
    return new DateTimeCollection(
        columnRepresentation,
        Optional.of(FhirPathType.DATETIME),
        Optional.of(FHIRDefinedType.DATETIME),
        definition);
  }

  /**
   * Returns a new instance with the specified column representation and no definition.
   *
   * @param columnRepresentation The column representation to use
   * @return A new instance of {@link DateTimeCollection}
   */
  @Nonnull
  public static DateTimeCollection build(@Nonnull final ColumnRepresentation columnRepresentation) {
    return DateTimeCollection.build(columnRepresentation, Optional.empty());
  }

  /**
   * Returns a new instance based upon a {@link DateTimeType}.
   *
   * @param value The value to use
   * @return A new instance of {@link DateTimeCollection}
   */
  @UsedByReflection
  @Nonnull
  public static DateTimeCollection fromValue(@Nonnull final DateTimeType value) {
    return DateTimeCollection.build(
        new DefaultRepresentation(SystemDateTime.fromValue(value.getValueAsString())));
  }

  /**
   * Returns a new instance based upon a {@link InstantType}. The instant is held as its text, as a
   * traversed instant is (decision 81), with its range.
   *
   * @param value The value to use
   * @return A new instance of {@link DateTimeCollection}
   */
  @UsedByReflection
  @Nonnull
  public static DateTimeCollection fromValue(@Nonnull final InstantType value) {
    final ColumnRepresentation column =
        new DefaultRepresentation(SystemDateTime.fromValue(value.getValueAsString()));
    return new DateTimeCollection(
        column,
        Optional.of(FhirPathType.DATETIME),
        Optional.of(FHIRDefinedType.INSTANT),
        Optional.empty());
  }

  /**
   * Returns a new instance, parsed from a FHIRPath literal. A literal of a date's precision ends in
   * {@code T}, as in {@code @2020-06T}, which distinguishes it from a Date but is not part of its
   * value, so it is held as the FHIR dateTime {@code 2020-06}.
   *
   * @param dateTimeLiteral The FHIRPath representation of the literal
   * @return A new instance of {@link DateTimeCollection}
   * @throws ParseException if the literal is malformed
   */
  @Nonnull
  public static DateTimeCollection fromLiteral(@Nonnull final String dateTimeLiteral)
      throws ParseException {
    final String dateTimeString = dateTimeLiteral.replaceFirst("^@", "").replaceFirst("T$", "");
    try {
      return DateTimeCollection.build(
          new DefaultRepresentation(SystemDateTime.fromLiteral(dateTimeString)));
    } catch (final DateTimeParseException e) {
      throw new ParseException("Invalid dateTime literal: " + dateTimeLiteral, 0);
    }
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

  /**
   * Returns the value as a string, its text. An instant needs no formatting, because it is held as
   * its text (decision 81), like every other date and time.
   *
   * @return the value as a string
   */
  @Nonnull
  @Override
  public StringCollection asStringPath() {
    return StringCollection.build(getOutputColumn());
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
}
