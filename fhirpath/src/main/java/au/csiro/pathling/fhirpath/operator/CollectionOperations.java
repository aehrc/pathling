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

package au.csiro.pathling.fhirpath.operator;

import au.csiro.pathling.fhirpath.collection.BooleanCollection;
import au.csiro.pathling.fhirpath.collection.Collection;
import au.csiro.pathling.fhirpath.collection.EmptyCollection;
import au.csiro.pathling.fhirpath.column.ColumnRepresentation;
import au.csiro.pathling.fhirpath.column.DefaultRepresentation;
import jakarta.annotation.Nonnull;
import java.util.List;
import java.util.Optional;
import java.util.function.BinaryOperator;
import lombok.experimental.UtilityClass;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * Provides the functionality of the collection operators within FHIRPath.
 *
 * @author John Grimes
 * @author Piotr Szul
 * @see <a href="https://build.fhir.org/ig/HL7/FHIRPath/#collections-1">FHIRPath specification -
 *     Collections</a>
 */
@UtilityClass
public class CollectionOperations {

  /**
   * If the left operand is a collection with a single item, this operator returns {@code true} if
   * the item is in the right operand using equality semantics. If the left-hand side of the
   * operator is empty, the result is empty, if the right-hand side is empty, the result is {@code
   * false}. If the left operand has multiple items, an exception is thrown.
   *
   * @param element The element to check for membership
   * @param collection The collection to check membership within
   * @return A {@link BooleanCollection} representing the result of the operation
   * @see <a href="https://build.fhir.org/ig/HL7/FHIRPath/#in-membership">FHIRPath specification -
   *     in (membership)</a>
   */
  @FhirPathOperator(name = "in")
  @Nonnull
  public static Collection in(
      @Nonnull final Collection element, @Nonnull final Collection collection) {
    return executeContains(collection, element);
  }

  /**
   * If the right operand is a collection with a single item, this operator returns {@code true} if
   * the item is in the left operand using equality semantics. If the right-hand side of the
   * operator is empty, the result is empty, if the left-hand side is empty, the result is
   * {@code @code false}. This is the converse operation of {@link #in(Collection, Collection)}.
   *
   * @param collection The collection to check membership within
   * @param element The element to check for membership
   * @return A {@link BooleanCollection} representing the result of the operation
   * @see <a href="https://build.fhir.org/ig/HL7/FHIRPath/#contains-containership">FHIRPath
   *     specification - contains (containership)</a>
   */
  @FhirPathOperator(name = "contains")
  @Nonnull
  public static Collection contains(
      @Nonnull final Collection collection, @Nonnull final Collection element) {
    return executeContains(collection, element);
  }

  @Nonnull
  private static Collection executeContains(
      @Nonnull final Collection originalCollection, @Nonnull final Collection element) {
    // Check if either operand is an EmptyCollection and handle accordingly.
    final Optional<Collection> returnValue = checkForEmptyOperands(element, originalCollection);
    if (returnValue.isPresent()) {
      return returnValue.get();
    }

    // Unify the collection and the element: the element is promoted to the type of the collection
    // where it can be, and otherwise the collection to the type of the element, and their SQL
    // shapes are then unified (FR-056).
    final List<Collection> unified = CombiningLogic.unify(List.of(originalCollection, element));
    final Collection collection = unified.get(0);
    final Collection typeAdjustedElement = unified.get(1);

    // The element must be a singular value for the contains operation. An invalid element has no
    // System value, so it is empty, and so is the result (FR-015.3).
    final ColumnRepresentation singular =
        typeAdjustedElement.getColumn().singular().transform(typeAdjustedElement::validOrNull);

    if (!collection.isComparableTo(typeAdjustedElement)) {

      // non-comparable so false or null
      // but also should enforce singularity of the element
      // the contains(singular, ...) call below is in the mutually exclusive comparable branch.
      final Column columnResult =
          functions.when(
              singular.count().getValue().geq(1),
              // required to enforce singularity check
              functions
                  .when(collection.getColumn().isEmpty().getValue(), functions.lit(null))
                  .otherwise(functions.lit(false)));
      return BooleanCollection.build(new DefaultRepresentation(columnResult));
    }

    // Use the collection's equality comparator to check if the singular value is contained within
    // the collection.
    final BinaryOperator<Column> comparator =
        (left, right) -> collection.getComparator().equalsTo(left, right);

    // Return a BooleanCollection containing the result.
    final ColumnRepresentation column = collection.getColumn().contains(singular, comparator);
    return BooleanCollection.build(column);
  }

  @Nonnull
  private static Optional<Collection> checkForEmptyOperands(
      final @Nonnull Collection element, final @Nonnull Collection collection) {
    if (element instanceof EmptyCollection) {
      return Optional.of(EmptyCollection.getInstance());
    } else if (collection instanceof EmptyCollection) {
      return Optional.of(BooleanCollection.fromValue(false));
    }
    return Optional.empty();
  }
}
