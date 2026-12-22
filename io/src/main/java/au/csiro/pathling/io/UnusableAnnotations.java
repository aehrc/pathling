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
package au.csiro.pathling.io;

import static au.csiro.pathling.utilities.SparkTypes.fieldOf;

import au.csiro.pathling.schema.LayoutEntry;
import au.csiro.pathling.schema.LayoutFields;
import au.csiro.pathling.schema.annotation.AnnotationKind;
import au.csiro.pathling.schema.annotation.AnnotationRegistry;
import jakarta.annotation.Nonnull;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/**
 * Tells the annotations of a container that can be used from the fields that only have the name of
 * one. The Parquet on FHIR specification recognises an annotation by the name and the type of its
 * field and by the element it annotates, so a field with an annotation's name and another type, or
 * a group without one of the annotation's fields, is not that annotation, and its values must not
 * be read. The fields of a group are taken in any order, and any others in it are ignored.
 *
 * <p>The two canonical annotations of a quantity are used only together. The canonical unit is the
 * producer's choice, so a code from one producer beside a value computed by another could be wrong.
 */
final class UnusableAnnotations {

  /** The annotations that are used only together. */
  @Nonnull
  private static final List<String> CANONICAL_PAIR =
      List.of(
          LayoutFields.CANONICAL_CODE_ANNOTATION, LayoutFields.CANONICAL_VALUE_EXACT_ANNOTATION);

  private UnusableAnnotations() {}

  /**
   * Returns the names of the fields of a container that are named as an annotation the container
   * may carry, and that cannot be used as it. A name that is not an annotation there is not one of
   * them, whatever it is.
   *
   * @param registry the kinds of annotation, which give the type of each
   * @param entries the entries of the container, those of its annotations among them
   * @param container the structure the data has at the container
   * @return the names, in the order of the entries
   */
  @Nonnull
  static Set<String> of(
      @Nonnull final AnnotationRegistry registry,
      @Nonnull final List<LayoutEntry> entries,
      @Nonnull final StructType container) {
    final Set<String> usable = new LinkedHashSet<>();
    final Set<String> unusable = new LinkedHashSet<>();
    for (final LayoutEntry entry : entries) {
      final String name = entry.getName();
      final Optional<AnnotationKind> kind = registry.kindFor(entry);
      final Optional<StructField> field = fieldOf(container, name);
      if (kind.isPresent() && field.isPresent()) {
        final DataType stored = kind.get().getStoredType(name);
        (isOfType(stored, field.get().dataType()) ? usable : unusable).add(name);
      }
    }
    final List<String> canonical = CANONICAL_PAIR.stream().filter(usable::contains).toList();
    if (canonical.size() < CANONICAL_PAIR.size()) {
      unusable.addAll(canonical);
    }
    return unusable;
  }

  /** Returns whether a type is that of an annotation, or a group with at least its fields. */
  private static boolean isOfType(@Nonnull final DataType stored, @Nonnull final DataType given) {
    if (stored instanceof final StructType storedFields
        && given instanceof final StructType givenFields) {
      return Stream.of(storedFields.fields())
          .allMatch(
              field ->
                  fieldOf(givenFields, field.name())
                      .filter(found -> Projection.sameExactly(field.dataType(), found.dataType()))
                      .isPresent());
    }
    return Projection.sameExactly(stored, given);
  }
}
