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

package au.csiro.pathling.schema.annotation;

import jakarta.annotation.Nonnull;
import java.util.List;
import java.util.function.Function;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructType;

/**
 * A kind of annotation: the function from the stored value of the element it annotates to the
 * annotation's value, defined once for the engine and for ingest alike (decision 135).
 *
 * <p>A kind is carried in one or more fields, whose names and positions {@link
 * au.csiro.pathling.schema.LayoutFields} fixes, and is governed by one switch whichever field it is
 * carried in, and each field has the type it is stored at. Ingest computes it and stores it. The
 * engine reads the stored annotation where the schema carries it and computes it otherwise. Every
 * choice between the stored annotation and the computed one is made by {@link #apply}, and which of
 * the two it takes is decided by the {@link AnnotationResolver} it is given: the annotation step's,
 * which knows the schema, or the engine's, which learns it as Spark analyses the plan.
 *
 * <p>The set of kinds is closed. This class is public so that the modules that apply kinds can
 * reach it, not as an extension point.
 */
public abstract class AnnotationKind {

  @Nonnull private final AnnotationSwitch annotationSwitch;

  @Nonnull private final StructType fields;

  /**
   * Creates a kind.
   *
   * @param annotationSwitch the switch that governs whether the kind is stored
   * @param fields the fields the kind is carried in, in their stored order, each at the type it is
   *     stored at
   */
  protected AnnotationKind(
      @Nonnull final AnnotationSwitch annotationSwitch, @Nonnull final StructType fields) {
    this.annotationSwitch = annotationSwitch;
    this.fields = fields;
  }

  /**
   * Returns the switch that governs whether this kind is stored.
   *
   * @return the switch
   */
  @Nonnull
  public AnnotationSwitch getSwitch() {
    return annotationSwitch;
  }

  /**
   * Returns the names of the fields this kind is carried in.
   *
   * @return the field names, in their stored order
   */
  @Nonnull
  public List<String> getFields() {
    return List.of(fields.fieldNames());
  }

  /**
   * Returns the type a field of this kind is stored at, which a stored schema must give it
   * (FR-007).
   *
   * @param field the field, one of {@link #getFields()}
   * @return the stored type
   * @throws IllegalArgumentException if the field is not one of this kind's
   */
  @Nonnull
  public DataType getStoredType(@Nonnull final String field) {
    return fields.apply(requireField(field)).dataType();
  }

  /**
   * Returns the types a stored schema may give a field of this kind (FR-007): the type it is stored
   * at, and any type an earlier build stored it at that {@link #read} still widens to it.
   *
   * <p>By default only the stored type is accepted.
   *
   * @param field the field, one of {@link #getFields()}
   * @return the accepted types, the stored type first
   * @throws IllegalArgumentException if the field is not one of this kind's
   */
  @Nonnull
  public List<DataType> getAcceptedStoredTypes(@Nonnull final String field) {
    return List.of(getStoredType(field));
  }

  /**
   * Computes one annotation of this kind from one stored value of the element it annotates.
   *
   * <p>Every kind is a function of the value alone. A kind derived from a primitive's extensions
   * would also take its metadata group, and, where the primitive repeats, take positions from it.
   *
   * <p>Each annotation is its own computation, so that it can be read without the others. Where
   * several annotations of a kind share a computation of the value, such as a parse, the kind
   * memoises it, so that computing each of them computes the value once (decision 145).
   *
   * @param field the annotation to compute, one of {@link #getFields()}
   * @param value the stored value: a primitive's value, or a complex element's structure
   * @return the annotation, null where the value is null
   * @throws IllegalArgumentException if the field is not one of this kind's
   */
  @Nonnull
  public abstract Column compute(@Nonnull String field, @Nonnull Column value);

  /**
   * Computes one annotation of this kind from a complex value, reading the value's fields through a
   * function the caller gives, which resolves each by name and gives a typed null where the value
   * does not carry it. This lets a caller that knows the value's schema pass a kind only the fields
   * it reads, where the value's structure may lack some of them.
   *
   * <p>By default the fields are not read separately, and the annotation is computed from the value
   * as {@link #compute(String, Column)} computes it.
   *
   * @param field the annotation to compute, one of {@link #getFields()}
   * @param value the stored value
   * @param fieldOf reads a field of the value by name
   * @return the annotation, null where the value is null
   */
  @Nonnull
  public Column compute(
      @Nonnull final String field,
      @Nonnull final Column value,
      @Nonnull final Function<String, Column> fieldOf) {
    return compute(field, value);
  }

  /**
   * Checks that a field is one of this kind's.
   *
   * @param field the name of the field
   * @return the name
   * @throws IllegalArgumentException if the field is not one of this kind's
   */
  @Nonnull
  protected String requireField(@Nonnull final String field) {
    if (!getFields().contains(field)) {
      throw new IllegalArgumentException("Not an annotation of " + this + ": " + field);
    }
    return field;
  }

  /**
   * Applies this kind for one of its fields to one value: the stored annotation where the schema
   * carries it, and the computed one otherwise.
   *
   * <p>The container is where the annotation is stored, which is not always where its value is. A
   * primitive's annotation is a field of its metadata group, so the container is the group and the
   * value is the primitive beside it. A complex element's annotation is a field of its own
   * structure, so the container and the value are that structure.
   *
   * <p>Where the element repeats, the caller pairs the values with the containers by position,
   * either applying the kind at each position or resolving the field over all the containers at
   * once, so that a read of the containers can prune to it.
   *
   * <p>The annotation is computed as {@link #compute(String, Column, Function)} computes it, and is
   * not {@linkplain #read read}: the engine reads what this returns, and the annotation step stores
   * it as it is.
   *
   * @param field the field of this kind to apply
   * @param value the stored value of the element
   * @param fieldOf reads a field of a complex value by name, null where the value does not carry it
   * @param container the structure that carries the annotation
   * @param resolver resolves the field to the stored one or to the computed one
   * @return the annotation
   */
  @Nonnull
  public Column apply(
      @Nonnull final String field,
      @Nonnull final Column value,
      @Nonnull final Function<String, Column> fieldOf,
      @Nonnull final Column container,
      @Nonnull final AnnotationResolver resolver) {
    return resolver.resolve(container, field, compute(field, value, fieldOf));
  }

  /**
   * Applies this kind for one of its fields to one value, as {@link #apply(String, Column,
   * Function, Column, AnnotationResolver)} does, with the annotation computed from the value alone,
   * as {@link #compute(String, Column)} computes it.
   *
   * @param field the field of this kind to apply
   * @param value the stored value of the element
   * @param container the structure that carries the annotation
   * @param resolver resolves the field to the stored one or to the computed one
   * @return the annotation
   */
  @Nonnull
  public Column apply(
      @Nonnull final String field,
      @Nonnull final Column value,
      @Nonnull final Column container,
      @Nonnull final AnnotationResolver resolver) {
    return resolver.resolve(container, field, compute(field, value));
  }

  /**
   * Takes an annotation, as applying the kind resolved it, as the engine reads it.
   *
   * <p>The stored schema check refuses a known annotation stored at a type its kind does not accept
   * (FR-007), so a stored annotation reaches the engine at its kind's type, as a computed one does,
   * or at a type an earlier build stored it at, which the kind widens here (R35). The engine
   * applies this wherever it resolves the annotation, for one value and for all the values of a
   * repeating element alike, so every reader of the kind sees the same type. The annotation step
   * does not apply it, so that what it keeps is stored as it was found.
   *
   * <p>By default the annotation is taken as it was resolved.
   *
   * @param resolved one resolved annotation of this kind, a field of it named by {@link
   *     #getFields()}
   * @return the annotation, as the engine reads it
   */
  @Nonnull
  public Column read(@Nonnull final Column resolved) {
    return resolved;
  }

  @Override
  @Nonnull
  public String toString() {
    return getClass().getSimpleName() + getFields();
  }
}
