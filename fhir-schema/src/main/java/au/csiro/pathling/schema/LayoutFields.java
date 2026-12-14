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

package au.csiro.pathling.schema;

import au.csiro.pathling.utilities.AnnotationNames;
import au.csiro.pathling.utilities.ExactDecimal;
import jakarta.annotation.Nonnull;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;

/**
 * The names of the fields the storage layout owns, and the rule that positions them.
 *
 * <p>These fields have no definition element to take a position from, so their positions are
 * declared here. Without a stated rule two implementations could both order by the definitions and
 * still produce structures that compare positionally wrong, which is the failure FR-057 exists to
 * prevent. The rule is:
 *
 * <ul>
 *   <li>{@code resourceType} is the first field of a resource.
 *   <li>The metadata group of a primitive sits immediately after the element it accompanies.
 *   <li>An annotation lives in the container its element already owns (decision 135, part 4). A
 *       primitive's annotations are the last fields of its metadata group, after {@code id} and
 *       {@code extension}, and a complex element's are the last fields of its own structure, after
 *       its elements. Where a type carries more than one, the two bounds of a date range, their
 *       order is fixed here too.
 * </ul>
 *
 * <p>Whether an annotation is actually written is decided elsewhere: annotations are optional by
 * definition and individually disableable, so this class says where one goes rather than whether
 * there is one.
 */
public final class LayoutFields {

  /** The field naming the type of the resource, which every conformant file carries. */
  @Nonnull public static final String RESOURCE_TYPE = "resourceType";

  /** The prefix of the name of a layout column, which its version follows. */
  @Nonnull public static final String LAYOUT_COLUMN_PREFIX = "__pof_v";

  /**
   * The layout column of the version of the layout this release writes and reads, {@code __pof_v1}:
   * a nullable boolean at the root of every resource table, whose every value is null (ADR-0006,
   * FR-065). It is not an annotation, although its name begins as one does.
   */
  @Nonnull
  public static final StructField LAYOUT_COLUMN =
      new StructField(LAYOUT_COLUMN_PREFIX + "1", DataTypes.BooleanType, true, Metadata.empty());

  /**
   * The name of a layout column of any version, {@code __pof_v<n>}, where {@code <n>} is a positive
   * integer (FR-066).
   */
  @Nonnull
  private static final Pattern LAYOUT_COLUMN_NAME =
      Pattern.compile(LAYOUT_COLUMN_PREFIX + "[1-9][0-9]*");

  /** The element carrying the resources a resource contains, which this layout does not store. */
  @Nonnull public static final String CONTAINED = "contained";

  /** The prefix that marks the metadata group beside a primitive. */
  @Nonnull public static final String METADATA_GROUP_PREFIX = "_";

  /** The prefix that marks an annotation. */
  @Nonnull public static final String ANNOTATION_PREFIX = AnnotationNames.PREFIX;

  /** The field carrying the id of a primitive, within its metadata group. */
  @Nonnull public static final String METADATA_GROUP_ID = "id";

  /** The field carrying the extensions of a primitive, within its metadata group. */
  @Nonnull public static final String METADATA_GROUP_EXTENSION = "extension";

  /** The fields of a metadata group, in the order they appear. */
  @Nonnull
  public static final List<String> METADATA_GROUP_FIELDS =
      List.of(METADATA_GROUP_ID, METADATA_GROUP_EXTENSION);

  /** The annotation carrying the numeric value of a decimal. */
  @Nonnull public static final String NUMERIC_ANNOTATION = ANNOTATION_PREFIX + "numeric";

  /** The annotation carrying the lower bound implied by a stated precision. */
  @Nonnull public static final String START_ANNOTATION = ANNOTATION_PREFIX + "start";

  /** The annotation carrying the upper bound implied by a stated precision. */
  @Nonnull public static final String END_ANNOTATION = ANNOTATION_PREFIX + "end";

  /**
   * The annotation carrying the code of the canonical units of a quantity: the UCUM base units it
   * is canonicalised to (decision 149).
   */
  @Nonnull
  public static final String CANONICAL_CODE_ANNOTATION = ANNOTATION_PREFIX + "canonical_code";

  /**
   * The annotation carrying the value of a quantity in its canonical units, at a precision that
   * preserves magnitude: a flexible decimal whose scale is never negative (decision 149).
   *
   * <p>The two canonical annotations are the only ones a quantity carries. The specification's
   * {@code __canonical} types its value as a fixed-point decimal whose absolute precision is
   * constant regardless of magnitude, so quantities differing by orders of magnitude compare equal
   * and no engine can compare on it. Annotations are optional, so it is not offered (decision 137).
   */
  @Nonnull
  public static final String CANONICAL_VALUE_EXACT_ANNOTATION =
      ANNOTATION_PREFIX + "canonical_value_exact";

  /**
   * The types of the annotations that are structures, whose fields are in the order of their type,
   * because a reader may take them by position. A new annotation that is a structure must be
   * registered here, or a merge orders its fields by name.
   */
  @Nonnull
  private static final Map<String, StructType> STRUCTURED_ANNOTATIONS =
      Map.of(CANONICAL_VALUE_EXACT_ANNOTATION, ExactDecimal.TYPE);

  /** The types whose stated precision implies a range, and which therefore carry range bounds. */
  @Nonnull private static final Set<String> RANGE_ANNOTATED = Set.of("date", "dateTime", "instant");

  /**
   * The types that carry a canonical annotation. It is the quantity family rather than the {@code
   * Quantity} type alone, matching the rule the previous implementation applied through
   * assignability from the quantity class.
   */
  @Nonnull
  private static final Set<String> CANONICAL_ANNOTATED =
      Set.of("Quantity", "SimpleQuantity", "MoneyQuantity", "Age", "Count", "Distance", "Duration");

  private LayoutFields() {}

  /**
   * Returns whether a field is a layout column, of any version: a field named {@code __pof_v<n>},
   * where {@code <n>} is a positive integer, of boolean type. A field of that name and another type
   * is not one (FR-066). Only a field at the root of a table can be a layout column, which the
   * caller ensures.
   *
   * @param field the field
   * @return true where the field is a layout column
   */
  public static boolean isLayoutColumn(@Nonnull final StructField field) {
    return isLayoutColumnName(field.name()) && DataTypes.BooleanType.equals(field.dataType());
  }

  /**
   * Returns whether a name is the name of a layout column of any version, {@code __pof_v<n>}, where
   * {@code <n>} is a positive integer, whatever the type of the field it names.
   *
   * @param name the name
   * @return true where the name is that of a layout column
   */
  public static boolean isLayoutColumnName(@Nonnull final String name) {
    return LAYOUT_COLUMN_NAME.matcher(name).matches();
  }

  /**
   * Returns whether a schema has a layout column, of any version, at its root.
   *
   * @param schema the schema of a resource table
   * @return true where the schema has a layout column
   */
  public static boolean hasLayoutColumn(@Nonnull final StructType schema) {
    return Arrays.stream(schema.fields()).anyMatch(LayoutFields::isLayoutColumn);
  }

  /**
   * Returns the name of the metadata group that accompanies an element.
   *
   * @param elementName the name of the element the group accompanies
   * @return the name of the metadata group
   */
  @Nonnull
  public static String metadataGroupName(@Nonnull final String elementName) {
    return METADATA_GROUP_PREFIX + elementName;
  }

  /**
   * Returns the names of the annotations that an element of the given type carries, in the order
   * they appear in the container the element owns: its metadata group where it is a primitive, and
   * its own structure where it is complex.
   *
   * @param type the FHIR type of the element
   * @return the annotation names, in order
   */
  @Nonnull
  public static List<String> annotationNames(@Nonnull final FHIRDefinedType type) {
    final String code = type.toCode();
    if (FHIRDefinedType.DECIMAL.toCode().equals(code)) {
      return List.of(NUMERIC_ANNOTATION);
    }
    if (RANGE_ANNOTATED.contains(code)) {
      return List.of(START_ANNOTATION, END_ANNOTATION);
    }
    if (CANONICAL_ANNOTATED.contains(code)) {
      return List.of(CANONICAL_CODE_ANNOTATION, CANONICAL_VALUE_EXACT_ANNOTATION);
    }
    return List.of();
  }

  /**
   * Returns the type of an annotation that is a structure, which fixes the order of its fields.
   *
   * @param name the name of the annotation
   * @return the type, or empty where the annotation is not a structure
   */
  @Nonnull
  public static Optional<StructType> structuredAnnotationType(@Nonnull final String name) {
    return Optional.ofNullable(STRUCTURED_ANNOTATIONS.get(name));
  }
}
