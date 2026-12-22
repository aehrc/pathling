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

import static au.csiro.pathling.io.SchemaWalk.mapElements;
import static au.csiro.pathling.utilities.SparkTypes.elementTypeOf;
import static au.csiro.pathling.utilities.SparkTypes.fieldOf;

import au.csiro.pathling.definition.DefinitionContext;
import au.csiro.pathling.schema.DefinitionCanonicalStructure;
import au.csiro.pathling.schema.LayoutEntry;
import au.csiro.pathling.schema.LayoutFields;
import au.csiro.pathling.schema.MetadataGroupStructure;
import au.csiro.pathling.schema.PrimitiveTypes;
import au.csiro.pathling.schema.SchemaConfiguration;
import au.csiro.pathling.schema.annotation.AnnotationKind;
import au.csiro.pathling.schema.annotation.AnnotationRegistry;
import au.csiro.pathling.schema.annotation.AnnotationResolver;
import au.csiro.pathling.utilities.AnnotationNames;
import jakarta.annotation.Nonnull;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/**
 * Annotates resources stored in this layout: the step that stores the annotations each kind
 * computes, as a {@link SchemaConfiguration} says (decision 135, part 3).
 *
 * <p>It is a step of its own rather than part of reading, so that it applies to any input in this
 * layout, including Parquet or Delta written without annotations. Encoding runs it, and nothing
 * else does: writing stored data does not, and neither does reading for a query, because the engine
 * computes what the schema does not carry.
 *
 * <p>Each annotation goes where part 4 of the decision puts it: a primitive's in its metadata
 * group, which is added where the input has none, and a complex element's at the end of its own
 * structure. The annotations are the last fields of their container, in the order the canonical
 * structure declares, and an annotation kept from the input follows them. Every other field keeps
 * its place, and a structure in which nothing changes is passed through as it is, so resources the
 * step has nothing to do for are returned unchanged.
 *
 * <p>Whether an annotation is stored is decided from the schema, never per row. A field that has
 * the name of an annotation but cannot be used as it, for example because it has another type, is
 * taken as an annotation the input lacks: it is computed where its kind is on, and left out
 * otherwise. The step checks nothing else itself: encoding checks the schema before it runs
 * (FR-003). A value its kind cannot read, such as an invalid date or decimal, is given null
 * annotations (FR-016).
 */
public final class Annotator {

  @Nonnull private final DefinitionContext definitions;

  @Nonnull private final SchemaConfiguration configuration;

  @Nonnull private final AnnotationRegistry registry;

  private Annotator(
      @Nonnull final DefinitionContext definitions,
      @Nonnull final SchemaConfiguration configuration,
      @Nonnull final AnnotationRegistry registry) {
    this.definitions = definitions;
    this.configuration = configuration;
    this.registry = registry;
  }

  /**
   * Returns the step that stores the annotations Pathling defines, as a configuration says.
   *
   * @param definitions the definitions the layout is taken from
   * @param configuration which annotations to store, and what to do with those already present
   * @return the step
   */
  @Nonnull
  public static Annotator of(
      @Nonnull final DefinitionContext definitions,
      @Nonnull final SchemaConfiguration configuration) {
    return new Annotator(definitions, configuration, AnnotationRegistry.builtIn());
  }

  /**
   * Returns the step over kinds of the caller's choosing, which is how tests supply stub kinds. It
   * is not public, so that the set of kinds that reaches data stays the built-in one.
   */
  @Nonnull
  static Annotator of(
      @Nonnull final DefinitionContext definitions,
      @Nonnull final SchemaConfiguration configuration,
      @Nonnull final List<AnnotationKind> kinds) {
    return new Annotator(definitions, configuration, AnnotationRegistry.of(kinds));
  }

  /**
   * Annotates resources of one type stored in this layout.
   *
   * @param resourceType the type of the resources
   * @param resources the resources, in this layout
   * @return the resources, annotated, or the same dataset where there is nothing to change
   */
  @Nonnull
  public Dataset<Row> annotate(
      @Nonnull final String resourceType, @Nonnull final Dataset<Row> resources) {
    final DefinitionCanonicalStructure canonical =
        DefinitionCanonicalStructure.forResource(definitions, resourceType);
    return fields(canonical, resources.schema(), Map.of())
        .map(
            build -> resources.select(build.apply(functions::col, Map.of()).toArray(Column[]::new)))
        .map(Annotator::withoutEmptyStructures)
        .orElse(resources);
  }

  /**
   * Leaves out each structure that has no fields, which is one that held only annotations that are
   * left out, and each structure that held only such structures. No format can store them.
   */
  @Nonnull
  private static Dataset<Row> withoutEmptyStructures(@Nonnull final Dataset<Row> annotated) {
    final StructType schema = annotated.schema();
    final StructType stored = withoutEmptyStructures(schema);
    return Projection.sameExactly(schema, stored)
        ? annotated
        : Projection.projectWithCasts(annotated, stored);
  }

  @Nonnull
  private static StructType withoutEmptyStructures(@Nonnull final StructType structure) {
    return new StructType(
        Arrays.stream(structure.fields())
            .map(
                field ->
                    new StructField(
                        field.name(),
                        mapElements(
                            field.dataType(),
                            type ->
                                type instanceof final StructType child
                                    ? withoutEmptyStructures(child)
                                    : type),
                        field.nullable(),
                        field.metadata()))
            .filter(field -> !SchemaWalk.isEmptyStructure(field.dataType()))
            .toArray(StructField[]::new));
  }

  /**
   * Returns how the fields of a structure are built, annotated, from how a field is reached and the
   * value of each annotation the kinds store, or empty where nothing in it changes.
   *
   * <p>The schema is visited once, depth first, and every decision is made from it as it is
   * visited: whether a field changes is known before any column is built, and the columns are built
   * only where something does.
   *
   * @param node the canonical structure of the node
   * @param observed the structure the input carries at this node
   * @param derived the kinds applied in the structure, by the annotation each stores there, which
   *     are none for a resource
   */
  @Nonnull
  private Optional<BiFunction<Function<String, Column>, Map<String, Column>, List<Column>>> fields(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final StructType observed,
      @Nonnull final Map<String, AnnotationKind> derived) {
    final Map<String, Function<Function<String, Column>, List<Column>>> replacements =
        new LinkedHashMap<>();
    for (final StructField stored : observed.fields()) {
      final String name = stored.name();
      if (!isAnnotation(name)) {
        node.entry(name)
            .flatMap(entry -> replaced(node, entry, observed, stored))
            .ifPresent(replacement -> replacements.put(name, replacement));
      }
    }
    final Optional<StructType> structure = Optional.of(observed);
    final Optional<StructType> usable = usable(node.entries(), structure);
    final List<String> kept = kept(node.entries(), usable, derived);
    if (replacements.isEmpty() && !annotationsChange(structure, usable, derived, kept)) {
      return Optional.empty();
    }
    return Optional.of(
        (field, annotations) -> {
          final List<Column> result = new ArrayList<>();
          for (final StructField stored : observed.fields()) {
            final String name = stored.name();
            // The annotations of a structure are placed at its end.
            if (!isAnnotation(name)) {
              result.addAll(
                  Optional.ofNullable(replacements.get(name))
                      .map(replacement -> replacement.apply(field))
                      .orElseGet(() -> List.of(field.apply(name).alias(name))));
            }
          }
          annotations.forEach((name, annotation) -> result.add(annotation.alias(name)));
          kept.forEach(name -> result.add(field.apply(name).alias(name)));
          return result;
        });
  }

  /**
   * Returns how the columns that replace one field of a structure are built, from how a field of
   * the structure is reached, or empty where it does not change: a complex element rebuilt, a
   * metadata group rebuilt or left out, or a primitive followed by the metadata group the input
   * lacked.
   */
  @Nonnull
  private Optional<Function<Function<String, Column>, List<Column>>> replaced(
      @Nonnull final DefinitionCanonicalStructure node,
      @Nonnull final LayoutEntry entry,
      @Nonnull final StructType observed,
      @Nonnull final StructField stored) {
    final String name = stored.name();
    if (entry.isMetadataGroup()) {
      final String primitive = name.substring(LayoutFields.METADATA_GROUP_PREFIX.length());
      return metadataGroup(
          node.metadataGroup(name).orElseThrow(),
          name,
          node.entry(primitive).orElseThrow(),
          fieldOf(observed, primitive).map(unused -> primitive),
          Optional.of(stored));
    }
    if (!entry.isElement()) {
      return Optional.empty();
    }
    if (entry.primitiveType().isPresent()) {
      final String groupName = LayoutFields.metadataGroupName(name);
      if (fieldOf(observed, groupName).isPresent()) {
        // A group the input carries is rebuilt where it is met.
        return Optional.empty();
      }
      return metadataGroup(
              node.metadataGroup(groupName).orElseThrow(),
              groupName,
              entry,
              Optional.of(name),
              Optional.empty())
          .map(
              group ->
                  field ->
                      Stream.concat(
                              Stream.of(field.apply(name).alias(name)), group.apply(field).stream())
                          .toList());
    }
    return node.elementStructure(entry)
        .flatMap(child -> value(child, stored.dataType()))
        .map(build -> field -> List.of(build.apply(field.apply(name)).alias(name)));
  }

  /**
   * Returns how the value of a complex element is built, annotated, from its stored value,
   * descending through an array where it repeats, or empty where nothing in it changes.
   */
  @Nonnull
  private Optional<UnaryOperator<Column>> value(
      @Nonnull final DefinitionCanonicalStructure node, @Nonnull final DataType type) {
    if (type instanceof final ArrayType array) {
      return value(node, array.elementType())
          .map(element -> stored -> functions.transform(stored, element::apply));
    }
    if (type instanceof final StructType structure) {
      final Optional<StructType> usable = usable(node.entries(), Optional.of(structure));
      final Map<String, AnnotationKind> derived = requested(node.entries(), usable, true);
      return fields(node, structure, derived)
          .map(
              build ->
                  stored ->
                      functions.when(
                          stored.isNotNull(),
                          withAnnotations(
                              derived,
                              usable,
                              stored,
                              name -> textField(stored, structure, name),
                              stored,
                              annotations ->
                                  functions.struct(
                                      build
                                          .apply(stored::getField, annotations)
                                          .toArray(Column[]::new)))));
    }
    return Optional.empty();
  }

  /**
   * Returns how the metadata group of a primitive is built, annotated, as the columns that replace
   * it, from how a field of the structure holding both is reached, or empty where it does not
   * change. The columns are none where nothing is left in the group.
   *
   * <p>Where the primitive repeats, its values and its groups are aligned by position, and the
   * group at each position is built from the value at that position. A position with neither a
   * value nor a group stays null, so that the alignment holds, and so does a singular group with
   * neither.
   *
   * <p>Where the input carries the group but not the primitive, the primitive is null in every row,
   * and an annotation is computed as it would be for a null value. That is done only for an
   * annotation the group already carries, so that no annotation that can only be null is added.
   *
   * @param node the canonical structure of the group
   * @param name the name of the group
   * @param primitive the entry of the primitive the group accompanies
   * @param value the name of the primitive, where the input carries it
   * @param stored the group, where the input carries it
   */
  @Nonnull
  private Optional<Function<Function<String, Column>, List<Column>>> metadataGroup(
      @Nonnull final MetadataGroupStructure node,
      @Nonnull final String name,
      @Nonnull final LayoutEntry primitive,
      @Nonnull final Optional<String> value,
      @Nonnull final Optional<StructField> stored) {
    final Optional<StructType> observed =
        stored
            .map(StructField::dataType)
            .filter(type -> MetadataGroups.isGroupShape(primitive.isRepeating(), type))
            .map(type -> (StructType) elementTypeOf(type));
    if (stored.isPresent() && observed.isEmpty()) {
      // A group of the wrong shape is not this layout's, and is passed through as it is.
      return Optional.empty();
    }
    final Optional<StructType> usable = usable(node.annotationEntries(), observed);
    final Map<String, AnnotationKind> derived =
        requested(node.annotationEntries(), usable, value.isPresent());
    final List<String> kept = kept(node.annotationEntries(), usable, derived);
    final Optional<UnaryOperator<Column>> extensions =
        observed
            .flatMap(s -> fieldOf(s, LayoutFields.METADATA_GROUP_EXTENSION))
            .flatMap(
                extension ->
                    node.extensionStructure(extension.name())
                        .flatMap(child -> value(child, extension.dataType())));
    if (extensions.isEmpty() && !annotationsChange(observed, usable, derived, kept)) {
      return Optional.empty();
    }
    final boolean holdsContent = fieldNames(observed).anyMatch(n -> !isAnnotation(n));
    if (!holdsContent && derived.isEmpty() && kept.isEmpty()) {
      return Optional.of(field -> List.of());
    }
    // The value a primitive the input does not carry takes, which is the typed null of decision 72.
    final Column absent = functions.lit(null).cast(storageType(primitive));
    return Optional.of(
        field -> {
          final Optional<Column> values = value.map(field);
          final Optional<Column> groups = stored.map(StructField::name).map(field);
          final BiFunction<Column, Optional<Column>, Column> at =
              (v, g) -> groupAt(usable, v, g, derived, kept, extensions);
          final Column rebuilt =
              primitive.isRepeating()
                  ? repeatingGroup(values, groups, absent, at)
                  : at.apply(values.orElse(absent), groups);
          return List.of(rebuilt.alias(name));
        });
  }

  /**
   * Returns the group of a repeating primitive, built position by position from the value and the
   * group at each position, over the longer of the values and the groups (FR-014). A group beyond
   * the last value is built as a primitive without a value, which the engine pairs it with.
   *
   * @param values the values of the primitive, where the input carries them
   * @param groups the groups beside them, where the input carries them
   * @param absent the value a primitive the input does not carry takes
   * @param at builds the group at one position from the value and the group there
   */
  @Nonnull
  private static Column repeatingGroup(
      @Nonnull final Optional<Column> values,
      @Nonnull final Optional<Column> groups,
      @Nonnull final Column absent,
      @Nonnull final BiFunction<Column, Optional<Column>, Column> at) {
    // Where the primitive has no values, the groups the input carries are rebuilt as they stand.
    final Optional<Column> fromGroups =
        groups.map(
            stored -> functions.transform(stored, group -> at.apply(absent, Optional.of(group))));
    return values
        .map(
            stored -> {
              final Column fromValues =
                  groups
                      .map(
                          group ->
                              functions.transform(
                                  functions.array_repeat(
                                      functions.lit(0),
                                      functions.greatest(
                                          functions.size(stored), functions.size(group))),
                                  (unused, index) ->
                                      at.apply(
                                          functions.get(stored, index),
                                          Optional.of(functions.get(group, index)))))
                      .orElseGet(
                          () ->
                              functions.transform(
                                  stored, value -> at.apply(value, Optional.empty())));
              return fromGroups
                  .map(rebuilt -> functions.when(stored.isNotNull(), fromValues).otherwise(rebuilt))
                  .orElse(fromValues);
            })
        .orElseGet(fromGroups::orElseThrow);
  }

  /** Returns the group at one position, which is null where there is neither value nor group. */
  @Nonnull
  private Column groupAt(
      @Nonnull final Optional<StructType> observed,
      @Nonnull final Column value,
      @Nonnull final Optional<Column> group,
      @Nonnull final Map<String, AnnotationKind> derived,
      @Nonnull final List<String> kept,
      @Nonnull final Optional<UnaryOperator<Column>> extensions) {
    final Column present =
        group.map(stored -> value.isNotNull().or(stored.isNotNull())).orElseGet(value::isNotNull);
    // The container is read only for an annotation it carries, so a group the input lacks is never
    // read.
    final Column container = group.orElseGet(() -> functions.lit(null));
    return functions.when(
        present,
        withAnnotations(
            derived,
            observed,
            value,
            value::getField,
            container,
            annotations ->
                functions.struct(
                    groupFields(observed, group, annotations, kept, extensions)
                        .toArray(Column[]::new))));
  }

  /**
   * Returns the fields of one metadata group: those it carries in their place, the extensions
   * annotated, then the annotations derived for it from the value beside it, and those that are
   * kept as they stand.
   */
  @Nonnull
  private static List<Column> groupFields(
      @Nonnull final Optional<StructType> observed,
      @Nonnull final Optional<Column> group,
      @Nonnull final Map<String, Column> annotations,
      @Nonnull final List<String> kept,
      @Nonnull final Optional<UnaryOperator<Column>> extensions) {
    final List<Column> result = new ArrayList<>();
    observed.ifPresent(
        structure -> {
          final Column stored = group.orElseThrow();
          for (final StructField field : structure.fields()) {
            final String name = field.name();
            if (!isAnnotation(name)) {
              final Column column = stored.getField(name);
              result.add(
                  extensions
                      .filter(unused -> LayoutFields.METADATA_GROUP_EXTENSION.equals(name))
                      .map(build -> build.apply(column))
                      .orElse(column)
                      .alias(name));
            }
          }
        });
    annotations.forEach((name, annotation) -> result.add(annotation.alias(name)));
    kept.forEach(name -> result.add(group.orElseThrow().getField(name).alias(name)));
    return result;
  }

  /**
   * Builds a container from the value of each annotation the kinds applied in it store: the stored
   * annotation where the container carries it and annotations are not recomputed, and the computed
   * one otherwise.
   *
   * <p>Each annotation is computed on its own from the value. Where a kind computes several from
   * one computation of the value, such as the two bounds of a date from one parse of it, the kind
   * memoises that computation, so the value is computed once however many of them are (decision
   * 145).
   *
   * @param derived the kinds applied in the container, by the annotation each stores there
   * @param observed the container the input carries, where it carries one
   * @param value the value the annotations are computed from
   * @param fieldOf reads a field of a complex value by name, null where the value does not carry it
   * @param container the container the input carries, from which a stored annotation is taken
   * @param build builds the container from the value of each annotation, in the order of {@code
   *     derived}
   */
  @Nonnull
  private Column withAnnotations(
      @Nonnull final Map<String, AnnotationKind> derived,
      @Nonnull final Optional<StructType> observed,
      @Nonnull final Column value,
      @Nonnull final Function<String, Column> fieldOf,
      @Nonnull final Column container,
      @Nonnull final Function<Map<String, Column>, Column> build) {
    final AnnotationResolver resolver = resolver(observed);
    final Map<String, Column> annotations = new LinkedHashMap<>();
    derived.forEach(
        (name, kind) ->
            annotations.put(name, kind.apply(name, value, fieldOf, container, resolver)));
    return build.apply(annotations);
  }

  /**
   * Returns how this step resolves an annotation in a container, knowing the schema of the dataset
   * it rebuilds: to the stored annotation where the container the input carries has it and
   * annotations are not recomputed, and to the computed one otherwise (decision 135).
   *
   * @param observed the container the input carries, where it carries one
   */
  @Nonnull
  private AnnotationResolver resolver(@Nonnull final Optional<StructType> observed) {
    return (container, name, computed) ->
        computes(observed, name) ? computed : container.getField(name);
  }

  /**
   * Reads a field of a complex value by name, as text, or a null string where the value's structure
   * does not carry it, so that a kind can read the fields it needs from a value fitted to its data.
   */
  @Nonnull
  private static Column textField(
      @Nonnull final Column value,
      @Nonnull final StructType structure,
      @Nonnull final String name) {
    return fieldOf(structure, name).isPresent()
        ? value.getField(name).cast(DataTypes.StringType)
        : functions.lit(null).cast(DataTypes.StringType);
  }

  /**
   * Returns the container the input carries without the fields that have the name of an annotation
   * but cannot be used as it, as {@link UnusableAnnotations} decides, so that the step treats such
   * an annotation as one the container does not carry.
   */
  @Nonnull
  private Optional<StructType> usable(
      @Nonnull final List<LayoutEntry> entries, @Nonnull final Optional<StructType> observed) {
    return observed.map(
        structure -> {
          final Set<String> unusable = UnusableAnnotations.of(registry, entries, structure);
          return DataTypes.createStructType(
              Stream.of(structure.fields())
                  .filter(field -> !unusable.contains(field.name()))
                  .toList());
        });
  }

  /**
   * Returns the kinds this step applies in a container, keyed by the annotation each stores there,
   * in the order the canonical structure declares: each kind this run requests, where there is a
   * value to compute it from or the container already carries the annotation.
   */
  @Nonnull
  private Map<String, AnnotationKind> requested(
      @Nonnull final List<LayoutEntry> entries,
      @Nonnull final Optional<StructType> observed,
      final boolean valuePresent) {
    final Map<String, AnnotationKind> result = new LinkedHashMap<>();
    for (final LayoutEntry entry : entries) {
      registry
          .kindFor(entry)
          .filter(kind -> kind.getSwitch().isOn(configuration))
          .filter(kind -> valuePresent || isStored(observed, entry.getName()))
          .ifPresent(kind -> result.put(entry.getName(), kind));
    }
    return result;
  }

  /**
   * Returns the annotations a container carries that are kept as they stand, in the order they are
   * carried: one of a kind this run does not request, where those are kept, and one no kind here
   * computes, unless those are dropped.
   */
  @Nonnull
  private List<String> kept(
      @Nonnull final List<LayoutEntry> entries,
      @Nonnull final Optional<StructType> observed,
      @Nonnull final Map<String, AnnotationKind> derived) {
    final Set<String> known =
        entries.stream()
            .filter(entry -> registry.kindFor(entry).isPresent())
            .map(LayoutEntry::getName)
            .collect(Collectors.toSet());
    return fieldNames(observed)
        .filter(Annotator::isAnnotation)
        .filter(name -> !derived.containsKey(name))
        .filter(
            name ->
                known.contains(name)
                    ? configuration.isKeepUnrequestedAnnotations()
                    : !configuration.isDropUnknownAnnotations())
        .toList();
  }

  /**
   * Returns whether the annotations of a container change: where one is computed, rather than kept
   * as the input carries it, or where one is left out or moves. A container whose annotations are
   * all kept in their place is passed through as it is.
   *
   * @param observed the container the input carries, where it carries one
   * @param usable the same container without the annotations that cannot be used
   * @param derived the kinds applied in the container
   * @param kept the annotations kept as they stand
   */
  private boolean annotationsChange(
      @Nonnull final Optional<StructType> observed,
      @Nonnull final Optional<StructType> usable,
      @Nonnull final Map<String, AnnotationKind> derived,
      @Nonnull final List<String> kept) {
    final boolean computes = derived.keySet().stream().anyMatch(name -> computes(usable, name));
    final List<String> stored = fieldNames(observed).toList();
    final List<String> rebuilt =
        Stream.of(
                stored.stream().filter(name -> !isAnnotation(name)),
                derived.keySet().stream(),
                kept.stream())
            .flatMap(Function.identity())
            .toList();
    return computes || !rebuilt.equals(stored);
  }

  /**
   * Returns whether this step computes an annotation, rather than keeping the one the container the
   * input carries: where the container does not carry it, or annotations are recomputed. This is
   * how the step resolves an annotation, knowing the schema of the dataset it rebuilds (decision
   * 135).
   */
  private boolean computes(
      @Nonnull final Optional<StructType> observed, @Nonnull final String name) {
    return configuration.isRecomputeAnnotations() || !isStored(observed, name);
  }

  /** Returns whether the container the input carries has a field. */
  private static boolean isStored(
      @Nonnull final Optional<StructType> observed, @Nonnull final String name) {
    return observed.flatMap(structure -> fieldOf(structure, name)).isPresent();
  }

  /** Returns the names of the fields of the container the input carries, in their order. */
  @Nonnull
  private static Stream<String> fieldNames(@Nonnull final Optional<StructType> observed) {
    return observed.stream().flatMap(structure -> Stream.of(structure.fieldNames()));
  }

  /**
   * Returns whether a field is an annotation, by its name. The layout column is not one, although
   * its name begins as an annotation's does, so it keeps its place and is never left out, whatever
   * the configuration says (FR-065).
   */
  private static boolean isAnnotation(@Nonnull final String name) {
    return AnnotationNames.isAnnotation(name) && !LayoutFields.isLayoutColumnName(name);
  }

  /** Returns the type a primitive is stored as. */
  @Nonnull
  private static DataType storageType(@Nonnull final LayoutEntry primitive) {
    return primitive.primitiveType().flatMap(PrimitiveTypes::storageTypeOf).orElseThrow();
  }
}
