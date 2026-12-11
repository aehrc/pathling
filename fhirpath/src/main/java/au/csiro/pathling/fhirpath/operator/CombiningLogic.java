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

import static org.apache.spark.sql.functions.concat;

import au.csiro.pathling.definition.ElementDefinition;
import au.csiro.pathling.encoders.ColumnFunctions;
import au.csiro.pathling.fhirpath.collection.Collection;
import au.csiro.pathling.fhirpath.collection.DateCollection;
import au.csiro.pathling.fhirpath.collection.DateTimeCollection;
import au.csiro.pathling.fhirpath.collection.DateTimeComparable;
import au.csiro.pathling.fhirpath.collection.DecimalCollection;
import au.csiro.pathling.fhirpath.collection.QuantityCollection;
import au.csiro.pathling.fhirpath.column.FlatStructure;
import au.csiro.pathling.fhirpath.column.StoredDecimal;
import au.csiro.pathling.fhirpath.column.StoredPrimitive;
import au.csiro.pathling.fhirpath.column.SystemDateTime;
import au.csiro.pathling.fhirpath.comparison.ColumnEquality;
import au.csiro.pathling.fhirpath.comparison.DefaultComparator;
import au.csiro.pathling.fhirpath.definition.MetadataElementDefinition;
import au.csiro.pathling.fhirpath.definition.PrimitiveMetadata;
import au.csiro.pathling.fhirpath.encoding.QuantityEncoding;
import au.csiro.pathling.schema.DefinitionCanonicalStructure;
import au.csiro.pathling.schema.PrimitiveTypes;
import au.csiro.pathling.schema.annotation.kinds.DateRangeKind;
import au.csiro.pathling.schema.annotation.kinds.DecimalNumericKind;
import au.csiro.pathling.sql.SqlFunctions;
import au.csiro.pathling.utilities.CanonicalStructure;
import jakarta.annotation.Nonnull;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.experimental.UtilityClass;
import org.apache.spark.sql.Column;

/**
 * The unification of operands that must share a type, and the array-level primitives used by the
 * FHIRPath combining operators.
 *
 * <p>Every site that needs two or more operands to share a type promotes their FHIR types and then
 * unifies their SQL shapes, in that order (FR-056). Equality, comparison, arithmetic, membership
 * and choice traversal do both through the entry point {@link #unify(List)}. Union and combine
 * promote the types through {@link #promoteTypes(List)}, and unify the shapes in {@link
 * #union(Collection, Collection)} and {@link #combine(Collection, Collection)} as they combine the
 * operands. The two steps answer different questions. Promotion is driven by the definitions, and
 * decides, for example, that an integer meets a decimal as a decimal. Shape unification is
 * structural: one FHIR type can be stored in a different shape at every path, and the operands are
 * projected by name into the merged shape of all of them.
 *
 * <p>A site that does not unify the shapes of its operands fails, where their shapes differ, with a
 * Spark analysis error that the engine cannot name.
 *
 * <p>The combining helpers are used by {@link UnionOperator}, which deduplicates, and {@link
 * CombineOperator}, which concatenates without deduplication. They take operands whose types have
 * been promoted, and unify their shapes in the same way as they combine them, so that a chain of
 * combinations holds each operand once.
 *
 * @author Piotr Szul
 */
@UtilityClass
public class CombiningLogic {

  /**
   * The canonical order of the fields of a primitive held with its id and extensions: its value,
   * its id and extensions, and the annotations of any type.
   */
  @Nonnull
  private static final List<String> PRIMITIVE_FIELDS =
      Stream.concat(
              Stream.of(StoredPrimitive.VALUE, PrimitiveMetadata.ID, PrimitiveMetadata.EXTENSION),
              Stream.of(DateRangeKind.INSTANCE, DecimalNumericKind.INSTANCE)
                  .flatMap(kind -> kind.getFields().stream()))
          .toList();

  /**
   * Unifies operands that must share a type: promotes their FHIR types to a common type where one
   * exists, then unifies their SQL shapes (FR-056).
   *
   * <p>Shape unification takes one of two forms.
   *
   * <ul>
   *   <li>Where every operand holds stored FHIR structures, each operand is projected by name into
   *       the merged structure of all of them, under the canonical order of the definitions
   *       (FR-057). A combination of two FHIR operands therefore keeps their extensions (decision
   *       79).
   *   <li>Where only some operands hold stored FHIR structures, a System value takes part, such as
   *       a literal. The stored operands are then taken in the form the engine computes with (see
   *       {@link Collection#toEngineForm()}), which they share with the System value. Those
   *       operands have no extensions, as a System value has none. A stored quantity is the
   *       exception: its comparator reads either form, and reads a stored quantity's canonical form
   *       from its stored text where its annotations are absent (decision 150).
   * </ul>
   *
   * <p>A primitive needs no shape unification here. Two decimals of different precision are given
   * one SQL type only where they are combined into one array, by {@link #prepareArray}, so that
   * arithmetic and comparison keep the precision of their operands.
   *
   * <p>Operands whose types cannot be reconciled are returned with their types unpromoted, and it
   * is for the calling site to decide what that means.
   *
   * @param operands the operands, in order
   * @return the unified operands, in the same order
   */
  @Nonnull
  public static List<Collection> unify(@Nonnull final List<Collection> operands) {
    return unifyShapes(promoteTypes(operands));
  }

  /**
   * Promotes the FHIR types of operands to the type of the first operand that every other operand
   * can be converted to. Where there is no such operand, the operands are returned unchanged.
   *
   * <p>For two operands this converts the right to the left where it can, and otherwise the left to
   * the right.
   *
   * @param operands the operands, in order
   * @return the promoted operands, in the same order
   */
  @Nonnull
  public static List<Collection> promoteTypes(@Nonnull final List<Collection> operands) {
    return operands.stream()
        .filter(
            target ->
                operands.stream()
                    .allMatch(operand -> operand == target || operand.convertibleTo(target)))
        .findFirst()
        .map(
            target ->
                operands.stream()
                    .map(operand -> operand == target ? operand : operand.castAs(target))
                    .toList())
        .orElse(operands);
  }

  /**
   * Unifies the SQL shapes of columns of one FHIR type, projecting each by name into the merged
   * type of all of them (FR-056). This is the core of {@link #unify(List)}, for a site that has
   * columns rather than collections.
   *
   * <p>Where no canonical structure is given, the type is a primitive, which has no structure to
   * reconcile, and the columns are returned as they are. The columns of a structure must all be
   * structures, or all be arrays of structures.
   *
   * @param columns the columns, in order
   * @param canonical the canonical structure of the type, where the type is a structure
   * @return the unified columns, in the same order
   */
  @Nonnull
  public static List<Column> unifyColumns(
      @Nonnull final List<Column> columns, @Nonnull final Optional<CanonicalStructure> canonical) {
    if (columns.size() < 2) {
      return columns;
    }
    return canonical
        .map(
            structure ->
                IntStream.range(0, columns.size())
                    .mapToObj(index -> ColumnFunctions.mergeCast(columns, index, structure))
                    .toList())
        .orElse(columns);
  }

  /**
   * Returns the canonical structure of an element, which orders the fields of the element's type,
   * or empty where the element is a primitive and has no structure.
   *
   * @param definition the definition of the element
   * @return the canonical structure of the element's type
   */
  @Nonnull
  public static Optional<CanonicalStructure> canonicalStructureOf(
      @Nonnull final ElementDefinition definition) {
    return definition
        .getFhirType()
        .filter(PrimitiveTypes::isStructure)
        .map(unused -> DefinitionCanonicalStructure.of(definition, false));
  }

  @Nonnull
  private static List<Collection> unifyShapes(@Nonnull final List<Collection> given) {
    // A primitive held with its id and extensions is compared and computed with as the System value
    // it converts to, which has neither (decisions 142 and 151). A date is the exception: its
    // comparator reads its text and bounds alone, and converting it first would keep Spark from
    // pushing a filter on a stored bound down to the scan.
    final List<Collection> operands =
        given.stream()
            .map(operand -> keepsItsForm(operand) ? operand : operand.withoutPrimitiveMetadata())
            .toList();
    if (operands.size() < 2 || !typeEquivalent(operands)) {
      return operands;
    }
    if (operands.stream().allMatch(Collection::holdsStoredStructures)) {
      return reconcileStructures(operands);
    }
    // The operands are compared, so each is taken in the form the engine computes with, except a
    // quantity: its comparison reads a stored quantity's canonical form from its stored annotation
    // or else its stored text, which converting it first would lose (decision 150).
    return operands.stream()
        .map(
            operand ->
                operand instanceof QuantityCollection || keepsItsForm(operand)
                    ? operand
                    : operand.toEngineForm())
        .toList();
  }

  /** Whether an operand is a date held with its id and extensions, which is compared as it is. */
  private static boolean keepsItsForm(@Nonnull final Collection operand) {
    return operand instanceof DateTimeComparable && operand.holdsPrimitiveMetadata();
  }

  /**
   * Takes the operands in the form the engine computes with, unless every one of them holds stored
   * structures, which are reconciled by name and keep what they stored. A stored value with no
   * System value, such as an invalid decimal or an invalid date, is left out of the combination,
   * singular or repeating (R38): a decimal converts to a null item, and a date or time, which keeps
   * its text in the engine's form, is taken as null where it does not parse.
   */
  @Nonnull
  private static List<Collection> alignForm(@Nonnull final List<Collection> operands) {
    return operands.stream().allMatch(Collection::holdsStoredStructures)
        ? operands
        : operands.stream()
            .map(Collection::toEngineForm)
            .map(
                operand ->
                    operand.copyWith(
                        operand.getColumn().transform(operand::validOrNull).removeNulls()))
            .toList();
  }

  /** Projects every operand by name into the merged structure of all of them. */
  @Nonnull
  private static List<Collection> reconcileStructures(@Nonnull final List<Collection> operands) {
    // The operands are reconciled as arrays, because a singular structure and an array of them
    // have no merged type.
    return reconcile(
        operands,
        operands.stream().map(operand -> operand.getColumn().plural().getValue()).toList(),
        (index, unified) -> operands.get(index).copyWithColumn(unified));
  }

  /**
   * Unifies one array column per operand under the canonical structure of the operands' type, and
   * rebuilds each operand from its unified column. Where the type has no structure, the operands
   * are returned as they are.
   */
  @Nonnull
  private static List<Collection> reconcile(
      @Nonnull final List<Collection> operands,
      @Nonnull final List<Column> columns,
      @Nonnull final BiFunction<Integer, Column, Collection> rebuild) {
    final Optional<CanonicalStructure> canonical = structureOfOperands(operands);
    if (canonical.isEmpty()) {
      return operands;
    }
    final List<Column> unified = unifyColumns(columns, canonical);
    return IntStream.range(0, operands.size())
        .mapToObj(index -> rebuild.apply(index, unified.get(index)))
        .toList();
  }

  /**
   * Returns the canonical structure under which operands are merged as they are combined into one
   * array, where their shapes can differ: that of the stored structures, where every operand holds
   * them, and that of a date, where every operand is a date, whose annotation fields depend on the
   * schema and on how it was made, that of a System quantity, where every operand is one, and that
   * of a stored decimal, where every operand is one, so that the merge keeps only the annotations
   * every operand has (decision 142, D9).
   */
  @Nonnull
  private static Optional<CanonicalStructure> mergeStructureOf(
      @Nonnull final List<Collection> operands) {
    if (operands.stream().allMatch(Collection::holdsPrimitiveMetadata)) {
      // FHIR primitives held with their ids and extensions, which are combined as they are only
      // where every operand is one, union their ids and extensions and keep the annotations every
      // operand has (decision 142, D9).
      return primitiveStructureOf(operands.get(0));
    }
    if (operands.stream()
        .allMatch(
            operand ->
                operand instanceof DateCollection || operand instanceof DateTimeCollection)) {
      return Optional.of(SystemDateTime.STRUCTURE);
    }
    if (operands.stream().allMatch(QuantityCollection.class::isInstance)
        && operands.stream().noneMatch(Collection::holdsStoredStructures)) {
      // System quantities carry their canonical annotations only where they were available.
      return Optional.of(QuantityEncoding.STRUCTURE);
    }
    if (operands.stream()
        .allMatch(
            operand -> operand instanceof final DecimalCollection decimal && decimal.isStored())) {
      // Stored decimals, which are combined as they are only where every operand is one, carry
      // their numeric annotation where their schema has it.
      return Optional.of(StoredDecimal.STRUCTURE);
    }
    return operands.stream().allMatch(Collection::holdsStoredStructures)
        ? structureOfOperands(operands)
        : Optional.empty();
  }

  /**
   * Returns the canonical structure of a primitive held with its id and extensions: its value, its
   * id and extensions, ordered as the Extension type orders them, then any of its annotations.
   */
  @Nonnull
  private static Optional<CanonicalStructure> primitiveStructureOf(
      @Nonnull final Collection primitive) {
    return primitive
        .getDefinition()
        .filter(MetadataElementDefinition.class::isInstance)
        .map(MetadataElementDefinition.class::cast)
        .map(
            definition ->
                FlatStructure.of(
                    PRIMITIVE_FIELDS,
                    Map.of(
                        PrimitiveMetadata.EXTENSION,
                        DefinitionCanonicalStructure.of(
                            definition.getExtensionDefinition(), false))));
  }

  /**
   * Returns the canonical structure of the operands' type, taken from the first operand that has
   * the definition of an element.
   */
  @Nonnull
  private static Optional<CanonicalStructure> structureOfOperands(
      @Nonnull final List<Collection> operands) {
    return operands.stream()
        .map(Collection::getDefinition)
        .flatMap(Optional::stream)
        .filter(ElementDefinition.class::isInstance)
        .map(ElementDefinition.class::cast)
        .findFirst()
        .flatMap(CombiningLogic::canonicalStructureOf);
  }

  private static boolean typeEquivalent(@Nonnull final List<Collection> operands) {
    final Collection first = operands.get(0);
    return operands.stream().allMatch(first::typeEquivalentWith);
  }

  /**
   * Deduplicates the values of a unified collection, as the union of a collection with an empty
   * one.
   *
   * @param collection the unified collection
   * @return the collection, without duplicates
   */
  @Nonnull
  public static Collection dedupe(@Nonnull final Collection collection) {
    return collection.copyWithColumn(
        dedupeArray(prepareArray(collection), collection.getComparator()));
  }

  /**
   * Merges two collections and deduplicates the result, as the FHIRPath union operator does. Where
   * both hold stored structures, the stored structures are merged, and compared by their decoded
   * values.
   *
   * <p>The operands are to have had their types promoted, and are unified in shape here, as they
   * are combined (see {@link #combineUnified}).
   *
   * @param left the left collection
   * @param right the right collection
   * @return the union of the two collections
   */
  @Nonnull
  public static Collection union(@Nonnull final Collection left, @Nonnull final Collection right) {
    return combineUnified(
        List.of(left, right),
        unified ->
            unionArrays(
                prepareArray(unified.get(0)),
                prepareArray(unified.get(1)),
                unified.get(0).getComparator()));
  }

  /**
   * Concatenates two collections without deduplication, as the FHIRPath {@code combine} function
   * does. Where both hold stored structures, the stored structures are concatenated.
   *
   * <p>The operands are to have had their types promoted, and are unified in shape here, as they
   * are combined (see {@link #combineUnified}).
   *
   * @param left the left collection
   * @param right the right collection
   * @return the combination of the two collections
   */
  @Nonnull
  public static Collection combine(
      @Nonnull final Collection left, @Nonnull final Collection right) {
    return combineUnified(
        List.of(left, right),
        unified -> combineArrays(prepareArray(unified.get(0)), prepareArray(unified.get(1))));
  }

  /**
   * Unifies the shapes of operands as {@link #unify(List)} does, and combines the unified operands
   * into one collection, in one step.
   *
   * <p>The two cannot be separate steps. Each operand's projection into the merged structure
   * depends on the types of all of the operands, which are known only once Spark has resolved them,
   * so a projection made on its own must hold every operand. A combination of such projections
   * holds every operand once for each of them, and in a chain of combinations the whole of the
   * chain to the left is held again at every level, which doubles the plan with every operand
   * added. Here the combination is given the operands once, and applied to their projections once
   * they are resolved, so that each projection holds only its own operand.
   *
   * @param operands the operands, whose types have been promoted, in order
   * @param combine the combination of the unified operands
   * @return the combined collection, built on the first operand
   */
  @Nonnull
  private static Collection combineUnified(
      @Nonnull final List<Collection> operands,
      @Nonnull final Function<List<Collection>, Column> combine) {
    final List<Collection> aligned = alignForm(operands);
    final Collection template = aligned.get(0);
    final boolean reconcilable = aligned.size() >= 2 && typeEquivalent(aligned);
    final Optional<CanonicalStructure> canonical =
        reconcilable ? mergeStructureOf(aligned) : Optional.empty();
    if (canonical.isPresent()) {
      final List<Column> columns =
          aligned.stream().map(operand -> operand.getColumn().plural().getValue()).toList();
      return template.copyWithColumn(
          ColumnFunctions.mergeCombination(
              columns,
              canonical.get(),
              unified ->
                  combine.apply(
                      IntStream.range(0, aligned.size())
                          .mapToObj(index -> aligned.get(index).copyWithColumn(unified.get(index)))
                          .toList())));
    }
    return template.copyWithColumn(combine.apply(aligned));
  }

  /**
   * Extracts the array column from a unified collection in a form suitable for combining. A
   * primitive takes the SQL type every collection of its FHIRPath type shares, which reconciles two
   * decimals of different precision so that they can be held in one array.
   *
   * <p>This is done only where values are combined into one array. Equality, comparison and
   * arithmetic compute with the operands' own precision, as Spark does.
   *
   * @param collection the collection to extract the array column from
   * @return the array column ready for combining
   */
  @Nonnull
  public static Column prepareArray(@Nonnull final Collection collection) {
    return collection.withSharedSqlType().getColumn().plural().getValue();
  }

  /**
   * Deduplicates the values in an array using the appropriate equality strategy, keeping the first
   * of each set of equal values. Types that use default SQL equality are compared by their value
   * without another producer's annotation fields, with Spark's {@code array_distinct} where there
   * are none (decision 151). Types whose equality a key decides, such as dates and times, are
   * deduplicated by that key, computed once for each element; the other types with custom equality
   * (Quantity, Coding) use element-wise comparison via {@link
   * SqlFunctions#arrayDistinctWithEquality}.
   *
   * @param arrayColumn the array column to deduplicate
   * @param comparator the equality comparator that defines element equality
   * @return the deduplicated array column
   */
  @Nonnull
  public static Column dedupeArray(
      @Nonnull final Column arrayColumn, @Nonnull final ColumnEquality comparator) {
    if (comparator.usesDefaultSqlEquality()) {
      return DefaultComparator.distinctByKey(arrayColumn);
    }
    return comparator
        .deduplicationKey()
        .map(key -> SqlFunctions.arrayDistinctByKey(arrayColumn, key))
        .orElseGet(() -> SqlFunctions.arrayDistinctWithEquality(arrayColumn, comparator::equalsTo));
  }

  /**
   * Merges two arrays and deduplicates the result as {@link #dedupeArray} does: their
   * concatenation, without duplicates.
   *
   * @param leftArray the left array column
   * @param rightArray the right array column
   * @param comparator the equality comparator that defines element equality
   * @return the merged, deduplicated array column
   */
  @Nonnull
  public static Column unionArrays(
      @Nonnull final Column leftArray,
      @Nonnull final Column rightArray,
      @Nonnull final ColumnEquality comparator) {
    return dedupeArray(concat(leftArray, rightArray), comparator);
  }

  /**
   * Concatenates two arrays without deduplication, preserving all duplicate values from both
   * operands. Used by the FHIRPath {@code combine(other)} function.
   *
   * @param leftArray the left array column
   * @param rightArray the right array column
   * @return the concatenated array column
   */
  @Nonnull
  public static Column combineArrays(
      @Nonnull final Column leftArray, @Nonnull final Column rightArray) {
    return concat(leftArray, rightArray);
  }
}
