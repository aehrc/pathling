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

import static au.csiro.pathling.fhirpath.TypeSpecifier.FHIR_NAMESPACE;
import static au.csiro.pathling.fhirpath.TypeSpecifier.SYSTEM_NAMESPACE;
import static au.csiro.pathling.utilities.Preconditions.check;

import au.csiro.pathling.definition.ChildDefinition;
import au.csiro.pathling.definition.ChoiceDefinition;
import au.csiro.pathling.definition.ElementDefinition;
import au.csiro.pathling.definition.NodeDefinition;
import au.csiro.pathling.encoders.ExtensionSupport;
import au.csiro.pathling.encoders.ValueFunctions;
import au.csiro.pathling.errors.InvalidUserInputError;
import au.csiro.pathling.fhirpath.FhirPathType;
import au.csiro.pathling.fhirpath.TerminologyConcepts;
import au.csiro.pathling.fhirpath.TypeSpecifier;
import au.csiro.pathling.fhirpath.collection.mixed.MixedCollection;
import au.csiro.pathling.fhirpath.column.ColumnRepresentation;
import au.csiro.pathling.fhirpath.column.DefaultRepresentation;
import au.csiro.pathling.fhirpath.column.StoredPrimitive;
import au.csiro.pathling.fhirpath.comparison.ColumnComparator;
import au.csiro.pathling.fhirpath.comparison.ColumnEquality;
import au.csiro.pathling.fhirpath.comparison.Equatable;
import au.csiro.pathling.fhirpath.comparison.StoredPrimitiveComparator;
import au.csiro.pathling.fhirpath.definition.PrimitiveMetadata;
import au.csiro.pathling.fhirpath.encoding.CodingSchema;
import au.csiro.pathling.fhirpath.encoding.QuantityEncoding;
import au.csiro.pathling.fhirpath.function.CollectionTransform;
import au.csiro.pathling.fhirpath.function.ColumnTransform;
import au.csiro.pathling.fhirpath.operator.CombiningLogic;
import au.csiro.pathling.schema.PrimitiveTypes;
import au.csiro.pathling.sql.SqlFunctions;
import com.google.common.collect.ImmutableMap;
import jakarta.annotation.Nonnull;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.hl7.fhir.instance.model.api.IBase;
import org.hl7.fhir.r4.model.Enumerations.FHIRDefinedType;

/**
 * Represents a collection of nodes that are the result of evaluating a FHIRPath expression.
 *
 * @author John Grimes
 */
@Getter
@RequiredArgsConstructor(access = AccessLevel.PROTECTED)
@Slf4j
public class Collection implements Equatable {

  private static final String UNKNOWN_TYPE = "unknown";

  // Additional mappings for collection classes that don't directly map to FhirPathType
  @Nonnull
  private static final Map<FHIRDefinedType, Class<? extends Collection>>
      ADDITIONAL_COLLECTION_MAPPINGS =
          new ImmutableMap.Builder<FHIRDefinedType, Class<? extends Collection>>()
              .put(FHIRDefinedType.REFERENCE, ReferenceCollection.class)
              .put(FHIRDefinedType.NULL, EmptyCollection.class)
              .build();

  // See https://hl7.org/fhir/fhirpath.html#types.

  /** A {@link Column} representing the result of evaluating this expression. */
  @Nonnull private final ColumnRepresentation column;

  /** The type of the result of evaluating this expression, if known. */
  @Nonnull private final Optional<FhirPathType> type;

  /** The FHIR type of the result of evaluating this expression, if there is one. */
  @Nonnull private final Optional<FHIRDefinedType> fhirType;

  /** The FHIR definition that describes this path, if there is one. */
  @Nonnull private final Optional<? extends NodeDefinition> definition;

  /**
   * Builds the appropriate subtype of {@link Collection} based upon the supplied {@link
   * ElementDefinition}.
   *
   * <p>Use this builder when the path may need to be traversable.
   *
   * @param columnRepresentation a {@link Column} containing the result of the expression
   * @param fhirType the {@link FHIRDefinedType} that this path should be based upon
   * @param definition the {@link ElementDefinition} that this path should be based upon
   * @return a new {@link Collection}
   * @throws CollectionConstructionError if there is a problem constructing the collection
   */
  @Nonnull
  public static Collection build(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final FHIRDefinedType fhirType,
      @Nonnull final Optional<ElementDefinition> definition) {
    return getInstance(columnRepresentation, Optional.of(fhirType), definition);
  }

  /**
   * Builds the appropriate subtype of {@link Collection} based upon the supplied {@link
   * ElementDefinition}.
   *
   * <p>Use this builder when the path is the child of another path, and will need to be
   * traversable.
   *
   * @param columnRepresentation a {@link Column} containing the result of the expression
   * @param definition the {@link ElementDefinition} that this path should be based upon
   * @return a new {@link Collection}
   * @throws CollectionConstructionError if there is a problem constructing the collection
   */
  @Nonnull
  public static Collection build(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final ElementDefinition definition) {
    final Optional<FHIRDefinedType> optionalFhirType = definition.getFhirType();
    if (optionalFhirType.isPresent()) {
      return getInstance(columnRepresentation, optionalFhirType, Optional.of(definition));
    } else {
      throw new IllegalArgumentException(
          "Attempted to build a Collection with an ElementDefinition with no fhirType");
    }
  }

  /**
   * Builds the appropriate subtype of {@link Collection} based upon the supplied {@link
   * FHIRDefinedType}.
   *
   * <p>Use this builder when the path is derived, e.g. the result of a function.
   *
   * @param columnRepresentation a {@link ColumnRepresentation} containing the result of the
   *     expression
   * @param fhirType the {@link FHIRDefinedType} that this path should be based upon
   * @return a new {@link Collection}
   * @throws CollectionConstructionError if there is a problem constructing the collection
   */
  @Nonnull
  public static Collection build(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final FHIRDefinedType fhirType) {
    return getInstance(columnRepresentation, Optional.of(fhirType), Optional.empty());
  }

  /**
   * Builds a {@link Collection} with only a {@link ColumnRepresentation} and {@link
   * NodeDefinition}, without requiring a {@link FHIRDefinedType}. This is used for collections that
   * represent non-FHIR structures such as TypeInfo results from the {@code type()} reflection
   * function.
   *
   * @param columnRepresentation a {@link ColumnRepresentation} containing the result
   * @param definition the {@link NodeDefinition} enabling child element navigation
   * @return a new {@link Collection}
   */
  @Nonnull
  public static Collection buildWithDefinition(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final NodeDefinition definition) {
    return new Collection(
        columnRepresentation, Optional.empty(), Optional.empty(), Optional.of(definition));
  }

  /**
   * Builds the appropriate subtype of {@link Collection} based upon the supplied {@link
   * ColumnRepresentation}, {@link FHIRDefinedType} and {@link ElementDefinition}.
   *
   * @param columnRepresentation a {@link ColumnRepresentation} containing the result of the
   *     expression
   * @param fhirType the {@link FHIRDefinedType} that this path should be based upon
   * @param definition the {@link ElementDefinition} that this path should be based upon
   * @return a new {@link Collection} representing the specified path
   * @throws CollectionConstructionError if there is a problem constructing the collection
   */
  @Nonnull
  private static Collection getInstance(
      @Nonnull final ColumnRepresentation columnRepresentation,
      @Nonnull final Optional<FHIRDefinedType> fhirType,
      @Nonnull final Optional<ElementDefinition> definition) {
    // Look up the class that represents an element with the specified FHIR type.
    final FHIRDefinedType resolvedType =
        fhirType
            .or(() -> definition.flatMap(ElementDefinition::getFhirType))
            .orElseThrow(
                () -> {
                  // Check if this is a choice element selection scenario.
                  if (definition.isPresent() && definition.get().isChoiceElement()) {
                    final String elementName = definition.get().getElementName();
                    return new IllegalArgumentException(
                        "Selection of mixed collection not supported: " + elementName);
                  }
                  return new IllegalArgumentException("Must have a fhirType or a definition");
                });
    final Class<? extends Collection> elementPathClass =
        classForType(resolvedType).orElse(Collection.class);
    final Optional<FhirPathType> fhirPathType = FhirPathType.forFhirType(resolvedType);

    try {
      // Call its constructor and return.
      final Constructor<? extends Collection> constructor =
          elementPathClass.getDeclaredConstructor(
              ColumnRepresentation.class, Optional.class, Optional.class, Optional.class);
      return constructor.newInstance(columnRepresentation, fhirPathType, fhirType, definition);
    } catch (final NoSuchMethodException
        | InstantiationException
        | IllegalAccessException
        | InvocationTargetException e) {
      throw new CollectionConstructionError("Problem building a Collection object", e);
    }
  }

  /**
   * Gets the collection class for a given FHIR type.
   *
   * @param fhirType a {@link FHIRDefinedType}
   * @return The subtype of {@link Collection} that represents this type
   */
  @Nonnull
  public static Optional<Class<? extends Collection>> classForType(
      @Nonnull final FHIRDefinedType fhirType) {
    // First check if there's a direct mapping through FhirPathType
    final Optional<FhirPathType> pathType = FhirPathType.forFhirType(fhirType);
    if (pathType.isPresent()) {
      return Optional.of(pathType.get().getCollectionClass());
    }
    // If not, check additional mappings
    return Optional.ofNullable(ADDITIONAL_COLLECTION_MAPPINGS.get(fhirType));
  }

  /**
   * Returns a new {@link StringCollection} representing the String representation of the input
   * using the Spark SQL cast to string type.
   *
   * @param collection The input collection
   * @return A new {@link StringCollection} representing the String representation of the input
   */
  protected static StringCollection defaultAsStringPath(@Nonnull final Collection collection) {
    return collection
        .withoutPrimitiveMetadata()
        .asSingular()
        .map(ColumnRepresentation::asString, StringCollection::build);
  }

  /**
   * Return the child {@link Collection} that results from traversing to the given elementName.
   *
   * @param elementName the name of the child element
   * @return a new {@link Collection} representing the child element
   */
  @Nonnull
  public Optional<Collection> traverse(@Nonnull final String elementName) {
    // We use the implementation of getChildElement in the definition to get the child definition.
    final Optional<ChildDefinition> maybeChildDef =
        definition.flatMap(def -> def.getChildElement(elementName));

    // There are two paths here:
    // 1. If the child is an extension, we have special behaviour for traversing to the extension.
    // 2. If the child is a regular element, we use the standard traversal method.
    return maybeChildDef.flatMap(
        childDef -> {
          if (ExtensionSupport.EXTENSION_ELEMENT_NAME().equals(elementName)) {
            check(
                maybeChildDef.get() instanceof ElementDefinition,
                "Expected an ElementDefinition for an extension");
            return Optional.of(traverseExtension((ElementDefinition) childDef));
          }
          return Optional.of(traverseChild(childDef));
        });
  }

  /**
   * Return the child {@link Collection} that results from traversing to the given child definition.
   *
   * @param childDefinition the child definition
   * @return a new {@link Collection} representing the child element
   */
  @Nonnull
  protected Collection traverseChild(@Nonnull final ChildDefinition childDefinition) {
    // There are two paths here:
    // 1. If the child is a choice, we have special behaviour for traversing to the choice that
    //    results in a mixed collection.
    // 2. If the child is a regular element, we use the standard traversal method.
    switch (childDefinition) {
      case final ChoiceDefinition choiceChildDefinition -> {
        return MixedCollection.buildElement(this, choiceChildDefinition);
      }
      case final ElementDefinition elementChildDefinition -> {
        if (elementChildDefinition.isChoiceElement()) {
          log.warn(
              "Traversing a choice element `{}` without using ofType() is not portable and may not"
                  + " work in some FHIRPath implementations. Consider using ofType() to specify the"
                  + " type of element you want to traverse.",
              elementChildDefinition.getElementName());
        }
        return traverseElement(elementChildDefinition);
      }
      default ->
          throw new IllegalArgumentException(
              "Unsupported child definition type: " + childDefinition.getClass().getSimpleName());
    }
  }

  /**
   * Return the child {@link Collection} that results from traversing to the given child element
   * definition.
   *
   * @param childDef the child element definition
   * @return a new {@link Collection} representing the child element
   */
  @Nonnull
  public Collection traverseElement(@Nonnull final ElementDefinition childDef) {
    // Invoke the traversal method on the column context to get the new column. Where the input
    // schema does not carry the element, the column is a null of the type the definition gives it.
    final ColumnRepresentation columnRepresentation = getColumn().traverse(childDef);
    // Return a new Collection with the new column and the child definition.
    return Collection.build(columnRepresentation, childDef);
  }

  /**
   * Traverses to an extension element within this collection.
   *
   * @param extensionDefinition the definition of the extension to traverse to
   * @return a collection representing the extension
   */
  @Nonnull
  protected Collection traverseExtension(@Nonnull final ElementDefinition extensionDefinition) {
    // Extension traversal reads the inline extension field of the resolved parent, and finds no
    // extensions where the parent has none (decision 75).
    return Collection.build(getColumn().traverseExtension(), extensionDefinition);
  }

  /**
   * Returns a new {@link Collection} with the specified {@link ColumnRepresentation}.
   *
   * @param newValue The new {@link ColumnRepresentation} to use
   * @return A new {@link Collection} with the specified {@link ColumnRepresentation}
   * @throws CollectionConstructionError if there was a problem constructing the collection
   */
  @Nonnull
  public Collection copyWith(@Nonnull final ColumnRepresentation newValue) {
    if (definition.isPresent()) {
      final NodeDefinition definitionValue = definition.get();
      check(
          definitionValue instanceof ElementDefinition,
          "Cannot copy a Collection with a non-ElementDefinition definition");
      final ElementDefinition elementDefinition = (ElementDefinition) definitionValue;
      return getInstance(newValue, getFhirType(), Optional.of(elementDefinition));
    }
    return getInstance(newValue, getFhirType(), Optional.empty());
  }

  /**
   * Returns a new {@link Collection} with the specified {@link Column}, preserving its type and
   * definition.
   *
   * <p>This is a convenience method that wraps the provided column in a {@link
   * DefaultRepresentation} and creates a new collection while maintaining the FHIR type and
   * definition from the original collection. This is particularly useful when transforming column
   * data while preserving the collection's semantic context.
   *
   * @param newColumn The new {@link Column} to use as the collection's data
   * @return A new {@link Collection} with the specified {@link Column} but preserving FHIR type,
   *     definition, and column representation type
   * @throws CollectionConstructionError if there was a problem constructing the collection
   */
  @Nonnull
  public Collection copyWithColumn(@Nonnull final Column newColumn) {
    // Use the current column's copyOf method to preserve the representation type.
    // This is important for ResourceRepresentation to maintain flat schema behavior.
    return copyWith(getColumn().copyOf(newColumn));
  }

  /**
   * Filters the elements of this collection using the specified lambda.
   *
   * <p>The lambda is applied using the same representation type as this collection's column,
   * preserving flat schema behavior when filtering resource collections.
   *
   * @param lambda The lambda to use for filtering
   * @return A new collection representing the filtered elements
   */
  @Nonnull
  public Collection filter(@Nonnull final ColumnTransform lambda) {
    return map(ctx -> ctx.filter(col -> lambda.apply(ctx.copyOf(col)).getValue()));
  }

  /**
   * Projects each element of this collection using the specified transform, flattening the results.
   *
   * <p>The transform is evaluated for each item in the collection. If evaluation produces multiple
   * items, all are added to the output. If evaluation produces empty, nothing is added. The result
   * collection adopts the type of the transform's output rather than preserving the input type.
   *
   * @param transform The collection transform representing the projection expression
   * @return A new collection containing the projected and flattened results
   */
  @Nonnull
  public Collection project(@Nonnull final CollectionTransform transform) {
    final Collection resultTemplate = transform.apply(this);
    final ColumnTransform columnTransform = transform.toColumnTransformation(this);
    // A projection that is empty for an element yields a null for that element, which is removed
    // so that it does not count as an item of the result.
    final ColumnRepresentation projected =
        getColumn()
            .transform(col -> columnTransform.apply(getColumn().copyOf(col)).getValue())
            .removeNulls()
            .flatten();
    return resultTemplate.copyWith(projected);
  }

  /**
   * Recursively traverses this collection using the specified transform, collecting all results
   * without deduplication. This implements the FHIRPath {@code repeatAll()} STU function.
   *
   * <p>The transform is evaluated on each item, and its results are added to the output collection.
   * The transform is then re-evaluated on the new results, repeating until no new items are
   * produced or the maximum depth is reached.
   *
   * <p>Before entering the tree traversal, a static type analysis gate classifies the recursion
   * behavior by applying the transform twice: once to the input (level_0) and once to the level_0
   * result (level_1). The classification is based on the FHIR type comparison:
   *
   * <ul>
   *   <li>level_1 empty: return level_0 directly (equivalent to {@code select()})
   *   <li>level_0 or level_1 indeterminate FHIR type: error (unresolved choice type)
   *   <li>level_1 same FHIR type, primitive, self-ref not allowed: error (self-referential)
   *   <li>level_1 same FHIR type, primitive, self-ref allowed: return level_0 directly
   *   <li>level_1 same FHIR type, complex Extension: tree traversal with soft stop
   *   <li>level_1 same FHIR type, complex non-Extension, self-ref not allowed: tree traversal with
   *       error on depth exhaustion
   *   <li>level_1 same FHIR type, complex non-Extension, self-ref allowed: tree traversal with soft
   *       stop on depth exhaustion
   *   <li>level_1 different non-empty type: error (inconsistent traversal types)
   * </ul>
   *
   * <p>For complex types that pass the gate, uses {@link ValueFunctions#variantTransformTree} to
   * perform recursive traversal with Variant-based schema unification. Same-type depth limiting is
   * provided by {@code UnresolvedTransformTree}.
   *
   * @param transform The collection transform representing the recursive projection expression
   * @param maxDepth The maximum same-type recursion depth to prevent infinite traversal
   * @param allowSelfReference If {@code true}, self-referential traversal is permitted for both
   *     primitive and complex types. For primitives, returns level_0 directly instead of throwing.
   *     For complex non-Extension types, suppresses depth exhaustion errors. Used by {@code
   *     repeat()} where deduplication guarantees termination.
   * @return A new collection containing all recursively collected results
   */
  @Nonnull
  public Collection repeatAll(
      @Nonnull final CollectionTransform transform,
      final int maxDepth,
      final boolean allowSelfReference) {
    // The projection may read its input more than once, so the input is evaluated once.
    return withColumnEvaluatedOnce(
        input -> input.traverseRecursively(transform, maxDepth, allowSelfReference));
  }

  /**
   * Implements {@link #repeatAll(CollectionTransform, int, boolean)}, reading this collection as
   * many times as the projection does.
   *
   * @param transform The collection transform representing the recursive projection expression
   * @param maxDepth The maximum same-type recursion depth to prevent infinite traversal
   * @param allowSelfReference If {@code true}, self-referential traversal is permitted
   * @return A new collection containing all recursively collected results
   */
  @Nonnull
  private Collection traverseRecursively(
      @Nonnull final CollectionTransform transform,
      final int maxDepth,
      final boolean allowSelfReference) {
    // Static type probing: apply the transform twice to classify recursion behavior. These
    // applications build Collection objects for type inspection only — the actual column-level
    // computation is performed separately below via toColumnTransformation(). This is safe because
    // CollectionTransform.apply() is a pure function that constructs column expressions without
    // side effects.
    final Collection level0Collection = transform.apply(this);
    final Collection level1Collection = transform.apply(level0Collection);

    // Static type analysis gate: classify recursion behavior based on level_0/level_1 types.
    if (level1Collection.isEmpty()) {
      // The traversal expression produces empty when applied to its own result. This means the
      // recursion terminates after one level — equivalent to select(). Return level_0 directly
      // for both primitive and complex types.
      return level0Collection;
    }

    // Level_1 is non-empty — check FHIR type consistency.
    final Optional<FHIRDefinedType> level0Type = level0Collection.getFhirType();
    final Optional<FHIRDefinedType> level1Type = level1Collection.getFhirType();

    // If either type is indeterminate, the recursive traversal cannot safely proceed. This
    // occurs with unresolved choice type elements (MixedCollection) where getFhirType() returns
    // empty. Without a concrete type, we cannot classify the recursion behavior.
    if (level0Type.isEmpty() || level1Type.isEmpty()) {
      throw new InvalidUserInputError(
          "Recursive traversal expression produces a result with indeterminate FHIR type.");
    }

    if (!level0Type.equals(level1Type)) {
      // The traversal expression produces a different non-empty FHIR type when applied to its
      // own result. This violates the type stability invariant for recursive application.
      throw new InvalidUserInputError(
          "Recursive traversal expression does not produce a consistent type across"
              + " levels: level_0 type is "
              + level0Type.map(FHIRDefinedType::toCode).orElse(UNKNOWN_TYPE)
              + " but level_1 type is "
              + level1Type.map(FHIRDefinedType::toCode).orElse(UNKNOWN_TYPE)
              + ".");
    }

    // Same FHIR type — check if the result is primitive or a resource. Resources are represented
    // with a boolean existence column (not a struct), so they cannot be recursed into via
    // variantTransformTree and must be handled like primitives.
    final boolean isPrimitive =
        level0Collection
            .getType()
            .map(t -> !(t.getSqlDataType() instanceof StructType))
            .orElse(false);
    final boolean isResource = level0Collection instanceof ResourceCollection;

    if (isPrimitive || isResource) {
      if (allowSelfReference) {
        // For repeat(), self-referential traversal is valid — deduplication guarantees
        // termination. Return level_0 directly; the caller will deduplicate.
        return level0Collection;
      }
      // A primitive or resource type that produces the same type on self-application is
      // self-referential and will recurse infinitely.
      throw new InvalidUserInputError(
          "Recursive traversal expression produces a self-referential type that cannot"
              + " terminate.");
    }

    // Same FHIR type, complex — proceed to tree traversal with depth limiting.
    // The column transform must be derived from level0Collection (not this) so that deeper-level
    // applications operate on the recursive element type. For example, in
    // QuestionnaireResponse.repeat(item | answer.item), the transform must evaluate in the context
    // of QuestionnaireResponseItemComponent (where both item and answer are valid paths), not
    // QuestionnaireResponse.
    final ColumnTransform columnTransform = transform.toColumnTransformation(level0Collection);

    // Compute the level-0 column result. Use the column from level0Collection directly, since
    // transform.apply(this) has already evaluated the expression on the input. Normalize to array
    // via plural() so that both singular and collection results are represented uniformly as arrays
    // for the tree traversal.
    final Column level0 = level0Collection.getColumn().plural().getValue();

    // Build a column-level function for deeper levels that applies the projection to individual
    // struct elements. Uses DefaultRepresentation because nested elements are structs accessed
    // via getField(), not top-level Dataset columns accessed via col(). The plural() call
    // ensures the traversal result is always an array, matching the level-0 normalization.
    final UnaryOperator<Column> innerTransform =
        col -> columnTransform.apply(new DefaultRepresentation(col)).plural().getValue();

    // Determine whether to error on same-type depth exhaustion. Extension traversal and
    // self-reference mode (used by repeat()) are the legitimate cases where depth exhaustion
    // should not raise an error — extensions have a fixed schema at all nesting levels, and
    // repeat() deduplicates the results to guarantee termination.
    final boolean isExtensionTraversal =
        level0Collection.getFhirType().map(FHIRDefinedType.EXTENSION::equals).orElse(false);
    final boolean errorOnDepthExhaustion = !isExtensionTraversal && !allowSelfReference;

    // Use Variant-based schema unification for complex types. The identity extractor collects
    // items at each level (variantTransformTree wraps it with to_variant_object), while the
    // traversal navigates to children using the same projection expression.
    final Column result =
        ValueFunctions.variantTransformTree(
            level0, c -> c, List.of(innerTransform), maxDepth, errorOnDepthExhaustion);

    // No flatten() is needed here unlike project(), because variantTransformTree already produces
    // a flat array by concatenating results from all nesting levels internally.
    return level0Collection.copyWithColumn(result);
  }

  /**
   * Recursively traverses this collection using the specified transform, collecting results with
   * equality-based deduplication. This implements the FHIRPath {@code repeat()} function.
   *
   * <p>Delegates to {@link #repeatAll(CollectionTransform, int, boolean)} with self-reference
   * allowed, which suppresses both primitive self-reference errors and complex depth exhaustion
   * errors. The result is then deduplicated for {@link Equatable} types using the collection's
   * comparator. Non-Equatable types (complex backbone elements) are not deduplicated. Deduplication
   * guarantees termination for self-referential expressions like {@code repeat($this)}.
   *
   * @param transform The collection transform representing the recursive projection expression
   * @param maxDepth The maximum same-type recursion depth to prevent infinite traversal
   * @return A new collection containing deduplicated recursively collected results
   */
  @Nonnull
  public Collection repeat(@Nonnull final CollectionTransform transform, final int maxDepth) {
    final Collection result = repeatAll(transform, maxDepth, true);

    // Deduplicate only for types with a FHIRPath type (primitives, Coding, Quantity, etc.).
    // Complex backbone elements have no FHIRPath type, and their equality is not defined.
    if (result.getType().isPresent()) {
      final Column array = result.getColumn().plural().getValue();
      final ColumnEquality comparator = result.getComparator();
      return result.copyWithColumn(CombiningLogic.dedupeArray(array, comparator));
    }

    return result;
  }

  /**
   * Checks if this collection is statically known to be empty.
   *
   * <p>This method performs a static type check to determine if the collection is an {@link
   * EmptyCollection}. It does not evaluate the actual data or count elements at runtime. A
   * collection that is not statically empty may still contain zero elements when evaluated.
   *
   * @return {@code true} if this collection is an {@link EmptyCollection}, {@code false} otherwise
   */
  public boolean isEmpty() {
    return this instanceof EmptyCollection;
  }

  /**
   * Checks if this collection is statically known to be non-empty.
   *
   * <p>This method performs a static type check to determine if the collection is not an {@link
   * EmptyCollection}. It does not evaluate the actual data or count elements at runtime. A
   * collection that is statically non-empty may still contain zero elements when evaluated.
   *
   * @return {@code true} if this collection is not an {@link EmptyCollection}, {@code false}
   *     otherwise
   */
  public boolean isNotEmpty() {
    return !isEmpty();
  }

  /**
   * Returns a new collection representing the elements of this collection as a singular value.
   *
   * @param errorMessage the error message to produce if the collection cannot be singularized.
   * @return A new collection representing the elements of this collection as a singular value
   */
  @Nonnull
  public Collection asSingular(@Nonnull final String errorMessage) {
    return map(cr -> cr.singular(errorMessage));
  }

  /**
   * Returns a new collection representing the elements of this collection as a singular value.
   *
   * @return A new collection representing the elements of this collection as a singular value
   */
  @Nonnull
  public Collection asSingular() {
    return map(ColumnRepresentation::singular);
  }

  /**
   * Returns a new collection representing the elements of this collection as a plural value.
   *
   * @return A new collection representing the elements of this collection as a plural value
   */
  @Nonnull
  public Collection asPlural() {
    return map(ColumnRepresentation::plural);
  }

  /**
   * Returns a new collection with new values determined by the specified lambda.
   *
   * @param mapper The lambda to use for mapping
   * @return A new collection with new values determined by the specified lambda
   */
  @Nonnull
  public Collection map(@Nonnull final ColumnTransform mapper) {
    return copyWith(mapper.apply(getColumn()));
  }

  /**
   * Returns a new collection with new values determined by the specified lambda.
   *
   * @param mapper The lambda to use for mapping
   * @param constructor The constructor to use for the new collection
   * @param <C> The type of collection to return
   * @return A new collection with new values determined by the specified lambda
   */
  @Nonnull
  public <C extends Collection> C map(
      @Nonnull final ColumnTransform mapper,
      @Nonnull final Function<ColumnRepresentation, C> constructor) {
    return constructor.apply(mapper.apply(getColumn()));
  }

  /**
   * Returns a new collection with the same type and representation, the colum value of which is
   * computed by the lambda based on the current column value.
   *
   * @param columnMapper The lambda to use for mapping
   * @return A new collection with new values determined by the specified lambda
   */
  @Nonnull
  public Collection mapColumn(@Nonnull final UnaryOperator<Column> columnMapper) {
    return map(cr -> cr.map(columnMapper));
  }

  /**
   * Returns the {@link Column} value of this collection.
   *
   * @return The {@link Column} value of this collection
   */
  @Nonnull
  public Column getColumnValue() {
    return column.getValue();
  }

  /**
   * Gets the values of this collection as they are given to a caller of the engine, such as the
   * result of an expression. By default they are the values as they are held. A collection whose
   * values are held in a form of the engine's own, such as a System date with its range, gives the
   * value it stands for.
   *
   * @return the values of this collection as they are given to a caller
   */
  @Nonnull
  public ColumnRepresentation getOutputColumn() {
    // A primitive held with its id and extensions is given as its value alone (decision 142, D10).
    return holdsPrimitiveMetadata() ? toEngineForm().getOutputColumn() : getColumn();
  }

  /**
   * Returns a new collection representing just the elements of this collection with the specified
   * type.
   *
   * @param type The type of element to return
   * @return A new collection representing just the elements of this collection with the specified
   *     type
   */
  @Nonnull
  public Collection filterByType(@Nonnull final TypeSpecifier type) {
    final Optional<Collection> maybeCollection =
        switch (type.getNamespace()) {
          case SYSTEM_NAMESPACE -> getType().filter(type.toSystemType()::equals).map(t -> this);
          case FHIR_NAMESPACE -> getFhirType().filter(type.toFhirType()::equals).map(t -> this);
          default -> Optional.empty();
        };
    return maybeCollection.orElse(EmptyCollection.getInstance());
  }

  /**
   * Checks if this collection's single item is of the specified type.
   *
   * <p>This method implements the FHIRPath {@code is()} function behavior:
   *
   * <ul>
   *   <li>Throws an error if the collection contains more than one item
   *   <li>Returns an empty collection if this collection is statically empty
   *   <li>Returns a BooleanCollection with:
   *       <ul>
   *         <li>{@code null} values where the input is empty at runtime
   *         <li>{@code true} where the value matches the specified type
   *         <li>{@code false} where the value does not match the specified type
   *       </ul>
   * </ul>
   *
   * <p>The implementation leverages {@link #asBooleanSingleton()} to enforce the singular
   * constraint and {@link #filterByType(TypeSpecifier)} to determine type matches. The result is
   * computed lazily using Spark SQL operations, allowing efficient evaluation across large
   * datasets.
   *
   * @param type the type specifier to check against
   * @return a collection with boolean values indicating type match, or empty based on emptiness
   * @throws au.csiro.pathling.errors.InvalidUserInputError if the collection contains more than one
   *     item
   * @see <a href="https://hl7.org/fhirpath/#istype--type-specifier">FHIRPath is() function</a>
   */
  @Nonnull
  public Collection isOfType(@Nonnull final TypeSpecifier type) {
    // Static check for EmptyCollection - return empty immediately
    if (this instanceof EmptyCollection) {
      return EmptyCollection.getInstance();
    } else {
      // The singleton check and the type filter both read the input, so it is evaluated once.
      return withColumnEvaluatedOnce(input -> testType(input, type));
    }
  }

  /**
   * Checks if the single item of a collection is of the specified type, as {@link
   * #isOfType(TypeSpecifier)} does. The collection is read more than once.
   *
   * @param input the collection to check
   * @param type the type specifier to check against
   * @return a collection with boolean values indicating type match, or empty based on emptiness
   */
  @Nonnull
  private static Collection testType(
      @Nonnull final Collection input, @Nonnull final TypeSpecifier type) {
    // Convert to boolean singleton (enforces singular constraint), then check if filtering by type
    // produces a non-null value. A Boolean input keeps its own value, so false is an item too.
    return input
        .asBooleanSingleton()
        .mapColumn(
            c ->
                functions.when(
                    c.isNotNull(), input.filterByType(type).getColumnValue().isNotNull()));
  }

  /**
   * Applies a function to this collection with its column evaluated once per row, however many
   * times the function reads it. Without this, a non-deterministic column, such as one that traces
   * its value, would be evaluated, and its side effects repeated, once for every read.
   *
   * @param body the function to apply to this collection
   * @return the result of the function
   */
  @Nonnull
  public Collection withColumnEvaluatedOnce(@Nonnull final UnaryOperator<Collection> body) {
    final Column value = getColumnValue();
    if (SqlFunctions.isDeterministic(value)) {
      return body.apply(this);
    }
    // let() applies the body exactly once, to build the column of the result. The collection it
    // returns is kept so that the column can be given the same type and representation.
    final AtomicReference<Collection> result = new AtomicReference<>();
    final Column column =
        SqlFunctions.let(
            value,
            bound -> {
              result.set(body.apply(copyWithColumn(bound)));
              return result.get().getColumnValue();
            });
    return result.get().copyWithColumn(column);
  }

  /**
   * Returns the value if this collection's single item is of the specified type.
   *
   * <p>This method implements the FHIRPath {@code as()} function behavior:
   *
   * <ul>
   *   <li>Throws an error if the collection contains more than one item
   *   <li>Returns an empty collection if this collection is statically empty
   *   <li>Returns:
   *       <ul>
   *         <li>The input value where it matches the specified type
   *         <li>Empty collection where the value does not match the specified type
   *         <li>Empty collection where the input is empty at runtime
   *       </ul>
   * </ul>
   *
   * <p>The implementation leverages {@link #asSingular()} to enforce the singular constraint and
   * {@link #ofType(TypeSpecifier)} to determine type matches. The result is computed lazily using
   * Spark SQL operations, allowing efficient evaluation across large datasets.
   *
   * @param type the type specifier to check against
   * @return the value if it matches the type, or empty collection otherwise
   * @throws au.csiro.pathling.errors.InvalidUserInputError if the collection contains more than one
   *     item
   * @see <a href="https://hl7.org/fhirpath/#astype--type-specifier">FHIRPath as() function</a>
   */
  @Nonnull
  public Collection asType(@Nonnull final TypeSpecifier type) {
    // Static check for EmptyCollection - return empty immediately
    if (this instanceof EmptyCollection) {
      return EmptyCollection.getInstance();
    } else {
      // Enforce singular constraint first, then filter by type
      return asSingular().ofType(type);
    }
  }

  /**
   * Returns the items of this collection that are of the specified type, as the FHIRPath {@code
   * ofType()} function does.
   *
   * <p>A stored Coding or Quantity selected as its System type is converted to it (see {@link
   * #toEngineForm()}), and an item that has no System form is left out. This is apart from {@link
   * #filterByType(TypeSpecifier)}, which also answers {@link #isOfType(TypeSpecifier)}, so that the
   * type of an item does not depend on whether it converts.
   *
   * @param type the type of item to return
   * @return the items of the specified type
   */
  @Nonnull
  public Collection ofType(@Nonnull final TypeSpecifier type) {
    final Collection filtered = filterByType(type);
    final boolean converted =
        type.isSystemType()
            && (filtered instanceof CodingCollection || filtered instanceof QuantityCollection)
            && filtered.holdsStoredStructures();
    return converted ? filtered.toEngineForm().map(ColumnRepresentation::removeNulls) : filtered;
  }

  /**
   * Gets a user-friendly representation of the current collection that can be used to refer to it
   * in user errors.
   *
   * @return a user-friendly representation of the collection.
   */
  @Nonnull
  public String getDisplayExpression() {
    final String leftDisplay = getType().map(FhirPathType::getTypeSpecifier).orElse(UNKNOWN_TYPE);
    return getFhirType().map(fdt -> leftDisplay + "(" + fdt.toCode() + ")").orElse(leftDisplay);
  }

  /**
   * Returns an optional {@link TerminologyConcepts} representation of this collection.
   *
   * @return An optional {@link TerminologyConcepts} representation of this collection
   */
  @Nonnull
  public Optional<TerminologyConcepts> toConcepts() {
    return getFhirType()
        .filter(FHIRDefinedType.CODEABLECONCEPT::equals)
        .map(
            t ->
                TerminologyConcepts.union(
                    // The codings are read as an array even where the schema lacks them, because
                    // the concepts are told apart from sets of concepts by the depth of the array.
                    getColumn()
                        .getField(
                            "coding", DataTypes.createArrayType(CodingSchema.codingStructType()))));
  }

  /**
   * Checks if this collection can be converted to the other collection type.
   *
   * @param other the other collection
   * @return true if the other collection can be converted to the other collection type
   */
  public boolean convertibleTo(@Nonnull final Collection other) {
    return typeEquivalentWith(other);
  }

  /**
   * Check if this collection is type equivalent with the other collection. The equivalence is based
   * on the type and fhirType of the collections.
   *
   * @param other the other collection
   * @return true if the other collection is type equivalent with this collection
   */
  public boolean typeEquivalentWith(@Nonnull final Collection other) {
    // if one has a type then the other needs to have the same type
    if (type.isPresent() || other.type.isPresent()) {
      return type.equals(other.type);
    }
    if (fhirType.isPresent() || other.fhirType.isPresent()) {
      // otherwise if this can be either an empty literal or an element literal
      // in which case we need to check that the fhir types are the same
      return fhirType.equals(other.fhirType);
    } else {
      // this most likely is an empty collection or mixed collection
      return this == other;
    }
  }

  /**
   * Returns this collection with its values in the SQL type that every collection of its FHIRPath
   * type shares. This is applied where unified operands are combined into one array ({@link
   * au.csiro.pathling.fhirpath.operator.CombiningLogic#prepareArray}), and not where they are only
   * compared or computed with.
   *
   * <p>By default the values already have that type.
   *
   * @return this collection, with its values in the shared SQL type
   */
  @Nonnull
  public Collection withSharedSqlType() {
    return this;
  }

  /**
   * Returns whether the values of this collection are FHIR structures in the shape the stored data
   * gives them. The unification entry point reconciles such structures by name, because one FHIR
   * type can be stored in a different shape at every path (FR-056).
   *
   * <p>By default that is every collection of a complex FHIR type. A collection whose values are a
   * structure the engine builds, rather than the stored one, says otherwise.
   *
   * @return true where the values are stored FHIR structures
   */
  public boolean holdsStoredStructures() {
    return getFhirType().filter(PrimitiveTypes::isStructure).isPresent()
        || holdsPrimitiveMetadata();
  }

  /**
   * Returns whether the values of this collection are FHIR primitives held with their id and
   * extensions, as a structure of their value, their {@code id} and {@code extension}, and their
   * annotations (decisions 141 and 152). They are where the engine reads a primitive's id and
   * extensions, and the collection was reached by traversal.
   *
   * @return true where the values are primitives held with their id and extensions
   */
  public boolean holdsPrimitiveMetadata() {
    return PrimitiveMetadata.carriedBy(getDefinition());
  }

  /**
   * Returns the comparator of this collection's values from the comparator of their System values:
   * a primitive held with its id and extensions is compared by its value alone (decision 151), and
   * any other value as the System comparator compares it.
   *
   * @param system the comparator of the System values
   * @return the comparator of the values as this collection holds them
   */
  @Nonnull
  protected ColumnComparator comparatorFor(@Nonnull final ColumnComparator system) {
    return holdsPrimitiveMetadata() ? StoredPrimitiveComparator.of(system) : system;
  }

  /**
   * Returns this collection as System values where it holds primitives with their id and extensions
   * (see {@link #holdsPrimitiveMetadata()}), and as it is otherwise.
   *
   * @return this collection, without primitive ids and extensions
   */
  @Nonnull
  public Collection withoutPrimitiveMetadata() {
    return holdsPrimitiveMetadata() ? toEngineForm() : this;
  }

  /**
   * Returns one value of this collection where it has a System value, and null where it has none:
   * an invalid value, which is a value of a parsed-text type whose text does not parse (FR-012,
   * FR-015), or a structure with only an id or extensions. By default every value has one.
   *
   * @param value one value of this collection, as it is held
   * @return the value, null where it is invalid
   */
  @Nonnull
  public Column validOrNull(@Nonnull final Column value) {
    return value;
  }

  /**
   * Returns the System value of one primitive held with its id and extensions: by default its
   * value, as the System types without annotations hold it. A type whose System value carries
   * annotations keeps those the primitive has.
   *
   * @param primitive the primitive, held with its id and extensions
   * @return its System value
   */
  @Nonnull
  protected Column systemValueOf(@Nonnull final Column primitive) {
    return StoredPrimitive.valueOf(primitive);
  }

  /**
   * Gets this collection in the form the engine computes with: its values as the System values they
   * convert to (decision 142, D8). This is the one step by which every operation that accepts
   * System types converts a FHIR operand.
   *
   * <p>A quantity reached by traversal, of any of the quantity types, is held in the stored shape,
   * so as to keep the extensions that a System quantity cannot carry, and is taken here as a System
   * quantity (FR-059, decision 150). A stored decimal converts in the same way (see {@link
   * DecimalCollection#toEngineForm()}), and so does a primitive held with its id and extensions
   * (see {@link #holdsPrimitiveMetadata()}) and a stored Coding (see {@link
   * CodingCollection#toEngineForm()}). Every other collection is returned as it is.
   *
   * @return the collection, in the form the engine computes with
   */
  @Nonnull
  public Collection toEngineForm() {
    if (QuantityCollection.holdsStoredQuantities(this)) {
      // A quantity with no System form, one whose value is invalid, one with a comparator or one
      // with only an id or extensions, has no System value, so it is kept as a null item where it
      // repeats, as an invalid decimal is (see DecimalCollection#toEngineForm()).
      return QuantityCollection.build(getColumn().transform(QuantityEncoding::fromStored));
    } else if (holdsPrimitiveMetadata()) {
      // A primitive held with its id and extensions converts to its System value, which has
      // neither, and keeps the annotations it has (decision 142, D8). An element without a value
      // has no System value, so it is left out. The result is no longer a FHIR value, so it has no
      // definition.
      return Collection.build(
          getColumn().transform(this::systemValueOf).removeNulls(), getFhirType().orElseThrow());
    }
    return this;
  }

  /**
   * Casts this collection to the type of another collection.
   *
   * <p>This method attempts to cast the current collection to match the type of the provided
   * collection. The cast will only succeed if the current collection is convertible to the target
   * collection type as determined by the {@link #convertibleTo(Collection)} method.
   *
   * @param other The collection whose type to cast to
   * @return A new collection with the same values but cast to the type of the other collection
   * @throws IllegalArgumentException If this collection cannot be cast to the type of the other
   *     collection
   */
  @Nonnull
  public Collection castAs(@Nonnull final Collection other) {
    if (typeEquivalentWith(other)) {
      return this;
    } else if (convertibleTo(other)) {
      return other
          .getType()
          .map(
              castType ->
                  // The cast takes the form the engine computes with, so that a value promoted to
                  // the type of a stored value is a computed one.
                  other
                      .toEngineForm()
                      .map(
                          t ->
                              this.withoutPrimitiveMetadata()
                                  .getColumn()
                                  .elementTryCast(castType.getSqlDataType())))
          .orElse(this);
    } else {
      throw new IllegalArgumentException("Cannot cast " + this + " to " + other);
    }
  }

  /**
   * Gets a new BooleanCollection representing the Boolean representation of this path.
   *
   * @return a new {@link Collection} representing the Boolean representation of this path
   */
  @Nonnull
  public BooleanCollection asBooleanPath() {
    throw new InvalidUserInputError("Cannot implicitly convert " + this + " to BooleanCollection");
  }

  /**
   * Gets a new {@link BooleanCollection} representing this collection as a singular Boolean value.
   * Throws an exception during evaluation if the collection is not singular.
   *
   * @return a new {@link Collection} represented as singular Boolean value.
   */
  @Nonnull
  public BooleanCollection asBooleanSingleton() {
    return withoutPrimitiveMetadata()
        .asSingular()
        .map(ColumnRepresentation::toBoolean, BooleanCollection::build);
  }

  /**
   * Creates a new collection from the given FHIR resource value.
   *
   * @param value the FHIR resource value to convert to a collection
   * @return a new collection representing the FHIR resource value
   * @throws CollectionConstructionError if there is a problem constructing the collection
   */
  @Nonnull
  public static Collection fromValue(@Nonnull final IBase value) {
    final FHIRDefinedType fhirType = FHIRDefinedType.fromCode(value.fhirType());

    // Get the collection class for the FHIR type.
    final Class<? extends Collection> collectionClass =
        Collection.classForType(fhirType)
            .orElseThrow(
                () -> new InvalidUserInputError("Unsupported constant type: " + fhirType.toCode()));
    try {
      // Invoke the fromValue method on the collection class to get the return value.
      final Object returnValue =
          collectionClass.getMethod("fromValue", value.getClass()).invoke(null, value);
      check(returnValue instanceof Collection);
      return (Collection) returnValue;
    } catch (final IllegalAccessException | InvocationTargetException | NoSuchMethodException e) {
      throw new CollectionConstructionError("Problem constructing collection from value", e);
    }
  }
}
