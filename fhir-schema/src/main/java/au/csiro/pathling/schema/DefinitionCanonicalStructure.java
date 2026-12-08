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

import au.csiro.pathling.definition.ChildDefinition;
import au.csiro.pathling.definition.ChoiceDefinition;
import au.csiro.pathling.definition.DefinitionContext;
import au.csiro.pathling.definition.ElementDefinition;
import au.csiro.pathling.definition.NodeDefinition;
import au.csiro.pathling.utilities.CanonicalStructure;
import jakarta.annotation.Nonnull;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * The canonical structure of the stored layout, taken from the FHIR definitions.
 *
 * <p>The order at a node is the order the definitions declare, with a choice expanded in place into
 * one field per type it can take, {@code contained} omitted because it is not represented, and the
 * layout's own fields at the positions {@link LayoutFields} declares. A complex element's
 * annotations close its structure, and a primitive's are in its metadata group.
 *
 * <p>The same enumeration serves the transform that writes the layout, so that the order a stored
 * structure is built in and the order a merge imposes cannot drift apart. They are the same list
 * read for different purposes: the transform takes the elements and the metadata groups from it,
 * and a merge takes the names.
 *
 * <p>Expansion is lazy and memoised. Lazy because the definition graph is cyclic — extensions are
 * self-recursive, and a reference carries an identifier that carries a reference — so the expanded
 * tree is infinite and the depth needed is set by whatever asks. Memoised on the identity of the
 * definition, not on the FHIR type code, because every backbone element reports the same code while
 * describing different children. Whether the node is a resource is part of the key too, because it
 * decides whether {@code resourceType} is added and {@code contained} dropped.
 *
 * <p>A structure is not thread-safe. Each tree is built for one call, used on the thread that makes
 * it while a query is planned, and then discarded, so neither the expansion nor the memo is
 * guarded.
 */
public final class DefinitionCanonicalStructure implements CanonicalStructure {

  @Nonnull private final NodeDefinition node;

  private final boolean resource;

  @Nonnull private final Map<Object, DefinitionCanonicalStructure> memo;

  @Nonnull private Optional<List<LayoutEntry>> entries = Optional.empty();

  @Nonnull private Optional<Map<String, LayoutEntry>> index = Optional.empty();

  private DefinitionCanonicalStructure(
      @Nonnull final NodeDefinition node,
      final boolean resource,
      @Nonnull final Map<Object, DefinitionCanonicalStructure> memo) {
    this.node = node;
    this.resource = resource;
    this.memo = memo;
  }

  /**
   * Returns the canonical structure of a resource type.
   *
   * @param definitions the definitions to take the structure from
   * @param resourceType the type of the resource
   * @return the canonical structure of that resource
   */
  @Nonnull
  public static DefinitionCanonicalStructure forResource(
      @Nonnull final DefinitionContext definitions, @Nonnull final String resourceType) {
    return of(definitions.findResourceDefinition(resourceType), true);
  }

  /**
   * Returns the canonical structure of a node, at the root of a fresh memo.
   *
   * @param node the definition of the node
   * @param resource whether the node is a resource, and therefore carries the resource type field
   * @return the canonical structure of that node
   */
  @Nonnull
  public static DefinitionCanonicalStructure of(
      @Nonnull final NodeDefinition node, final boolean resource) {
    final Map<Object, DefinitionCanonicalStructure> memo = new HashMap<>();
    final DefinitionCanonicalStructure structure =
        new DefinitionCanonicalStructure(node, resource, memo);
    memo.put(memoKey(node, resource), structure);
    return structure;
  }

  /**
   * Returns the canonical structure of a node within an existing memo, so that a type reached again
   * by another path is the structure already built for it.
   *
   * @param node the definition of the node
   * @param resource whether the node is a resource
   * @param memo the memo shared by the structure this node belongs to
   * @return the canonical structure of that node
   */
  @Nonnull
  static DefinitionCanonicalStructure of(
      @Nonnull final NodeDefinition node,
      final boolean resource,
      @Nonnull final Map<Object, DefinitionCanonicalStructure> memo) {
    return memo.computeIfAbsent(
        memoKey(node, resource), unused -> new DefinitionCanonicalStructure(node, resource, memo));
  }

  /**
   * Returns the key a node's structure is memoised under, which every entry into the memo must use
   * so that a type reached again finds the structure already built for it.
   *
   * @param node the definition of the node
   * @param resource whether the node is a resource
   * @return the key for that node
   */
  @Nonnull
  private static Object memoKey(@Nonnull final NodeDefinition node, final boolean resource) {
    return List.of(node.getTypeIdentity(), resource);
  }

  /**
   * Returns the fields at this node, in canonical order, as the entries the transform needs rather
   * than as names alone.
   *
   * @return the fields at this node
   */
  @Nonnull
  public List<LayoutEntry> entries() {
    if (entries.isEmpty()) {
      entries = Optional.of(buildEntries());
    }
    return entries.orElseThrow();
  }

  @Override
  @Nonnull
  public List<String> fieldOrder() {
    return entries().stream().map(LayoutEntry::getName).toList();
  }

  @Override
  @Nonnull
  public Optional<CanonicalStructure> field(@Nonnull final String name) {
    return entry(name)
        .filter(LayoutEntry::isElement)
        .flatMap(this::elementStructure)
        .map(CanonicalStructure.class::cast)
        .or(() -> metadataGroup(name).map(CanonicalStructure.class::cast))
        .or(() -> annotationStructure(name).map(CanonicalStructure.class::cast));
  }

  /**
   * Returns the structure of an annotation that is a structure, so that a merge keeps its fields in
   * the order of its type, which a reader may take them by.
   *
   * @param name the name of the annotation
   * @return the structure of the annotation, or empty where this node has no such annotation or it
   *     is not a structure
   */
  @Nonnull
  private Optional<AnnotationStructure> annotationStructure(@Nonnull final String name) {
    return entry(name)
        .filter(LayoutEntry::isAnnotation)
        .flatMap(unused -> LayoutFields.structuredAnnotationType(name))
        .map(AnnotationStructure::new);
  }

  /**
   * Returns the entry for a named field, which is how the transform reaches the definition behind a
   * name it has already ordered.
   *
   * @param name the name of the field
   * @return the entry, or empty where this node has no such field
   */
  @Nonnull
  public Optional<LayoutEntry> entry(@Nonnull final String name) {
    if (index.isEmpty()) {
      index =
          Optional.of(
              entries().stream()
                  .collect(Collectors.toUnmodifiableMap(LayoutEntry::getName, entry -> entry)));
    }
    return Optional.ofNullable(index.orElseThrow().get(name));
  }

  /**
   * Returns whether the definitions describe an element at this node that the layout leaves out:
   * {@code contained} at a resource, and an element the definitions give no type, such as one
   * declared as the abstract {@code Resource}.
   *
   * @param name the name of the element
   * @return true where the definitions describe the element and the layout leaves it out
   */
  public boolean omits(@Nonnull final String name) {
    return entry(name).isEmpty()
        && node.getChildElement(name)
            .filter(ElementDefinition.class::isInstance)
            .map(ElementDefinition.class::cast)
            .filter(this::isOmitted)
            .isPresent();
  }

  /**
   * Returns the names of the elements the definitions describe at this node that the layout leaves
   * out, as {@link #omits} decides them.
   *
   * @return the names, in the order the definitions give them
   */
  @Nonnull
  public List<String> omittedNames() {
    return node.getChildren().stream()
        .filter(ElementDefinition.class::isInstance)
        .map(ElementDefinition.class::cast)
        .filter(this::isOmitted)
        .map(ElementDefinition::getElementName)
        .toList();
  }

  /**
   * Returns the structure beneath an element entry, which is empty where the element is a primitive
   * and therefore has no structure.
   *
   * @param entry the entry to descend into
   * @return the structure beneath it
   */
  @Nonnull
  public Optional<DefinitionCanonicalStructure> elementStructure(@Nonnull final LayoutEntry entry) {
    return entry
        .getElement()
        .filter(unused -> entry.primitiveType().isEmpty())
        .map(element -> of(element, false, memo));
  }

  /**
   * Returns the structure of the metadata group beside a primitive, which needs the extension
   * element of this node in order to describe the extensions it carries.
   *
   * @param name the name of the metadata group
   * @return the structure of the group, or empty where this node has no such group
   */
  @Nonnull
  public Optional<MetadataGroupStructure> metadataGroup(@Nonnull final String name) {
    return entry(name)
        .filter(LayoutEntry::isMetadataGroup)
        .flatMap(LayoutEntry::getElement)
        .map(element -> new MetadataGroupStructure(element, extensionElement(), memo));
  }

  /**
   * Returns the extension element of this node, which is the definition every extension carried
   * here takes its shape from, including the extensions within a metadata group.
   *
   * <p>A resource that is not a domain resource, such as {@code Binary}, {@code Bundle} or {@code
   * Parameters}, has no {@code extension} of its own, yet its primitives carry extensions in their
   * groups all the same, and those take the Extension type's own shape (T061a). The shape is then
   * taken from the first complex element beneath the node that carries extensions, which for a
   * resource is {@code meta}: every element declares {@code extension} with the Extension type, so
   * the shape is the same wherever it is found.
   *
   * @return the extension element, or empty where neither this node nor any complex element
   *     directly beneath it carries extensions
   */
  @Nonnull
  public Optional<ElementDefinition> extensionElement() {
    return ownExtensionElement()
        .or(
            () ->
                entries().stream()
                    .filter(LayoutEntry::isElement)
                    .map(this::elementStructure)
                    .flatMap(Optional::stream)
                    .map(DefinitionCanonicalStructure::ownExtensionElement)
                    .flatMap(Optional::stream)
                    .findFirst());
  }

  /** Returns the extension element this node declares itself, where it declares one. */
  @Nonnull
  private Optional<ElementDefinition> ownExtensionElement() {
    // The entries are memoised, so finding one among them needs no memo of its own.
    return entries().stream()
        .filter(LayoutEntry::isElement)
        .filter(entry -> LayoutFields.METADATA_GROUP_EXTENSION.equals(entry.getName()))
        .findFirst()
        .flatMap(LayoutEntry::getElement);
  }

  @Nonnull
  private List<LayoutEntry> buildEntries() {
    final List<LayoutEntry> result = new ArrayList<>();
    if (resource) {
      result.add(LayoutEntry.resourceType());
    }
    for (final ChildDefinition child : node.getChildren()) {
      if (child instanceof final ChoiceDefinition choice) {
        // A choice is reported once under its unqualified name, while the layout carries one field
        // per type, in the order the choice reports its types.
        choice.getAllChildTypes().forEach(variant -> addElement(result, variant));
      } else if (child instanceof final ElementDefinition element) {
        addElement(result, element);
      }
    }
    // A complex element's annotations are the last fields of its own structure.
    if (node instanceof final ElementDefinition element) {
      result.addAll(annotationEntries(element));
    }
    return List.copyOf(result);
  }

  private void addElement(
      @Nonnull final List<LayoutEntry> result, @Nonnull final ElementDefinition element) {
    if (isOmitted(element)) {
      return;
    }
    final String name = element.getElementName();
    result.add(LayoutEntry.element(name, element));
    if (PrimitiveTypes.isPrimitive(element.getFhirType().orElseThrow())) {
      result.add(LayoutEntry.metadataGroup(LayoutFields.metadataGroupName(name), element));
    }
  }

  /**
   * Returns whether the layout leaves an element out: contained resources are not represented in
   * this layout, and an element the definitions do not give a type cannot be.
   */
  private boolean isOmitted(@Nonnull final ElementDefinition element) {
    return (resource && LayoutFields.CONTAINED.equals(element.getElementName()))
        || element.getFhirType().isEmpty();
  }

  /**
   * Returns the entries of the annotations an element carries, in the order {@link LayoutFields}
   * declares, for the container the element owns to place at its end.
   *
   * @param element the element the annotations accompany
   * @return the annotation entries, empty where the element's type carries none
   */
  @Nonnull
  static List<LayoutEntry> annotationEntries(@Nonnull final ElementDefinition element) {
    return element.getFhirType().map(LayoutFields::annotationNames).orElse(List.of()).stream()
        .map(name -> LayoutEntry.annotation(name, element))
        .toList();
  }
}
