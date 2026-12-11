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

import jakarta.annotation.Nonnull;
import jakarta.annotation.Nullable;
import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/**
 * Takes out of a document, prepared for Spark, every element and attribute whose name matches a
 * name the parse schema gives at its level only when case is ignored, so that Spark's parse reads
 * each field from its own name alone (R40).
 *
 * <p>FHIR names are case-sensitive, so {@code Gender} is not {@code gender}, but Spark's XML parser
 * matches names case-insensitively unless {@code spark.sql.caseSensitive} is true (SPARK-45844),
 * and would read the one as the other in the caller's session. Each element and attribute is
 * checked against the names its parent holds in the parse schema, as Spark matches it, and a case
 * variant of one of them is taken out, with its content. The names are not taken together across
 * levels, because FHIR R4 defines names that differ only in case within one resource type, such as
 * {@code ClaimResponse.addItem.subdetailSequence} beside {@code
 * ClaimResponse.error.subDetailSequence}, so a spelling defined in one place is a case variant in
 * the other. Every other element, attribute and text is kept as it is, and so is the root, which is
 * the resource. Below an element the schema does not hold nothing is taken out, as Spark reads
 * nothing there.
 *
 * <p>The schema inferred from the documents, which the check warns from, is inferred before this,
 * from the documents as prepared, so the warning still names every variant.
 */
final class XmlCaseVariants implements Serializable {

  private static final long serialVersionUID = 1L;

  /** A level with no names, below an element the schema does not hold. */
  @Nonnull private static final XmlCaseVariants NONE = new XmlCaseVariants(Map.of());

  /**
   * The names the schema gives at this level, as Spark names elements and attributes, each with the
   * level beneath it.
   */
  @Nonnull private final Map<String, XmlCaseVariants> kept;

  /** The same names, in lower case. */
  @Nonnull private final Set<String> folded;

  private XmlCaseVariants(@Nonnull final Map<String, XmlCaseVariants> kept) {
    this.kept = kept;
    this.folded = kept.keySet().stream().map(XmlCaseVariants::fold).collect(Collectors.toSet());
  }

  /**
   * Returns the pass for a parse schema.
   *
   * @param parseSchema the schema the documents are parsed with
   * @return the pass
   */
  @Nonnull
  static XmlCaseVariants of(@Nonnull final StructType parseSchema) {
    return level(parseSchema);
  }

  /** Returns the level a type gives: the names of a structure, or of the structures it repeats. */
  @Nonnull
  private static XmlCaseVariants level(@Nonnull final DataType type) {
    if (type instanceof final ArrayType array) {
      return level(array.elementType());
    }
    if (!(type instanceof final StructType structure)) {
      return NONE;
    }
    final Map<String, XmlCaseVariants> names = new HashMap<>();
    for (final StructField field : structure.fields()) {
      names.put(field.name(), level(field.dataType()));
    }
    return new XmlCaseVariants(names);
  }

  /**
   * Returns a document without the case variants of the names the schema gives at each level, or
   * null where it is null.
   *
   * @param document a document, as {@link XmlDocuments#prepare} returns it
   * @return the document, rewritten where it holds a case variant
   */
  @Nullable
  String apply(@Nullable final String document) {
    if (document == null) {
      return null;
    }
    try {
      final XMLStreamReader reader = XmlDocuments.reader(document);
      final XmlMarkupWriter writer = new XmlMarkupWriter(false);
      // The levels of the elements open; the root's is the schema's own.
      final Deque<XmlCaseVariants> levels = new ArrayDeque<>();
      boolean changed = false;
      while (reader.hasNext()) {
        changed |= copyNext(reader, writer, levels);
      }
      return changed ? writer.markup() : document;
    } catch (final XMLStreamException e) {
      // A prepared document is well-formed, as preparing it checked.
      throw new IllegalStateException(e);
    }
  }

  /**
   * Copies the next event of a document to a writer, taking out a case variant, and returns whether
   * it took one out.
   */
  private boolean copyNext(
      @Nonnull final XMLStreamReader reader,
      @Nonnull final XmlMarkupWriter writer,
      @Nonnull final Deque<XmlCaseVariants> levels)
      throws XMLStreamException {
    switch (reader.next()) {
      case XMLStreamConstants.START_ELEMENT -> {
        return start(reader, writer, levels);
      }
      case XMLStreamConstants.END_ELEMENT -> {
        writer.end();
        levels.pop();
      }
      case XMLStreamConstants.CHARACTERS, XMLStreamConstants.CDATA, XMLStreamConstants.SPACE ->
          text(reader, writer, levels);
      default -> {
        // Comments and processing instructions carry nothing Spark reads.
      }
    }
    return false;
  }

  /**
   * Copies the element a reader is on to a writer, or skips it where it is a case variant of a name
   * its parent holds, and returns whether it took out the element or one of its attributes.
   */
  private boolean start(
      @Nonnull final XMLStreamReader reader,
      @Nonnull final XmlMarkupWriter writer,
      @Nonnull final Deque<XmlCaseVariants> levels)
      throws XMLStreamException {
    final XmlCaseVariants parent = levels.peek();
    final String name = sparkName(reader);
    if (parent != null && parent.isVariant(name)) {
      XmlDocuments.skip(reader);
      return true;
    }
    // The root's level is the schema's own.
    final XmlCaseVariants level = parent == null ? this : parent.kept.getOrDefault(name, NONE);
    final Map<QualifiedAttribute, String> given = XmlMarkupWriter.attributes(reader);
    final Map<QualifiedAttribute, String> attributes = level.keptAttributes(given);
    writer.start(
        XmlDocuments.prefix(reader),
        reader.getLocalName(),
        XmlDocuments.namespace(reader),
        Map.of(),
        attributes);
    levels.push(level);
    return attributes.size() < given.size();
  }

  /** Returns the attributes of an element that are not case variants of a name this level holds. */
  @Nonnull
  private Map<QualifiedAttribute, String> keptAttributes(
      @Nonnull final Map<QualifiedAttribute, String> attributes) {
    final Map<QualifiedAttribute, String> retained = new LinkedHashMap<>();
    attributes.forEach(
        (attribute, value) -> {
          if (!isVariant(XmlIngestShape.ATTRIBUTE + attribute.qualifiedName())) {
            retained.put(attribute, value);
          }
        });
    return retained;
  }

  /** Copies text to a writer where it is within the root; text outside it is not content. */
  private static void text(
      @Nonnull final XMLStreamReader reader,
      @Nonnull final XmlMarkupWriter writer,
      @Nonnull final Deque<XmlCaseVariants> levels) {
    if (!levels.isEmpty()) {
      writer.text(reader.getText());
    }
  }

  /** Returns the name Spark gives an element: its local name, prefixed where it has a prefix. */
  @Nonnull
  private static String sparkName(@Nonnull final XMLStreamReader reader) {
    final String prefix = XmlDocuments.prefix(reader);
    return prefix.isEmpty() ? reader.getLocalName() : prefix + ":" + reader.getLocalName();
  }

  /** Returns whether a name matches one of this level's only when case is ignored. */
  private boolean isVariant(@Nonnull final String name) {
    return !kept.containsKey(name) && folded.contains(fold(name));
  }

  @Nonnull
  private static String fold(@Nonnull final String name) {
    return name.toLowerCase(Locale.ROOT);
  }
}
